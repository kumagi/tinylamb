/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */

// A full scan may only report the clustered index order when the catalog, the
// ANALYZE measurement and the physical layout all agree; every other shape must
// answer "unordered" so the caller keeps its sort. The gate is exercised
// directly here; the SQL-level consequences (EXPLAIN text, sort elision,
// plan-cache safety) live in query/sql_clustered_order_test.cpp.

#include "plan/full_scan_plan.hpp"

#include <cstddef>
#include <limits>
#include <memory>
#include <optional>
#include <sstream>
#include <string>
#include <utility>
#include <vector>

#include "common/random_string.hpp"
#include "common/status_or.hpp"
#include "common/test_util.hpp"
#include "common/value_type.hpp"
#include "database/database.hpp"
#include "database/transaction_context.hpp"
#include "executor/detail/pipeline/pipeline_ir.hpp"
#include "executor/detail/pipeline/tile_view_adapter.hpp"
#include "executor/executor_base.hpp"
#include "executor/full_scan.hpp"
#include "expression/binary_expression.hpp"
#include "expression/column_value.hpp"
#include "expression/constant_value.hpp"
#include "expression/expression.hpp"
#include "expression/named_expression.hpp"
#include "gtest/gtest.h"
#include "index/index.hpp"
#include "plan/cascades.hpp"
#include "plan/implementation_rules.hpp"
#include "plan/projection_plan.hpp"
#include "plan/selection_plan.hpp"
#include "table/iterator.hpp"
#include "table/table.hpp"
#include "table/table_statistics.hpp"
#include "transaction/transaction.hpp"
#include "type/column.hpp"
#include "type/column_name.hpp"
#include "type/constraint.hpp"
#include "type/row.hpp"
#include "type/schema.hpp"
#include "type/value.hpp"

namespace tinylamb {
namespace {

Column Keyed(const std::string& name, Constraint::ConstraintType type) {
  return Column(name, ValueType::kInt64, Constraint(type));
}

}  // namespace

class FullScanClusteredOrderTest : public ::testing::Test {
 public:
  void SetUp() override {
    prefix_ = "full_scan_clustered_order-" + RandomString();
    database_ = Database::Create(prefix_).MoveValue();
    TransactionContext ctx = database_->BeginContext();
    // Clustered: the primary key arrives in ascending order, so the chain the
    // scan walks is sorted.
    ASSIGN_OR_ASSERT_FAIL(
        Table, clustered,
        database_->CreateTable(
            ctx,
            Schema("Clustered", {Keyed("id", Constraint::kPrimaryKey),
                                 Column("payload", ValueType::kVarChar)})));
    for (int i = 0; i < 20; ++i) {
      ASSERT_SUCCESS(
          clustered.Insert(ctx.txn_, Row({Value(i), Value("v")})).GetStatus());
    }
    // Same shape, inserted descending: nothing proves an order.
    ASSIGN_OR_ASSERT_FAIL(
        Table, shuffled,
        database_->CreateTable(
            ctx, Schema("Shuffled", {Keyed("id", Constraint::kPrimaryKey),
                                     Column("payload", ValueType::kVarChar)})));
    for (int i = 19; i >= 0; --i) {
      ASSERT_SUCCESS(
          shuffled.Insert(ctx.txn_, Row({Value(i), Value("v")})).GetStatus());
    }
    // NOT NULL but no unique key: an ordered column that is not an index key.
    ASSIGN_OR_ASSERT_FAIL(
        Table, keyless,
        database_->CreateTable(
            ctx, Schema("Keyless", {Keyed("id", Constraint::kNotNull)})));
    for (int i = 0; i < 20; ++i) {
      ASSERT_SUCCESS(keyless.Insert(ctx.txn_, Row({Value(i)})).GetStatus());
    }
    // A unique index on a nullable column cannot prove an order: correlation
    // skips NULLs, and the engine stores NULL-bearing unique keys through the
    // multi-value encoding.
    ASSIGN_OR_ASSERT_FAIL(
        Table, nullable,
        database_->CreateTable(
            ctx, Schema("Nullable", {Keyed("id", Constraint::kUnique)})));
    for (int i = 0; i < 20; ++i) {
      ASSERT_SUCCESS(nullable.Insert(ctx.txn_, Row({Value(i)})).GetStatus());
    }
    ASSERT_SUCCESS(ctx.PreCommit());
  }

  void TearDown() override {
    if (database_ != nullptr) {
      database_->DeleteAll();
    }
  }

  void Analyze(const std::string& name) const {
    TransactionContext ctx = database_->BeginContext();
    ASSERT_SUCCESS(database_->RefreshStatistics(ctx, name));
    ASSERT_SUCCESS(ctx.PreCommit());
  }

  std::string prefix_;
  std::unique_ptr<Database> database_;
};

TEST_F(FullScanClusteredOrderTest, NoAnalyzeMeansNoClaim) {
  auto ctx = database_->BeginContext();
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, table,
                        ctx.GetTable("Clustered"));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TableStatistics>, stats,
                        ctx.GetStats("Clustered"));
  // Nothing measured this chain yet, so the scan must not claim an order.
  EXPECT_FALSE(stats->IsMeasured());
  EXPECT_FALSE(stats->Column(0).IsMeasured());
  EXPECT_FALSE(stats->Column(0).IsNonDecreasing());
  EXPECT_EQ(stats->LayoutGeneration(), 0U);
  EXPECT_EQ(ClusteredOrderColumn(*table, *stats), kNoClusteredColumn);
  FullScanPlan plan(*table, *stats);
  EXPECT_FALSE(plan.ReportsClusteredOrder());
  EXPECT_FALSE(
      plan.IsOrderedBy({ColumnValueExp(ColumnName("Clustered.id"))}, {true}));
  EXPECT_EQ(plan.ToString().find("clustered order"), std::string::npos);
  ASSERT_SUCCESS(ctx.PreCommit());
}

TEST_F(FullScanClusteredOrderTest, AnalyzedAscendingPrimaryKeyIsReported) {
  Analyze("Clustered");
  auto ctx = database_->BeginContext();
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, table,
                        ctx.GetTable("Clustered"));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TableStatistics>, stats,
                        ctx.GetStats("Clustered"));
  EXPECT_NE(stats->LayoutGeneration(), 0U);
  EXPECT_EQ(stats->LayoutGeneration(), table->LayoutGeneration());
  EXPECT_EQ(ClusteredOrderColumn(*table, *stats), 0);

  FullScanPlan plan(*table, *stats);
  EXPECT_TRUE(plan.ReportsClusteredOrder());
  EXPECT_EQ(plan.ClusteredColumn(), 0);
  const Expression id = ColumnValueExp(ColumnName("Clustered.id"));
  EXPECT_TRUE(plan.IsOrderedBy({id}, {true}));
  // The unqualified spelling names the same column.
  EXPECT_TRUE(plan.IsOrderedBy({ColumnValueExp(ColumnName("id"))}, {true}));
  // NULL placement is vacuous on a NOT NULL key, so both answers match.
  EXPECT_TRUE(plan.IsOrderedBy({id}, {true}, {std::optional<bool>(true)}));
  EXPECT_TRUE(plan.IsOrderedBy({id}, {true}, {std::optional<bool>(false)}));
  // A descending request has no reverse chain walk, a second key is only a
  // prefix match, an expression is not the stored key, and another column is
  // not the clustered one.
  EXPECT_FALSE(plan.IsOrderedBy({id}, {false}));
  EXPECT_FALSE(plan.IsOrderedBy(
      {id, ColumnValueExp(ColumnName("Clustered.payload"))}, {true, true}));
  EXPECT_FALSE(plan.IsOrderedBy(
      {ColumnValueExp(ColumnName("Clustered.payload"))}, {true}));
  EXPECT_FALSE(
      plan.IsOrderedBy({BinaryExpressionExp(id, BinaryOperation::kAdd,
                                            ConstantValueExp(Value(1)))},
                       {true}));
  EXPECT_FALSE(plan.IsOrderedBy({}, {}));
  // The claim shows up in both EXPLAIN renderings.
  EXPECT_NE(plan.ToString().find("clustered order: id ASC"), std::string::npos);
  std::ostringstream dump;
  plan.Dump(dump, 0);
  EXPECT_NE(dump.str().find("clustered order: id ASC"), std::string::npos);
  ASSERT_SUCCESS(ctx.PreCommit());
}

TEST_F(FullScanClusteredOrderTest, DescendingDataAndWeakCatalogsFallBack) {
  for (const char* name : {"Shuffled", "Keyless", "Nullable"}) {
    Analyze(name);
  }
  auto ctx = database_->BeginContext();
  for (const char* name : {"Shuffled", "Keyless", "Nullable"}) {
    SCOPED_TRACE(name);
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, table, ctx.GetTable(name));
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TableStatistics>, stats,
                          ctx.GetStats(name));
    EXPECT_NE(stats->LayoutGeneration(), 0U);
    // Shuffled is measured but unordered; the other two are ordered without a
    // unique NOT NULL key. None of them is a clustered *index* order.
    EXPECT_EQ(ClusteredOrderColumn(*table, *stats), kNoClusteredColumn);
    FullScanPlan plan(*table, *stats);
    EXPECT_FALSE(plan.ReportsClusteredOrder());
    EXPECT_FALSE(plan.IsOrderedBy({ColumnValueExp(ColumnName("id"))}, {true}));
    EXPECT_EQ(plan.ToString().find("clustered order"), std::string::npos);
  }
  // The shuffled table's measurement is a real one, not a missing proof.
  {
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TableStatistics>, stats,
                          ctx.GetStats("Shuffled"));
    EXPECT_LT(stats->Column(0).Correlation(), 1.0);
    EXPECT_FALSE(stats->Column(0).IsNonDecreasing());
  }
  ASSERT_SUCCESS(ctx.PreCommit());
}

TEST_F(FullScanClusteredOrderTest, AnyInsertRevokesTheClaim) {
  Analyze("Clustered");
  {
    auto ctx = database_->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, table,
                          ctx.GetTable("Clustered"));
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TableStatistics>, stats,
                          ctx.GetStats("Clustered"));
    EXPECT_TRUE(FullScanPlan(*table, *stats).ReportsClusteredOrder());
    ASSERT_SUCCESS(ctx.PreCommit());
  }
  {
    // A strictly ascending append keeps the heap sorted, but the measurement no
    // longer describes the chain, so the claim waits for the next ANALYZE.
    TransactionContext ctx = database_->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, table,
                          ctx.GetTable("Clustered"));
    ASSERT_SUCCESS(
        table->Insert(ctx.txn_, Row({Value(1000), Value("late")})).GetStatus());
    ASSERT_SUCCESS(ctx.PreCommit());
  }
  {
    auto ctx = database_->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, table,
                          ctx.GetTable("Clustered"));
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TableStatistics>, stats,
                          ctx.GetStats("Clustered"));
    EXPECT_NE(stats->LayoutGeneration(), table->LayoutGeneration());
    EXPECT_EQ(ClusteredOrderColumn(*table, *stats), kNoClusteredColumn);
    EXPECT_FALSE(FullScanPlan(*table, *stats).ReportsClusteredOrder());
    ASSERT_SUCCESS(ctx.PreCommit());
  }
  // Re-measuring a chain that an out-of-order append broke keeps it unordered.
  {
    TransactionContext ctx = database_->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, table,
                          ctx.GetTable("Clustered"));
    ASSERT_SUCCESS(
        table->Insert(ctx.txn_, Row({Value(-5), Value("out of order")}))
            .GetStatus());
    ASSERT_SUCCESS(ctx.PreCommit());
  }
  Analyze("Clustered");
  {
    auto ctx = database_->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, table,
                          ctx.GetTable("Clustered"));
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TableStatistics>, stats,
                          ctx.GetStats("Clustered"));
    EXPECT_LT(stats->Column(0).Correlation(), 1.0);
    EXPECT_FALSE(stats->Column(0).IsNonDecreasing());
    EXPECT_EQ(ClusteredOrderColumn(*table, *stats), kNoClusteredColumn);
    ASSERT_SUCCESS(ctx.PreCommit());
  }
}

TEST_F(FullScanClusteredOrderTest, UpdateRevokesTheClaimForever) {
  // The in-place rewrite latch survives later ANALYZEs: an older snapshot can
  // still resolve a pre-image, and no measurement of the current images speaks
  // for it.
  Analyze("Clustered");
  {
    TransactionContext ctx = database_->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, table,
                          ctx.GetTable("Clustered"));
    Iterator it = table->BeginFullScan(ctx.txn_);
    ASSERT_TRUE(it.IsValid());
    const RowPosition target = it.Position();
    ASSERT_SUCCESS(
        table->Update(ctx.txn_, target, Row({Value(1000000), Value("updated")}))
            .GetStatus());
    ASSERT_SUCCESS(ctx.PreCommit());
  }
  Analyze("Clustered");
  auto ctx = database_->BeginContext();
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, table,
                        ctx.GetTable("Clustered"));
  EXPECT_TRUE(table->RowsRewrittenInPlace());
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TableStatistics>, stats,
                        ctx.GetStats("Clustered"));
  EXPECT_NE(stats->LayoutGeneration(), 0U);
  EXPECT_EQ(ClusteredOrderColumn(*table, *stats), kNoClusteredColumn);
  EXPECT_FALSE(FullScanPlan(*table, *stats).ReportsClusteredOrder());
  ASSERT_SUCCESS(ctx.PreCommit());
}

TEST_F(FullScanClusteredOrderTest, DeleteRevokesTheClaim) {
  Analyze("Keyless");
  {
    TransactionContext ctx = database_->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, table,
                          ctx.GetTable("Keyless"));
    Iterator it = table->BeginFullScan(ctx.txn_);
    ASSERT_TRUE(it.IsValid());
    ASSERT_SUCCESS(table->Delete(ctx.txn_, it.Position()));
    ASSERT_SUCCESS(ctx.PreCommit());
  }
  Analyze("Keyless");
  auto ctx = database_->BeginContext();
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, table, ctx.GetTable("Keyless"));
  EXPECT_TRUE(table->RowsRewrittenInPlace());
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TableStatistics>, stats,
                        ctx.GetStats("Keyless"));
  EXPECT_EQ(ClusteredOrderColumn(*table, *stats), kNoClusteredColumn);
  ASSERT_SUCCESS(ctx.PreCommit());
}

TEST_F(FullScanClusteredOrderTest, ParallelShapeKeepsAndDmlSourceWithholds) {
  Analyze("Clustered");
  auto ctx = database_->BeginContext();
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, table,
                        ctx.GetTable("Clustered"));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TableStatistics>, stats,
                        ctx.GetStats("Clustered"));
  const std::vector<ColumnStats> columns{stats->Column(0)};
  const uint64_t proof = stats->LayoutGeneration();

  // At or above the parallel-scan threshold EmitExecutor picks the
  // morsel-parallel scan, whose morsel-ordered handoff still delivers the
  // stored chain order -- the claim survives, and the ordered parallel scan
  // refuses row-filter pushdown (deferred-row parking would reorder).
  {
    TableStatistics parallel(*stats);
    parallel.Assign(kParallelScanMinRows, columns, proof);
    FullScanPlan plan(*table, parallel);
    EXPECT_TRUE(plan.EmitsChainOrderedScan());
    EXPECT_TRUE(plan.ReportsClusteredOrder());
    EXPECT_TRUE(
        plan.IsOrderedBy({ColumnValueExp(ColumnName("Clustered.id"))}, {true}));
    EXPECT_NE(plan.ToString().find("clustered order"), std::string::npos);
    Executor executor = plan.EmitExecutor(ctx);
    ASSERT_NE(executor, nullptr);
    EXPECT_EQ(executor->GetStatus(), Status::kSuccess);
  }
  // Below the threshold the serial scan keeps the claim the same way.
  {
    TableStatistics serial_stats(*stats);
    serial_stats.Assign(kParallelScanMinRows - 1, columns, proof);
    FullScanPlan plan(*table, serial_stats);
    EXPECT_TRUE(plan.EmitsChainOrderedScan());
    EXPECT_TRUE(plan.ReportsClusteredOrder());
    EXPECT_NE(plan.ToString().find("clustered order: id ASC"),
              std::string::npos);
  }
  // The executor the small-table claim promises is the single-threaded chain
  // walk.
  {
    FullScanPlan plan(*table, *stats);
    Executor executor = plan.EmitExecutor(ctx);
    ASSERT_NE(dynamic_cast<PipelineExecutor*>(executor.get()), nullptr);
    std::ostringstream pipeline;
    executor->Dump(pipeline, 0);
    EXPECT_NE(pipeline.str().find("op=scan"), std::string::npos)
        << pipeline.str();
    EXPECT_EQ(pipeline.str().find("ParallelScan"), std::string::npos)
        << pipeline.str();
  }
  // A DML source scan resolves head versions under a write intent: not the
  // snapshot order this claim is about.
  {
    FullScanPlan dml_source(*table, *stats, std::numeric_limits<size_t>::max(),
                            /*lock_rows=*/true);
    EXPECT_FALSE(dml_source.EmitsChainOrderedScan());
    EXPECT_FALSE(dml_source.ReportsClusteredOrder());
  }
  // A pushed-down row cap keeps the serial scan -- a prefix of a sorted chain
  // is still sorted -- so the claim survives.
  {
    FullScanPlan capped(*table, *stats, 5);
    EXPECT_TRUE(capped.EmitsChainOrderedScan());
    EXPECT_TRUE(capped.ReportsClusteredOrder());
  }
  ASSERT_SUCCESS(ctx.PreCommit());
}

TEST_F(FullScanClusteredOrderTest, EmptyTableKeepsItsClaim) {
  TransactionContext ctx = database_->BeginContext();
  ASSIGN_OR_ASSERT_FAIL(
      Table, empty,
      database_->CreateTable(
          ctx, Schema("Empty", {Keyed("id", Constraint::kPrimaryKey)})));
  ASSERT_SUCCESS(ctx.PreCommit());
  Analyze("Empty");
  auto read = database_->BeginContext();
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, table, read.GetTable("Empty"));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TableStatistics>, stats,
                        read.GetStats("Empty"));
  EXPECT_EQ(stats->Rows(), 0U);
  // A vacuous order: there is nothing to sort, and the executor still walks the
  // chain in order.
  EXPECT_EQ(ClusteredOrderColumn(*table, *stats), 0);
  FullScanPlan plan(*table, *stats);
  EXPECT_TRUE(
      plan.IsOrderedBy({ColumnValueExp(ColumnName("Empty.id"))}, {true}));
  Executor executor = plan.EmitExecutor(read);
  EXPECT_EQ(executor->GetStatus(), Status::kSuccess);
  Row row;
  EXPECT_FALSE(executor->Next(&row, nullptr));
  ASSERT_SUCCESS(read.PreCommit());
}

TEST_F(FullScanClusteredOrderTest,
       WideTableFilteredScanWithIntegerPeekStillNarrowsProjection) {
  std::vector<Column> cols;
  cols.reserve(20);
  for (int i = 0; i < 20; ++i) {
    cols.emplace_back("c" + std::to_string(i), ValueType::kInt64);
  }
  {
    TransactionContext ctx = database_->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(
        Table, wide, database_->CreateTable(ctx, Schema("WidePeek", cols)));
    for (int r = 0; r < 50; ++r) {
      std::vector<Value> vals;
      vals.reserve(20);
      for (int c = 0; c < 20; ++c) {
        vals.emplace_back(int64_t{r + (c * 100)});
      }
      ASSERT_SUCCESS(wide.Insert(ctx.txn_, Row(std::move(vals))).GetStatus());
    }
    ASSERT_SUCCESS(ctx.PreCommit());
  }
  Analyze("WidePeek");

  auto ctx = database_->BeginContext();
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, table,
                        ctx.GetTable("WidePeek"));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TableStatistics>, stats,
                        ctx.GetStats("WidePeek"));
  cascades::Memo memo;
  const cascades::GroupId scan_g = memo.Build({"WidePeek"});
  memo.SetTableSchemas({{"WidePeek", table->GetSchema()}});
  const Expression pred = BinaryExpressionExp(
      ColumnValueExp(ColumnName("WidePeek", "c1")), BinaryOperation::kLessThan,
      ConstantValueExp(Value(int64_t{125})));
  memo.MergeScanFilter(scan_g, pred);
  const cascades::GroupId proj_g =
      memo.EnsureDerivedGroup({"WidePeek"}, "wide_peek_proj");
  memo.AddExpression(
      proj_g,
      cascades::LogicalExpression{
          .operation = cascades::LogicalOperator::kProjection,
          .children = {scan_g},
          .target_list = {NamedExpression("c0", ColumnValueExp(ColumnName(
                                                    "WidePeek", "c0"))),
                          NamedExpression("c2", ColumnValueExp(ColumnName(
                                                    "WidePeek", "c2")))}});
  cascades::RuleContext rctx;
  rctx.tables = {{"WidePeek", table}};
  rctx.statistics = {{"WidePeek", stats}};
  const cascades::RuleSet empty_rules;
  cascades::SearchEngine search(std::move(memo), empty_rules);

  const auto best = search.Optimize(proj_g, cascades::PhysicalProperties{},
                                    DefaultImplementationRules(), rctx);

  ASSERT_TRUE(best.has_value());
  if (!best) {
    return;
  }
  const Plan& best_plan = best->plan;
  ASSERT_NE(best_plan, nullptr);
  const FullScanPlan* leaf = nullptr;
  const PlanBase* cur = best_plan.get();
  while (cur != nullptr) {
    if (const auto* fs = dynamic_cast<const FullScanPlan*>(cur)) {
      leaf = fs;
      break;
    }
    if (const auto* p = dynamic_cast<const ProjectionPlan*>(cur)) {
      cur = p->GetSource().get();
    } else if (const auto* s = dynamic_cast<const SelectionPlan*>(cur)) {
      cur = s->Src().get();
    } else {
      break;
    }
  }
  ASSERT_NE(leaf, nullptr) << best_plan->ToString();
  const auto& proj = leaf->Projection();
  ASSERT_TRUE(proj.has_value()) << best_plan->ToString();
  if (!proj) {
    return;
  }
  EXPECT_EQ(proj->size(), 3U) << best_plan->ToString();
  EXPECT_FALSE(leaf->PeekCompares().empty()) << best_plan->ToString();

  Executor exec = best_plan->EmitExecutor(ctx);
  ASSERT_EQ(exec->GetStatus(), Status::kSuccess);
  std::vector<Row> rows;
  Row row;
  while (exec->Next(&row, nullptr)) {
    rows.push_back(row);
  }
  ASSERT_EQ(exec->GetStatus(), Status::kSuccess);
  EXPECT_EQ(rows.size(), 25U);
  for (const Row& out : rows) {
    ASSERT_EQ(out.Count(), 2U);
    EXPECT_LT(out[0].AsInt64(), 25);
    EXPECT_EQ(out[1].AsInt64(), out[0].AsInt64() + 200);
  }
  ASSERT_SUCCESS(ctx.PreCommit());
}

TEST_F(FullScanClusteredOrderTest,
       DisableClusteredOrderSuppressesIsOrderedByDumpAndNarrowedCopy) {
  Analyze("Clustered");
  auto ctx = database_->BeginContext();
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, table,
                        ctx.GetTable("Clustered"));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TableStatistics>, stats,
                        ctx.GetStats("Clustered"));
  const Expression id = ColumnValueExp(ColumnName("Clustered.id"));
  FullScanPlan plan(*table, *stats);
  ASSERT_TRUE(plan.ReportsClusteredOrder());
  ASSERT_TRUE(plan.IsOrderedBy({id}, {true}));

  plan.DisableClusteredOrder();
  FullScanPlan narrowed(plan, std::vector<slot_t>{0});
  std::ostringstream dump;
  plan.Dump(dump, 0);
  std::ostringstream narrowed_dump;
  narrowed.Dump(narrowed_dump, 0);

  EXPECT_FALSE(plan.ReportsClusteredOrder());
  EXPECT_FALSE(plan.IsOrderedBy({id}, {true}));
  EXPECT_FALSE(plan.IsOrderedBy({id}, {true}, {std::optional<bool>(true)}));
  EXPECT_EQ(plan.ToString().find("clustered order"), std::string::npos);
  EXPECT_EQ(dump.str().find("clustered order"), std::string::npos);
  EXPECT_FALSE(narrowed.ReportsClusteredOrder());
  EXPECT_FALSE(narrowed.IsOrderedBy({id}, {true}));
  EXPECT_EQ(narrowed_dump.str().find("clustered order"), std::string::npos);
  ASSERT_SUCCESS(ctx.PreCommit());
}

TEST_F(FullScanClusteredOrderTest,
       CorrelationOneWithoutNonDecreasingProofIsNotClustered) {
  auto ctx = database_->BeginContext();
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, table,
                        ctx.GetTable("Clustered"));
  const uint64_t gen = table->LayoutGeneration();
  ASSERT_NE(gen, 0U);
  const auto make_stats = [&](bool is_measured, bool is_non_decreasing,
                              size_t rows = 4) {
    TableStatistics st(table->GetSchema());
    st.Assign(rows,
              {ColumnStats::FromRawParts(
                   ValueType::kInt64, rows, 0, rows, {}, {}, {}, {},
                   /*correlation=*/1.0, 0.0, 0.0, 8.0, 0,
                   /*norms_exact_upper=*/false, is_measured, is_non_decreasing),
               ColumnStats::FromRawParts(ValueType::kVarChar, rows, 0, rows, {},
                                         {}, {}, {}, 0.0, 0.0, 0.0, 4.0, 0,
                                         false, is_measured, false)},
              gen, is_measured);
    return st;
  };

  const TableStatistics corr_only = make_stats(true, false);
  const TableStatistics unmeasured = make_stats(false, true);
  const TableStatistics proven = make_stats(true, true);
  const TableStatistics measured_empty = make_stats(true, true, 0);
  const FullScanPlan empty_base(*table, measured_empty);
  const FullScanPlan empty_narrowed(empty_base, std::vector<slot_t>{0});

  EXPECT_EQ(ClusteredOrderColumn(*table, corr_only), kNoClusteredColumn);
  EXPECT_EQ(ClusteredOrderColumn(*table, unmeasured), kNoClusteredColumn);
  EXPECT_EQ(ClusteredOrderColumn(*table, proven), 0);
  EXPECT_TRUE(empty_narrowed.GetStats().IsMeasured());
  EXPECT_EQ(empty_narrowed.GetStats().Rows(), 0U);
  ASSERT_SUCCESS(ctx.PreCommit());
}

TEST(FullScanPlanTest, UsesLiveRowsWhilePreservingAnalyzedRows) {
  const std::string name = "fs_live_" + RandomString();
  const Schema sc(
      name, {Column("id", ValueType::kInt64), Column("v", ValueType::kInt64)});
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db, Database::Create(name));
  TransactionContext ctx = db->BeginContext();
  ASSERT_SUCCESS(db->CreateTable(ctx, sc).GetStatus());
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, table, ctx.GetTable(name));

  auto make_stats = [&](size_t rows, uint64_t mods, uint64_t dels) {
    TableStatistics st(sc);
    st.Assign(
        rows,
        {ColumnStats::FromRawParts(ValueType::kInt64, rows, 0, rows, {}, {}, {},
                                   {}, 0.0, 0.0, 1.0, 8.0, 0, true, true),
         ColumnStats::FromRawParts(ValueType::kInt64, rows, 0, rows, {}, {}, {},
                                   {}, 0.0, 0.0, 1.0, 8.0, 0, true, true)},
        table->LayoutGeneration(), /*is_measured=*/true);
    st.SetModificationCount(mods);
    st.SetDeletedModificationCount(dels);
    return st;
  };

  FullScanPlan grown(*table, make_stats(1000, 500, 0));
  FullScanPlan narrowed(grown, std::vector<slot_t>{0});
  FullScanPlan with_pos(*table, make_stats(1000, 500, 0));
  with_pos.SetEmitRowPositionColumns("_pid", "_slot");
  FullScanPlan empty_grown(*table, make_stats(0, 500, 0));
  FullScanPlan shrunk(*table, make_stats(1000, 900, 900));

  EXPECT_EQ(grown.AccessRowCount(), 1500U);
  EXPECT_EQ(grown.EmitRowCount(), 1500U);
  EXPECT_EQ(grown.GetStats().Rows(), 1000U);
  EXPECT_EQ(grown.GetStats().LiveRows(), 1500U);
  EXPECT_EQ(narrowed.AccessRowCount(), 1500U);
  EXPECT_EQ(narrowed.GetStats().Rows(), 1000U);
  EXPECT_EQ(narrowed.GetStats().LiveRows(), 1500U);
  EXPECT_EQ(with_pos.AccessRowCount(), 1500U);
  EXPECT_EQ(with_pos.GetStats().Rows(), 1000U);
  EXPECT_EQ(with_pos.GetStats().LiveRows(), 1500U);
  EXPECT_EQ(empty_grown.AccessRowCount(), 500U);
  EXPECT_EQ(empty_grown.GetStats().Rows(), 0U);
  EXPECT_EQ(empty_grown.GetStats().LiveRows(), 500U);
  EXPECT_EQ(shrunk.AccessRowCount(), 100U);
  EXPECT_EQ(shrunk.GetStats().Rows(), 1000U);
  EXPECT_EQ(shrunk.GetStats().LiveRows(), 100U);

  ASSERT_SUCCESS(ctx.PreCommit());
}

}  // namespace tinylamb
