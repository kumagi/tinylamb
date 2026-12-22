/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "query/grouped_pipeline_lowering.hpp"

#include <gtest/gtest.h>

#include <cstdint>
#include <memory>
#include <sstream>
#include <thread>
#include <unordered_map>
#include <vector>

#include "common/join_kind.hpp"
#include "common/memory_budget.hpp"
#include "common/query_grant.hpp"
#include "common/random_string.hpp"
#include "common/scope_exit.hpp"
#include "common/status_or.hpp"
#include "common/value_type.hpp"
#include "database/database.hpp"
#include "database/transaction_context.hpp"
#include "executor/detail/pipeline/pipeline_ir.hpp"
#include "executor/detail/pipeline/tile_view_adapter.hpp"
#include "expression/aggregate_expression.hpp"
#include "expression/binary_expression.hpp"
#include "expression/cast_expression.hpp"
#include "expression/column_value.hpp"
#include "expression/constant_value.hpp"
#include "expression/data_chunk.hpp"
#include "expression/function_call_expression.hpp"
#include "expression/named_expression.hpp"
#include "expression/statement.hpp"
#include "plan/full_scan_plan.hpp"
#include "plan/group_by_plan.hpp"
#include "plan/product_plan.hpp"
#include "plan/selection_plan.hpp"
#include "plan/values_plan.hpp"
#include "query/sql_normalizer.hpp"
#include "table/table_statistics.hpp"
#include "type/column.hpp"
#include "type/row.hpp"
#include "type/schema.hpp"
#include "type/value.hpp"

namespace tinylamb {
namespace {

struct AlwaysSpillGuard {
  AlwaysSpillGuard() = default;
  AlwaysSpillGuard(const AlwaysSpillGuard&) = delete;
  AlwaysSpillGuard& operator=(const AlwaysSpillGuard&) = delete;
  AlwaysSpillGuard(AlwaysSpillGuard&&) = delete;
  AlwaysSpillGuard& operator=(AlwaysSpillGuard&&) = delete;
  ~AlwaysSpillGuard() { ProcessMemoryBudget::Global().ResetTestKnobs(); }
};

std::shared_ptr<PipelineSink> LowerGroupAggSink(TransactionContext* ctx,
                                                const Schema& schema) {
  SelectStatement select(
      {NamedExpression("k", ColumnValueExp("k")),
       NamedExpression("c", AggregateExpressionExp(AggregationType::kCount,
                                                   ColumnValueExp("*")))},
      {"v"}, Expression{});
  select.SetGroupBy({ColumnValueExp("k")});
  // Supply two unexecuted placeholder rows so R4a (upper_bound <= 1) does not
  // lower the grouped aggregate to serial OocSingletonReduceSink before
  // callers inspect its parallel GroupAgg sink.
  const Plan core_plan = std::make_shared<ValuesPlan>(
      schema,
      std::vector<Row>{Row({Value(int64_t{0})}), Row({Value(int64_t{1})})});
  auto graph_or = TryLowerGroupedStatementToPipeline(select, core_plan, *ctx);
  if (!graph_or.HasValue()) {
    return nullptr;
  }
  const auto& graph_opt = graph_or.Value();
  if (!graph_opt.has_value()) {
    return nullptr;
  }
  for (const PipelineStage& stage : graph_opt->stages) {
    if (stage.name == "GroupAgg" && stage.sink != nullptr) {
      return stage.sink;
    }
  }
  return nullptr;
}

std::unordered_map<int64_t, int64_t> DrainGroupCounts(
    PipelineContext* pctx, const std::shared_ptr<PipelineSource>& source) {
  std::unordered_map<int64_t, int64_t> counts;
  TileArena arena(nullptr, TileArenaBilling::kExternallyAccounted);
  TileView out;
  while (true) {
    out.Reset();
    arena.Reset();
    auto has_or = source->NextTile(pctx, arena, &out);
    EXPECT_TRUE(has_or.HasValue()) << has_or.GetStatus();
    if (!has_or.HasValue() || !has_or.Value()) {
      break;
    }
    for (uint32_t i = 0; i < out.Size(); ++i) {
      const Row row = out.RowAt(i);
      counts[row[0].AsInt64()] = row[1].AsInt64();
    }
  }
  return counts;
}

TEST(GroupedPipelineLoweringTest, OnSpillRequestedForwardsWorkerIdOnly) {
  AlwaysSpillGuard spill_guard;
  const Schema schema("v", {Column("k", ValueType::kInt64)});
  ASSIGN_OR_ASSERT_FAIL(
      std::unique_ptr<Database>, db,
      Database::Create("grouped_pipe_spill_" + RandomString()));
  auto ctx = db->BeginReadOnlyContext();
  std::shared_ptr<PipelineSink> sink = LowerGroupAggSink(&ctx, schema);
  ASSERT_NE(sink, nullptr);
  ASSERT_TRUE(sink->SupportsParallelConsume());
  ASSIGN_OR_ASSERT_FAIL(
      QueryMemoryGrant, grant,
      QueryMemoryCoordinator::Global().AcquireGrant(4ULL << 20, 256ULL << 10));
  PipelineContext pctx(&ctx, std::move(grant), 2);
  DataChunk chunk0(schema, 10);
  DataChunk chunk1(schema, 10);
  for (int64_t i = 0; i < 10; ++i) {
    chunk0.Append(Row({Value(i)}));
    chunk1.Append(Row({Value(10 + i)}));
  }

  TileArena arena(nullptr, TileArenaBilling::kExternallyAccounted);
  TileView tile0, tile1;
  ASSERT_EQ(TileViewFromDataChunk(chunk0, arena, &tile0), Status::kSuccess);
  ASSERT_EQ(TileViewFromDataChunk(chunk1, arena, &tile1), Status::kSuccess);

  ASSERT_EQ(sink->Init(&pctx, 2), Status::kSuccess);
  ASSERT_EQ(sink->ConsumeTile(&pctx, 0, tile0), Status::kSuccess);
  const size_t used_w0 = pctx.grant.UsedBytes();
  ASSERT_GT(used_w0, 0U);
  ASSERT_EQ(sink->ConsumeTile(&pctx, 1, tile1), Status::kSuccess);
  ASSERT_EQ(pctx.grant.UsedBytes(), 2U * used_w0);
  ProcessMemoryBudget::Global().SetTestAlwaysSpill(true);
  ASSERT_EQ(sink->OnSpillRequested(&pctx, 0), Status::kSuccess);
  const size_t used_after_spill_w0 = pctx.grant.UsedBytes();
  ASSERT_EQ(sink->OnSpillRequested(&pctx, 1), Status::kSuccess);
  const size_t used_after_spill_w1 = pctx.grant.UsedBytes();
  ASSERT_EQ(sink->Combine(&pctx), Status::kSuccess);
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<PipelineSource>, out_src,
                        sink->Finalize(&pctx));
  ASSERT_EQ(out_src->Open(&pctx), Status::kSuccess);
  const auto counts = DrainGroupCounts(&pctx, out_src);

  // Each worker charges its own RecursivePartitioner root writer buffers
  // (1,310,720 B here) after releasing its 256 KiB in-memory batch cache:
  // spilling worker 0 must leave worker 1's 256 KiB untouched, and spilling
  // worker 1 must then replace worker 1's 256 KiB with the same writer charge.
  ASSERT_GT(used_after_spill_w0, used_w0);
  const size_t writer_charge_per_worker = used_after_spill_w0 - used_w0;
  EXPECT_EQ(used_after_spill_w1, 2U * writer_charge_per_worker);
  EXPECT_EQ(counts.size(), 20U);
  for (int64_t i = 0; i < 20; ++i) {
    const auto it = counts.find(i);
    ASSERT_NE(it, counts.end());
    EXPECT_EQ(it->second, 1);
  }
  EXPECT_EQ(ctx.Abort(), Status::kSuccess);
  db->DeleteAll();
}

TEST(GroupedPipelineLoweringTest,
     ConcurrentConsumeAndWorkerSpillMatchesExpectedCounts) {
  AlwaysSpillGuard spill_guard;
  const Schema schema("v", {Column("k", ValueType::kInt64)});
  ASSIGN_OR_ASSERT_FAIL(
      std::unique_ptr<Database>, db,
      Database::Create("grouped_pipe_conc_" + RandomString()));
  auto ctx = db->BeginReadOnlyContext();
  std::shared_ptr<PipelineSink> sink = LowerGroupAggSink(&ctx, schema);
  ASSERT_NE(sink, nullptr);
  ASSERT_TRUE(sink->SupportsParallelConsume());
  ASSIGN_OR_ASSERT_FAIL(
      QueryMemoryGrant, grant,
      QueryMemoryCoordinator::Global().AcquireGrant(4ULL << 20, 256ULL << 10));
  PipelineContext pctx(&ctx, std::move(grant), 2);
  constexpr int64_t kKeys = 32;
  constexpr int kRounds = 16;
  ASSERT_EQ(sink->Init(&pctx, 2), Status::kSuccess);
  ProcessMemoryBudget::Global().SetTestAlwaysSpill(true);

  std::vector<Status> statuses(2, Status::kSuccess);
  auto run_worker = [&](size_t worker_id) {
    DataChunk chunk(schema, static_cast<size_t>(kKeys));
    for (int64_t k = 0; k < kKeys; ++k) {
      chunk.Append(Row({Value(k)}));
    }
    TileArena arena(nullptr, TileArenaBilling::kExternallyAccounted);
    TileView tile;
    const Status conv = TileViewFromDataChunk(chunk, arena, &tile);
    if (!conv.ok()) {
      statuses[worker_id] = conv;
      return;
    }
    for (int r = 0; r < kRounds; ++r) {
      Status st = sink->ConsumeTile(&pctx, worker_id, tile);
      if (!st.ok()) {
        statuses[worker_id] = st;
        return;
      }
      st = sink->OnSpillRequested(&pctx, worker_id);
      if (!st.ok()) {
        statuses[worker_id] = st;
        return;
      }
    }
  };
  std::thread t0(run_worker, 0);
  std::thread t1(run_worker, 1);
  t0.join();
  t1.join();
  ASSERT_EQ(statuses[0], Status::kSuccess);
  ASSERT_EQ(statuses[1], Status::kSuccess);
  ASSERT_EQ(sink->Combine(&pctx), Status::kSuccess);
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<PipelineSource>, out_src,
                        sink->Finalize(&pctx));
  ASSERT_EQ(out_src->Open(&pctx), Status::kSuccess);
  const auto counts = DrainGroupCounts(&pctx, out_src);

  EXPECT_EQ(counts.size(), static_cast<size_t>(kKeys));
  for (int64_t k = 0; k < kKeys; ++k) {
    const auto it = counts.find(k);
    ASSERT_NE(it, counts.end());
    EXPECT_EQ(it->second, 2 * kRounds);
  }
  EXPECT_EQ(ctx.Abort(), Status::kSuccess);
  db->DeleteAll();
}

TEST(GroupedPipelineLoweringTest,
     RetainedProgramRebuildsIndependentAggregateState) {
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create("grouped_replay_" + RandomString()));
  std::optional<HighQuery> query;
  std::weak_ptr<PlanBase> lifetime;
  {
    auto ctx = db->BeginReadOnlyContext();
    const Schema schema("v", {Column("k", ValueType::kInt64)});
    Plan core = std::make_shared<ValuesPlan>(
        schema,
        std::vector<Row>{Row({Value(1)}), Row({Value(1)}), Row({Value(2)})});
    lifetime = core;
    SelectStatement select(
        {NamedExpression("c", AggregateExpressionExp(AggregationType::kCount,
                                                     ColumnValueExp("*")))},
        {"v"}, Expression{});
    auto initial = TryLowerGroupedStatementToPipeline(select, core, ctx, {}, {},
                                                      false, {}, &query);
    ASSERT_TRUE(initial.HasValue()) << initial.GetStatus();
    ASSERT_TRUE(initial.Value());
    ASSERT_TRUE(query);
    ASSERT_EQ(ctx.Abort(), Status::kSuccess);
  }

  ASSERT_TRUE(lifetime.expired());
  EXPECT_GT(query->EstimatedBytes(), sizeof(HighQuery));
  auto ctx = db->BeginReadOnlyContext();
  PipelineGraph a, b;
  ASSERT_EQ(PipelineLowering::LowerHigh(*query, ctx, &a), Status::kSuccess);
  ASSERT_EQ(PipelineLowering::LowerHigh(*query, ctx, &b), Status::kSuccess);
  ASSERT_EQ(a.stages.size(), 2U);
  ASSERT_EQ(b.stages.size(), 2U);
  EXPECT_NE(a.stages[0].sink, b.stages[0].sink);
  EXPECT_EQ(a.estimated_grant_bytes, 0U);
  EXPECT_EQ(b.min_grant_bytes, 0U);

  for (auto* graph : {&a, &b}) {
    PipelineExecutor exec(&ctx, std::move(*graph));
    Row row;
    ASSERT_TRUE(exec.Next(&row, nullptr));
    ASSERT_EQ(row.Count(), 1U);
    EXPECT_EQ(row[0], Value(3));
    EXPECT_FALSE(exec.Next(&row, nullptr));
    ASSERT_EQ(exec.GetStatus(), Status::kSuccess);
  }
  ASSERT_EQ(ctx.Abort(), Status::kSuccess);
  db->DeleteAll();
}

TEST(GroupedPipelineLoweringTest, CaptureExplainFlagPropagatesToGraph) {
  const Schema schema("v", {Column("k", ValueType::kInt64)});
  ASSIGN_OR_ASSERT_FAIL(
      std::unique_ptr<Database>, db,
      Database::Create("grouped_pipe_explain_" + RandomString()));
  auto ctx = db->BeginReadOnlyContext();
  SelectStatement select(
      {NamedExpression("k", ColumnValueExp("k")),
       NamedExpression("c", AggregateExpressionExp(AggregationType::kCount,
                                                   ColumnValueExp("*")))},
      {"v"}, Expression{});
  select.SetGroupBy({ColumnValueExp("k")});
  const Plan core_plan =
      std::make_shared<ValuesPlan>(schema, std::vector<Row>{});

  ASSIGN_OR_ASSERT_FAIL(
      std::optional<PipelineGraph>, default_graph,
      TryLowerGroupedStatementToPipeline(select, core_plan, ctx,
                                         []() { return std::string("plan"); }));
  ASSIGN_OR_ASSERT_FAIL(std::optional<PipelineGraph>, enabled_graph,
                        TryLowerGroupedStatementToPipeline(
                            select, core_plan, ctx,
                            []() { return std::string("plan"); }, {}, true));

  if (!default_graph.has_value()) {
    FAIL() << "default_graph missing";
    return;
  }
  EXPECT_FALSE(default_graph->capture_explain);
  EXPECT_FALSE(static_cast<bool>(default_graph->plan_explain_producer));
  if (!enabled_graph.has_value()) {
    FAIL() << "enabled_graph missing";
    return;
  }
  EXPECT_TRUE(enabled_graph->capture_explain);
  EXPECT_TRUE(static_cast<bool>(enabled_graph->plan_explain_producer));

  EXPECT_EQ(ctx.Abort(), Status::kSuccess);
  db->DeleteAll();
}

TEST(GroupedPipelineLoweringTest,
     RoutesThroughRootStreamFusesFilterAndPrintsTypedExplain) {
  const std::string db_name = "grouped_pipe_root_" + RandomString();
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create(db_name));
  const Schema schema(
      "t", {Column("k", ValueType::kInt64), Column("b", ValueType::kBytes),
            Column("n", ValueType::kNumeric)});
  const Schema dim_s(
      "d", {Column("dk", ValueType::kInt64), Column("dv", ValueType::kInt64)});
  {
    auto wctx = db->BeginContext();
    ASSERT_TRUE(db->CreateTable(wctx, schema).HasValue());
    ASSERT_TRUE(db->CreateTable(wctx, dim_s).HasValue());
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->GetTable(wctx, "t"));
    ASSIGN_OR_ASSERT_FAIL(Table, dtbl, db->GetTable(wctx, "d"));
    for (int64_t i = 0; i < 20; ++i) {
      ASSERT_EQ(
          tbl.Insert(wctx.txn_, Row({Value(i % 4), Value::Bytes("bx"),
                                     Value::Numeric(Numeric128::FromInt64(i))}))
              .GetStatus(),
          Status::kSuccess);
    }
    ASSERT_EQ(
        dtbl.Insert(wctx.txn_, Row({Value(int64_t{1}), Value(int64_t{1})}))
            .GetStatus(),
        Status::kSuccess);
    ASSERT_EQ(wctx.txn_.PreCommit(), Status::kSuccess);
  }
  auto ctx = db->BeginReadOnlyContext();
  ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->GetTable(ctx, "t"));
  ASSIGN_OR_ASSERT_FAIL(Table, dtbl, db->GetTable(ctx, "d"));
  Plan scan_t = std::make_shared<FullScanPlan>(
      tbl, TableStatistics(schema).ScaleToRows(20000));
  Plan scan_d = std::make_shared<FullScanPlan>(
      dtbl, TableStatistics(dim_s).ScaleToRows(10));
  Plan filtered_d = std::make_shared<SelectionPlan>(
      scan_d,
      BinaryExpressionExp(ColumnValueExp(ColumnName("d", "dv")),
                          BinaryOperation::kEquals,
                          ConstantValueExp(Value(int64_t{1}))),
      TableStatistics(dim_s).ScaleToRows(2));
  Plan join_plan = std::make_shared<ProductPlan>(
      scan_t, std::vector<ColumnName>{ColumnName("t", "k")}, filtered_d,
      std::vector<ColumnName>{ColumnName("d", "dk")}, JoinKind::kInner);
  const Schema joined_schema = join_plan->GetSchema();

  Expression grp_a = BinaryExpressionExp(ColumnValueExp(ColumnName("t", "k")),
                                         BinaryOperation::kAdd,
                                         ConstantValueExp(Value(int64_t{1})));
  Expression grp_b = BinaryExpressionExp(ColumnValueExp(ColumnName("t", "k")),
                                         BinaryOperation::kAdd,
                                         ConstantValueExp(Value(int64_t{1})));
  Expression struct_expr = FunctionCallExp(
      "__struct_json__",
      {ConstantValueExp(Value("b")), ColumnValueExp(ColumnName("t", "b"))});
  SelectStatement select(
      {NamedExpression("gk", grp_b),
       NamedExpression("min_b", AggregateExpressionExp(
                                    AggregationType::kMin,
                                    ColumnValueExp(ColumnName("t", "b")))),
       NamedExpression("sum_n", AggregateExpressionExp(
                                    AggregationType::kSum,
                                    ColumnValueExp(ColumnName("t", "n")))),
       NamedExpression("any_st", AggregateExpressionExp(
                                     AggregationType::kAnyValue, struct_expr))},
      {"t"}, Expression{});
  select.SetGroupBy({grp_a});

  ASSIGN_OR_ASSERT_FAIL(
      std::optional<PipelineGraph>, graph_opt,
      TryLowerGroupedStatementToPipeline(select, join_plan, ctx, {}, {}, true));

  if (!graph_opt.has_value()) {
    FAIL() << "graph_opt missing";
    return;
  }
  PipelineGraph graph = std::move(*graph_opt);
  EXPECT_EQ(graph.output_schema.GetColumn(1).Type(), ValueType::kBytes);
  EXPECT_EQ(graph.output_schema.GetColumn(2).Type(), ValueType::kNumeric);
  EXPECT_EQ(graph.output_schema.GetColumn(3).Type(), ValueType::kStruct);
  bool saw_rpt_or_join_build = false;
  std::shared_ptr<PipelineSink> agg_sink;
  for (const PipelineStage& st : graph.stages) {
    if (st.name.find("RptTransfer") != std::string::npos ||
        st.name.find("HashBuild") != std::string::npos) {
      saw_rpt_or_join_build = true;
    }
    if (st.name == "GroupAgg") {
      agg_sink = st.sink;
    }
  }
  EXPECT_TRUE(saw_rpt_or_join_build);
  ASSERT_NE(agg_sink, nullptr);
  EXPECT_GT(agg_sink->MinWorkerBudgetBytes(), 0U);

  PipelineExecutor exec(&ctx, std::move(graph));
  DataChunk out;
  size_t total_rows = 0;
  while (exec.NextBatch(&out, 64) > 0) {
    total_rows += out.Size();
    out.Reset();
  }
  ASSERT_EQ(exec.GetStatus(), Status::kSuccess);
  EXPECT_EQ(total_rows, 1U);

  std::ostringstream dumped;
  exec.Dump(dumped, 0);
  EXPECT_NE(dumped.str().find("Aggregate input_rows="), std::string::npos)
      << dumped.str();
  EXPECT_EQ(ctx.Abort(), Status::kSuccess);
  db->DeleteAll();
}

TEST(GroupedPipelineLoweringTest, LowersAvgOnNumericAsNumericTypeAndExecutes) {
  const Schema schema(
      "t", {Column("k", ValueType::kInt64), Column("n", ValueType::kNumeric)});
  std::vector<Row> rows;
  rows.emplace_back(std::vector<Value>{
      Value(int64_t{1}), Value::Numeric(Numeric128::FromInt64(10))});
  rows.emplace_back(std::vector<Value>{
      Value(int64_t{1}), Value::Numeric(Numeric128::FromInt64(20))});
  rows.emplace_back(std::vector<Value>{
      Value(int64_t{1}), Value::Numeric(Numeric128::FromInt64(30))});
  const Plan core_plan = std::make_shared<ValuesPlan>(schema, std::move(rows));
  SelectStatement select(
      {NamedExpression("k", ColumnValueExp("k")),
       NamedExpression("avg_n", AggregateExpressionExp(AggregationType::kAvg,
                                                       ColumnValueExp("n")))},
      {"t"}, Expression{});
  select.SetGroupBy({ColumnValueExp("k")});
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create("grouped_avg_num_" + RandomString()));
  auto ctx = db->BeginReadOnlyContext();

  ASSIGN_OR_ASSERT_FAIL(
      std::optional<PipelineGraph>, graph_opt,
      TryLowerGroupedStatementToPipeline(select, core_plan, ctx));
  if (!graph_opt.has_value()) {
    FAIL() << "graph_opt missing";
    return;
  }
  EXPECT_EQ(graph_opt->output_schema.GetColumn(1).Type(), ValueType::kNumeric);
  PipelineExecutor exec(&ctx, std::move(*graph_opt));
  DataChunk out;
  std::vector<Row> got;
  while (exec.NextBatch(&out, 64) > 0) {
    for (size_t i = 0; i < out.Size(); ++i) {
      got.push_back(out.RowAt(i));
    }
    out.Reset();
  }

  ASSERT_EQ(exec.GetStatus(), Status::kSuccess);
  ASSERT_EQ(got.size(), 1U);
  EXPECT_EQ(got[0][0].AsInt64(), 1);
  EXPECT_EQ(got[0][1].type, ValueType::kNumeric);
  EXPECT_EQ(got[0][1], Value::Numeric(Numeric128::FromInt64(20)));
  EXPECT_EQ(ctx.Abort(), Status::kSuccess);
  db->DeleteAll();
}

TEST(GroupedPipelineLoweringTest, LowersNestedGroupByPlanAndHandlesBailout) {
  const Schema base_schema("emp", {Column("dept", ValueType::kInt64),
                                   Column("sal", ValueType::kInt64)});
  std::vector<Row> rows;
  rows.reserve(30);
  for (int64_t i = 0; i < 30; ++i) {
    rows.emplace_back(
        std::vector<Value>{Value(i % 6), Value((i % 3 + 1) * 10)});
  }
  auto values = std::make_shared<ValuesPlan>(base_schema, std::move(rows));

  SelectStatement inner_stmt(
      {NamedExpression("dept", ColumnValueExp("dept")),
       NamedExpression("tot", AggregateExpressionExp(AggregationType::kSum,
                                                     ColumnValueExp("sal")))},
      {"emp"}, Expression{});
  inner_stmt.SetGroupBy({ColumnValueExp("dept")});
  const Schema inner_out("inner_gb", {Column("dept", ValueType::kInt64),
                                      Column("tot", ValueType::kInt64)});
  auto inner_gb = std::make_shared<GroupByPlan>(
      values, std::make_shared<SelectStatement>(inner_stmt), inner_out,
      /*grouped=*/true);

  SelectStatement outer_stmt(
      {NamedExpression("tot", ColumnValueExp("tot")),
       NamedExpression("cnt", AggregateExpressionExp(AggregationType::kCount,
                                                     ColumnValueExp("*")))},
      {"inner_gb"}, Expression{});
  outer_stmt.SetGroupBy({ColumnValueExp("tot")});
  outer_stmt.SetOrderBy(
      {SelectStatement::OrderByTerm{.expression = ColumnValueExp("tot"),
                                    .ascending = true,
                                    .nulls_first = std::nullopt,
                                    .ordinal_resolved = false,
                                    .resolved_ordinal = 0}});
  const Schema outer_out("outer_gb", {Column("tot", ValueType::kInt64),
                                      Column("cnt", ValueType::kInt64)});
  auto outer_gb = std::make_shared<GroupByPlan>(
      inner_gb, std::make_shared<SelectStatement>(outer_stmt), outer_out,
      /*grouped=*/true);

  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create("nested_gb_plan_" + RandomString()));
  const ScopeExit cleanup([&] { db->DeleteAll(); });
  auto ctx = db->BeginReadOnlyContext();
  PipelineLoweringOptions opts;
  opts.bind_high = MakeGroupedBinder();
  opts.requested_dop = 4;

  ASSIGN_OR_ASSERT_FAIL(PipelineGraph, graph,
                        PipelineLowering::Lower(outer_gb, ctx, opts));
  for (const PipelineStage& st : graph.stages) {
    EXPECT_EQ(dynamic_cast<const LegacySource*>(st.source.get()), nullptr)
        << st.name;
  }
  PipelineExecutor exec(&ctx, std::move(graph));
  std::vector<Row> got;
  DataChunk out;
  while (exec.NextBatch(&out, 64) > 0) {
    for (size_t i = 0; i < out.Size(); ++i) {
      got.push_back(out.RowAt(i));
    }
    out.Reset();
  }

  ASSERT_EQ(exec.GetStatus(), Status::kSuccess);
  ASSERT_EQ(got.size(), 3U);
  EXPECT_EQ(got[0][0].AsInt64(), 50);
  EXPECT_EQ(got[0][1].AsInt64(), 2);
  EXPECT_EQ(got[1][0].AsInt64(), 100);
  EXPECT_EQ(got[1][1].AsInt64(), 2);
  EXPECT_EQ(got[2][0].AsInt64(), 150);
  EXPECT_EQ(got[2][1].AsInt64(), 2);

  SelectStatement bail_stmt(
      {NamedExpression("dept", ColumnValueExp("dept")),
       NamedExpression("tot", AggregateExpressionExp(AggregationType::kSum,
                                                     ColumnValueExp("sal")))},
      {"emp"}, Expression{});
  bail_stmt.SetGroupBy({ColumnValueExp("missing_col")});
  auto bail_gb = std::make_shared<GroupByPlan>(
      values, std::make_shared<SelectStatement>(bail_stmt), inner_out,
      /*grouped=*/true);
  EXPECT_TRUE(MakeGroupedBinder()(bail_gb).empty());
  EXPECT_EQ(ctx.Abort(), Status::kSuccess);
}

TEST(GroupedPipelineLoweringTest, GroupedSelectOrderLimitSetsTopKHint) {
  const Schema schema(
      "v", {Column("k", ValueType::kInt64), Column("x", ValueType::kInt64)});
  std::vector<Row> rows;
  rows.reserve(500);
  for (int64_t i = 0; i < 500; ++i) {
    rows.emplace_back(std::vector<Value>{Value(i % 100), Value(i)});
  }
  const Plan core_plan = std::make_shared<ValuesPlan>(schema, std::move(rows));
  SelectStatement select(
      {NamedExpression("k", ColumnValueExp("k")),
       NamedExpression("s", AggregateExpressionExp(AggregationType::kSum,
                                                   ColumnValueExp("x")))},
      {"v"}, Expression{});
  select.SetGroupBy({ColumnValueExp("k")});
  select.SetOrderBy(
      {SelectStatement::OrderByTerm{.expression = ColumnValueExp("s"),
                                    .ascending = false,
                                    .nulls_first = std::nullopt,
                                    .ordinal_resolved = false,
                                    .resolved_ordinal = 0}});
  select.SetLimit(4);
  select.SetOffset(1);
  ASSIGN_OR_ASSERT_FAIL(
      std::unique_ptr<Database>, db,
      Database::Create("grouped_topk_hint_" + RandomString()));
  const ScopeExit cleanup([&] { db->DeleteAll(); });
  auto ctx = db->BeginReadOnlyContext();

  ASSIGN_OR_ASSERT_FAIL(
      std::optional<PipelineGraph>, graph_opt,
      TryLowerGroupedStatementToPipeline(select, core_plan, ctx, {}, {}, true));
  if (!graph_opt.has_value()) {
    FAIL() << "graph_opt missing";
    return;
  }
  const auto& flow = graph_opt->column_flow;
  const auto grouped = flow.find("op=reduce");
  ASSERT_NE(grouped, std::string::npos) << flow;
  const auto projected = flow.find("op=map", grouped);
  ASSERT_NE(projected, std::string::npos) << flow;
  EXPECT_NE(flow.find("op=topn", projected), std::string::npos) << flow;
  PipelineExecutor exec(&ctx, std::move(*graph_opt));
  std::vector<Row> got;
  DataChunk out;
  while (exec.NextBatch(&out, 64) > 0) {
    for (size_t i = 0; i < out.Size(); ++i) {
      got.push_back(out.RowAt(i));
    }
    out.Reset();
  }

  ASSERT_EQ(exec.GetStatus(), Status::kSuccess);
  ASSERT_EQ(got.size(), 4U);
  EXPECT_EQ(got[0][0].AsInt64(), 98);
  EXPECT_EQ(got[1][0].AsInt64(), 97);
  EXPECT_EQ(got[2][0].AsInt64(), 96);
  EXPECT_EQ(got[3][0].AsInt64(), 95);
  EXPECT_EQ(ctx.Abort(), Status::kSuccess);
}

TEST(GroupedPipelineLoweringTest,
     DistinctOverHiddenOrderPreservesOrderAndWithTies) {
  const Schema schema(
      "v", {Column("g", ValueType::kInt64), Column("b", ValueType::kInt64),
            Column("w", ValueType::kInt64)});
  std::vector<Row> rows{
      Row({Value(int64_t{1}), Value(int64_t{10}), Value(int64_t{30})}),
      Row({Value(int64_t{2}), Value(int64_t{10}), Value(int64_t{30})}),
      Row({Value(int64_t{3}), Value(int64_t{20}), Value(int64_t{10})}),
      Row({Value(int64_t{4}), Value(int64_t{30}), Value(int64_t{10})}),
      Row({Value(int64_t{5}), Value(int64_t{40}), Value(int64_t{20})}),
  };
  const Plan core_plan = std::make_shared<ValuesPlan>(schema, std::move(rows));
  auto make_stmt = [](bool with_ties, std::optional<size_t> limit) {
    SelectStatement select({NamedExpression("b", ColumnValueExp("b"))}, {"v"},
                           Expression{});
    select.SetDistinct(true);
    select.SetGroupBy({ColumnValueExp("g"), ColumnValueExp("b")});
    select.SetOrderBy({SelectStatement::OrderByTerm{
        .expression =
            AggregateExpressionExp(AggregationType::kMin, ColumnValueExp("w")),
        .ascending = true,
        .nulls_first = std::nullopt,
        .ordinal_resolved = false,
        .resolved_ordinal = 0}});
    if (limit.has_value()) {
      select.SetLimit(*limit);
    }
    select.SetWithTies(with_ties);
    return select;
  };
  ASSIGN_OR_ASSERT_FAIL(
      std::unique_ptr<Database>, db,
      Database::Create("grouped_distinct_hidden_" + RandomString()));
  const ScopeExit cleanup([&] { db->DeleteAll(); });
  auto ctx = db->BeginReadOnlyContext();
  auto run = [&](const SelectStatement& stmt) {
    auto graph_or =
        TryLowerGroupedStatementToPipeline(stmt, core_plan, ctx, {}, {}, true);
    EXPECT_TRUE(graph_or.HasValue()) << graph_or.GetStatus();
    std::vector<int64_t> out_vals;
    if (!graph_or.HasValue() || !graph_or.Value().has_value()) {
      ADD_FAILURE() << "expected grouped pipeline lowering";
      return out_vals;
    }
    PipelineExecutor exec(&ctx, std::move(*graph_or.Value()));
    DataChunk chunk;
    while (exec.NextBatch(&chunk, 64) > 0) {
      for (size_t i = 0; i < chunk.Size(); ++i) {
        EXPECT_EQ(chunk.ColumnCount(), 1U);
        out_vals.push_back(chunk.RowAt(i)[0].AsInt64());
      }
      chunk.Reset();
    }
    EXPECT_EQ(exec.GetStatus(), Status::kSuccess);
    return out_vals;
  };

  const auto all = run(make_stmt(/*with_ties=*/false, std::nullopt));
  const auto tied = run(make_stmt(/*with_ties=*/true, size_t{1}));

  ASSERT_EQ(all.size(), 4U);
  EXPECT_EQ(all[2], 40);
  EXPECT_EQ(all[3], 10);
  EXPECT_TRUE((all[0] == 20 && all[1] == 30) || (all[0] == 30 && all[1] == 20));
  ASSERT_EQ(tied.size(), 2U);
  EXPECT_TRUE((tied[0] == 20 && tied[1] == 30) ||
              (tied[0] == 30 && tied[1] == 20));
  EXPECT_EQ(ctx.Abort(), Status::kSuccess);
}

TEST(GroupedPipelineLoweringTest,
     AnyValueStripsNotNullAndConstraintsWhileKeepingCollation) {
  Column pk("id", ValueType::kVarChar, Constraint(Constraint::kPrimaryKey));
  pk.SetNotNull(true);
  pk.SetCollation(static_cast<uint8_t>(Collation::kCaseInsensitive));
  const Schema schema("v", {pk});
  const Plan core_plan =
      std::make_shared<ValuesPlan>(schema, std::vector<Row>{});
  SelectStatement select(
      {NamedExpression("x", AggregateExpressionExp(AggregationType::kAnyValue,
                                                   ColumnValueExp("id")))},
      {"v"}, Expression{});
  ASSIGN_OR_ASSERT_FAIL(
      std::unique_ptr<Database>, db,
      Database::Create("grouped_any_value_meta_" + RandomString()));
  const ScopeExit cleanup([&] { db->DeleteAll(); });
  auto ctx = db->BeginReadOnlyContext();

  const auto tail = BindGroupedTail(select, core_plan, ctx, {}, {});
  ASSERT_TRUE(tail.has_value());
  ASSERT_FALSE(tail->empty());
  const Column& out_col = tail->back().schema.GetColumn(0);
  EXPECT_FALSE(out_col.IsNotNull());
  EXPECT_TRUE(out_col.GetConstraint().IsNothing());
  EXPECT_EQ(static_cast<Collation>(out_col.GetCollation()),
            Collation::kCaseInsensitive);

  ASSIGN_OR_ASSERT_FAIL(std::optional<PipelineGraph>, graph_opt,
                        TryLowerGroupedStatementToPipeline(select, core_plan,
                                                           ctx, {}, {}, false));
  ASSERT_TRUE(graph_opt.has_value());
  PipelineExecutor exec(&ctx, std::move(*graph_opt));
  DataChunk chunk;
  std::vector<Row> got;
  while (exec.NextBatch(&chunk, 64) > 0) {
    for (size_t i = 0; i < chunk.Size(); ++i) {
      got.push_back(chunk.RowAt(i));
    }
    chunk.Reset();
  }

  ASSERT_EQ(exec.GetStatus(), Status::kSuccess);
  ASSERT_EQ(got.size(), 1U);
  EXPECT_TRUE(got[0][0].IsNull());
  EXPECT_EQ(ctx.Abort(), Status::kSuccess);
}

TEST(GroupedPipelineLoweringPartialAggTest,
     PreservesAndDistinguishesPartialAggMode) {
  const auto make_sum = [](PartialAggMode mode) {
    auto agg = std::make_shared<AggregateExpression>(
        AggregationType::kSum, ColumnValueExp("x"), /*distinct=*/false);
    agg->SetArrayElementSqlType("INT64");
    agg->SetPartialMode(mode);
    return Expression(std::move(agg));
  };
  const Expression s_none = make_sum(PartialAggMode::kNone);
  const Expression s_none2 = make_sum(PartialAggMode::kNone);
  const Expression s_part = make_sum(PartialAggMode::kPartial);
  const Expression s_part2 = make_sum(PartialAggMode::kPartial);
  const Expression s_fin = make_sum(PartialAggMode::kFinal);
  auto min_dist = std::make_shared<AggregateExpression>(
      AggregationType::kMin, ColumnValueExp("x"), /*distinct=*/true);
  min_dist->SetArrayElementSqlType("INT64");
  min_dist->SetPartialMode(PartialAggMode::kPartial);
  SelectStatement strip_stmt;
  strip_stmt.SetSelectList({NamedExpression("m", std::move(min_dist))});
  const auto make_sibling_join = [](PartialAggMode rhs_mode) {
    auto lhs = std::make_shared<SelectStatement>();
    SelectSource ls;
    ls.table = "events";
    lhs->SetSources({std::move(ls)});
    lhs->SetGroupBy({ColumnValueExp("g")});
    lhs->SetSelectList(
        {NamedExpression("g", ColumnValueExp("g")),
         NamedExpression("n", std::make_shared<AggregateExpression>(
                                  AggregationType::kCount, ColumnValueExp("*"),
                                  /*distinct=*/false))});
    auto rhs = std::make_shared<SelectStatement>();
    SelectSource rs;
    rs.table = "events";
    rhs->SetSources({std::move(rs)});
    rhs->SetGroupBy({ColumnValueExp("g")});
    auto rsum = std::make_shared<AggregateExpression>(
        AggregationType::kSum, ColumnValueExp("v"), /*distinct=*/false);
    rsum->SetArrayElementSqlType("INT64");
    rsum->SetPartialMode(rhs_mode);
    rhs->SetSelectList({NamedExpression("g", ColumnValueExp("g")),
                        NamedExpression("total", std::move(rsum))});
    SelectSource oa;
    oa.alias = "a";
    oa.query = std::move(lhs);
    SelectSource ob;
    ob.alias = "b";
    ob.query = std::move(rhs);
    ob.join_type = JoinType::kInner;
    ob.join_condition = BinaryExpressionExp(
        ColumnValueExp(ColumnName("a", "g")), BinaryOperation::kEquals,
        ColumnValueExp(ColumnName("b", "g")));
    SelectStatement outer;
    outer.SetSources({std::move(oa), std::move(ob)});
    outer.SetSelectList(
        {NamedExpression("g", ColumnValueExp(ColumnName("a", "g"))),
         NamedExpression("n", ColumnValueExp(ColumnName("a", "n"))),
         NamedExpression("total", ColumnValueExp(ColumnName("b", "total")))});
    return outer;
  };
  SelectStatement fuse_plain = make_sibling_join(PartialAggMode::kNone);
  SelectStatement fuse_partial = make_sibling_join(PartialAggMode::kPartial);
  SelectStatement fuse_final = make_sibling_join(PartialAggMode::kFinal);

  const bool stripped = StripIdempotentDistinctAggregates(&strip_stmt);
  const size_t fused_plain = FuseSiblingDerivedAggregates(&fuse_plain);
  const size_t fused_partial = FuseSiblingDerivedAggregates(&fuse_partial);
  const size_t fused_final = FuseSiblingDerivedAggregates(&fuse_final);

  EXPECT_TRUE(select_rewrite_detail::ExprAstEquals(s_none, s_none2));
  EXPECT_TRUE(select_rewrite_detail::ExprAstEquals(s_part, s_part2));
  EXPECT_FALSE(select_rewrite_detail::ExprAstEquals(s_none, s_part));
  EXPECT_FALSE(select_rewrite_detail::ExprAstEquals(s_none, s_fin));
  EXPECT_FALSE(select_rewrite_detail::ExprAstEquals(s_part, s_fin));
  ASSERT_TRUE(stripped);
  ASSERT_EQ(strip_stmt.SelectList().size(), 1U);
  const auto& stripped_agg =
      strip_stmt.SelectList()[0].expression->AsAggregateExpression();
  EXPECT_FALSE(stripped_agg.Distinct());
  EXPECT_EQ(stripped_agg.GetPartialMode(), PartialAggMode::kPartial);
  EXPECT_EQ(stripped_agg.ArrayElementSqlType(), "INT64");
  EXPECT_EQ(fused_plain, 1U);
  EXPECT_EQ(fused_partial, 0U);
  EXPECT_EQ(fused_final, 0U);
}

}  // namespace
}  // namespace tinylamb
