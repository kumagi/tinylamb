/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "executor/high_ir.hpp"

#include <array>
#include <limits>
#include <memory>
#include <sstream>
#include <vector>

#include "common/memory_budget.hpp"
#include "common/random_string.hpp"
#include "common/scope_exit.hpp"
#include "common/test_util.hpp"
#include "database/database.hpp"
#include "executor/detail/pipeline/ooc_sinks.hpp"
#include "executor/detail/pipeline/pipeline_ops.hpp"
#include "executor/detail/relation.hpp"
#include "executor/pipeline_lowering.hpp"
#include "expression/aggregate_expression.hpp"
#include "expression/binary_expression.hpp"
#include "expression/parameter_slot.hpp"
#include "expression/statement.hpp"
#include "expression/window_function_expression.hpp"
#include "gtest/gtest.h"
#include "plan/aggregation_plan.hpp"
#include "plan/full_scan_plan.hpp"
#include "plan/product_plan.hpp"
#include "plan/projection_plan.hpp"
#include "plan/recursive_cte_plan.hpp"
#include "plan/set_operation_plan.hpp"
#include "plan/sort_plan.hpp"
#include "plan/values_plan.hpp"

namespace tinylamb {
namespace {
Plan Input(std::string_view name) {
  return std::make_shared<ValuesPlan>(
      Schema(name,
             {Column("k", ValueType::kInt64), Column("s", ValueType::kInt64),
              Column("x", ValueType::kInt64)}),
      std::vector<Row>{Row({Value(1), Value(2), Value(5)}),
                       Row({Value(1), Value(2), Value(7)}),
                       Row({Value(), Value(2), Value(9)})});
}

const HighProgram::Node* FindInstruction(const HighProgram& high,
                                         const PlanBase* plan) {
  for (const auto& n : high.Instructions())
    if (n.resource_id == plan->ResourceId()) return &n;
  return nullptr;
}

TEST(HighProgramTest, ReduceOwnsGroupDomainAndInputCardinality) {
  Plan root = std::make_shared<HashAggregatePlan>(
      Input("a"),
      AggregatePayload{
          .group_keys = {NamedExpression("k", ColumnValueExp("a.k"))},
          .aggregates = {NamedExpression(
              "total", AggregateExpressionExp(AggregationType::kSum,
                                              ColumnValueExp("a.x")))},
          .estimated_groups = 2.0});

  const auto high = ImportHigh(root);
  const auto* reduce = FindInstruction(high, root.get());

  ASSERT_NE(reduce, nullptr);
  EXPECT_EQ(reduce->input_rows, 3U);
  EXPECT_EQ(reduce->group_domain, 2U);
}

TEST(HighProgramTest, InstructionsOwnDataFlowAfterPlanDestruction) {
  HighProgram program = ImportHigh([]() -> Plan {
    const auto source = Input("t");
    auto sum = BinaryExpressionExp(ColumnValueExp("t.x"), BinaryOperation::kAdd,
                                   ColumnValueExp("t.k"));
    return std::make_shared<ProjectionPlan>(
        source, std::vector<NamedExpression>{{"total", sum}});
  }());

  auto code = program.Instructions();

  ASSERT_EQ(code.size(), 2U);
  EXPECT_EQ(code.front().op, HighOp::kValues);
  EXPECT_EQ(code.back().op, HighOp::kMap);
  ASSERT_EQ(code.back().inputs.size(), 1U);
  EXPECT_EQ(code.back().inputs.front().producer, 0U);
  EXPECT_EQ(code.back().inputs.front().required, (HighProgram::Mask{1, 0, 1}));
  ASSERT_EQ(code.back().columns.size(), 1U);
  EXPECT_EQ(code.back().columns[0].name, "total");
  auto result = code.back().columns[0].expression->TryEvaluate(
      Row({Value(1), Value(2), Value(5)}), code[0].schema);
  ASSERT_TRUE(result.HasValue());
  EXPECT_EQ(result.Value(), Value(6));
}

TEST(HighProgramTest, BoundInstructionsParticipateInBackwardDataFlow) {
  const Plan source = Input("t");
  HighProgram::Tail tail(3);
  auto& group = tail[0];
  group.op = HighOp::kReduce;
  group.schema = Schema("g", {Column("k", ValueType::kInt64),
                              Column("total", ValueType::kInt64)});
  group.groups.emplace_back("k", ColumnValueExp("t.k"));
  group.columns.emplace_back(
      "total",
      AggregateExpressionExp(AggregationType::kSum, ColumnValueExp("t.x")));
  tail[1].op = HighOp::kOrder;
  tail[1].schema = group.schema;
  tail[1].order.push_back(
      {ColumnValueExp("g.total"), false, std::nullopt, Collation::kNone});
  tail[2].op = HighOp::kMap;
  tail[2].schema = Schema("out", {Column("k", ValueType::kInt64)});
  tail[2].columns.emplace_back("k", ColumnValueExp("g.k"));

  auto high = ImportHigh(source, std::move(tail));
  auto code = high.Instructions();

  ASSERT_EQ(code.size(), 4U);
  for (size_t i = 1; i < code.size(); ++i) {
    EXPECT_EQ(code[i].resource_id, 0U);
    ASSERT_EQ(code[i].inputs.size(), 1U);
    EXPECT_EQ(code[i].inputs.front().producer, i - 1);
  }
  EXPECT_EQ(code[0].live, HighProgram::Mask({1, 0, 1}));
  EXPECT_EQ(code[1].live, HighProgram::Mask({1, 1}));
  EXPECT_EQ(code[2].live, HighProgram::Mask({1, 0}));
}

TEST(HighProgramTest, SetInputsShareOneNumberingAndColumnLifetime) {
  const auto high = [] {
    auto input = Input("t");
    auto branch = [&](const char* column) {
      HighProgram::Node project;
      project.op = HighOp::kMap;
      project.columns.emplace_back("v", ColumnValueExp(column));
      project.schema = Schema("", {Column("v", ValueType::kInt64)});
      return BindHighTail(input, {std::move(project)});
    };
    return ImportHigh(std::make_shared<SetOperationPlan>(
        std::vector<Plan>{branch("t.k"), branch("t.x")},
        SetOperationKind::kUnionAll));
  }();

  ASSERT_SUCCESS(high.GetStatus());
  const auto code = high.Instructions();
  ASSERT_EQ(code.size(), 4U);
  EXPECT_EQ(code[0].live, HighProgram::Mask({1, 0, 1}));
  EXPECT_EQ(code[1].inputs.at(0).producer, 0U);
  EXPECT_EQ(code[2].inputs.at(0).producer, 0U);
  EXPECT_EQ(code[1].inputs.at(0).last_use, HighProgram::Mask({1, 0, 0}));
  EXPECT_EQ(code[2].inputs.at(0).last_use, HighProgram::Mask({0, 0, 1}));
  EXPECT_EQ(code[3].op, HighOp::kSet);
  EXPECT_EQ(code[3].inputs.at(0).producer, 1U);
  EXPECT_EQ(code[3].inputs.at(1).producer, 2U);
}

TEST(HighProgramTest, RejectsInconsistentSetInputWidthBeforeLowering) {
  HighProgram::Node node;
  node.op = HighOp::kSet;
  node.schema = Schema("", {Column("v", ValueType::kInt64)});

  auto high = ImportHigh(Input("t"), {node});

  EXPECT_EQ(high.GetStatus().GetCode(), StatusCode::kInvalidArgument);
}

TEST(HighProgramTest, CorrelatedRegionRetainsOnlyCapturedColumnsAfterBinding) {
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create("region_" + RandomString()));
  const ScopeExit cleanup([&] { db->DeleteAll(); });
  auto ctx = db->BeginReadOnlyContext();
  size_t binds = 0;
  auto query = [&] {
    HighProgram::Node caller;
    caller.op = HighOp::kMap;
    caller.schema = Schema("", {Column("v", ValueType::kInt64)});
    caller.columns.emplace_back(
        "v", QueryExpressionExp(std::make_shared<SelectStatement>()));
    PipelineContext::SubqueryExecuteFn scope;
    scope.bind =
        [&](TransactionContext&, const SelectStatement&, HighRegion& region,
            const Schema&,
            HighRegionScope&) -> StatusOr<std::shared_ptr<HighProgram>> {
      ++binds;
      region.captures.push_back(2);
      HighProgram::Tail body(2);
      body[0].op = HighOp::kDummyScan;
      body[1].op = HighOp::kMap;
      body[1].schema = caller.schema;
      body[1].inputs = {{0, {}, {}}};
      body[1].columns.emplace_back(
          "v", std::make_shared<ParameterSlot>(region.capture_base,
                                               ValueType::kInt64, nullptr));
      return std::make_shared<HighProgram>(std::move(body));
    };
    return PipelineLowering::Bind(Input("t"), ctx, {}, {caller}, scope);
  }();

  ASSERT_SUCCESS(query.program.GetStatus());
  const auto code = query.program.Instructions();
  ASSERT_EQ(code.size(), 4U);
  EXPECT_EQ(query.program.Output().producer, 1U);
  EXPECT_EQ(code[0].live, HighProgram::Mask({0, 0, 1}));
  EXPECT_EQ(code[1].regions.at(0).root, 3U);
  EXPECT_EQ(code[3].inputs.at(0).producer, 2U);
  for (int run = 0; run < 2; ++run) {
    PipelineGraph graph;
    ASSERT_SUCCESS(PipelineLowering::LowerHigh(query, ctx, &graph));
    ASSERT_NE(graph.subquery_executor.calls, nullptr);
    ASSERT_EQ(graph.subquery_executor.calls->entries.size(), 1u);
    const auto& call = graph.subquery_executor.calls->entries.front();
    ASSERT_NE(call.target, nullptr);
    const auto body = call.target;
    ASSERT_EQ(body->stages.size(), 1u);
    ASSERT_EQ(body->batches.size(), 1u);
    const auto* code_address = &body->batches.front();
    auto first = std::make_shared<PipelineFrame>();
    auto second = std::make_shared<PipelineFrame>();
    first->captures = {Value(11)};
    second->captures = {Value(13)};
    PipelineExecutor left(&ctx, body, first);
    PipelineExecutor right(&ctx, body, second);
    Row sample;
    ASSERT_TRUE(left.Next(&sample, nullptr));
    EXPECT_EQ(sample, Row({Value(11)}));
    ASSERT_TRUE(right.Next(&sample, nullptr));
    EXPECT_EQ(sample, Row({Value(13)}));
    EXPECT_FALSE(left.Next(&sample, nullptr));
    EXPECT_FALSE(right.Next(&sample, nullptr));
    ASSERT_SUCCESS(left.GetStatus());
    ASSERT_SUCCESS(right.GetStatus());

    PipelineExecutor exec(&ctx, std::move(graph));
    Row row;
    std::vector<int64_t> values;
    while (exec.Next(&row, nullptr)) values.push_back(row[0].AsInt64());
    ASSERT_SUCCESS(exec.GetStatus());
    EXPECT_EQ(values, (std::vector<int64_t>{5, 7, 9}));
    EXPECT_EQ(&body->batches.front(), code_address);
    ASSERT_SUCCESS(body->Verify());
  }
  EXPECT_EQ(binds, 1U);
  ASSERT_SUCCESS(ctx.Abort());
}

TEST(HighProgramTest,
     RecursiveStepReusesCompiledStagesWithIndependentDeltaReaders) {
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create("step_" + RandomString()));
  const ScopeExit cleanup([&] { db->DeleteAll(); });
  auto ctx = db->BeginReadOnlyContext();
  const Schema schema("r", {Column("n", ValueType::kInt64)});
  auto body = std::make_shared<SelectStatement>(
      std::vector<NamedExpression>{
          NamedExpression("n", ConstantValueExp(Value(1)))},
      std::vector<std::string>{}, nullptr);
  body->AddUnionAll(std::make_shared<SelectStatement>(
      std::vector<NamedExpression>{NamedExpression("n", ColumnValueExp("n"))},
      std::vector<std::string>{"r"}, nullptr));
  auto plan = std::make_shared<RecursiveCtePlan>(nullptr, "r", body,
                                                 std::nullopt, schema);
  PipelineContext::SubqueryExecuteFn scope;
  size_t binds = 0;
  scope.bind = [&](TransactionContext&, const SelectStatement&,
                   HighRegion& call, const Schema&,
                   HighRegionScope&) -> StatusOr<std::shared_ptr<HighProgram>> {
    ++binds;
    HighProgram::Node input;
    input.schema = schema;
    if (call.kind == HighRegion::Kind::kAnchor) {
      input.op = HighOp::kValues;
      input.rows = std::make_shared<const std::vector<Row>>(
          std::vector<Row>{Row({Value(1)})});
      return std::make_shared<HighProgram>(HighProgram::Tail{input});
    }
    input.op = HighOp::kDelta;
    input.label = call.work_table;
    HighProgram::Node sort;
    sort.op = HighOp::kOrder;
    sort.schema = schema;
    sort.order.push_back({ColumnValueExp("r.n"), true, true, Collation::kNone});
    sort.inputs = {{0, {}, {}}};
    return std::make_shared<HighProgram>(HighProgram::Tail{input, sort});
  };
  PipelineGraph graph;
  {
    auto high = PipelineLowering::Bind(plan, ctx, {}, {}, scope);
    ASSERT_SUCCESS(PipelineLowering::LowerHigh(high, ctx, &graph));
  }
  ASSERT_EQ(graph.loops.size(), 1u);
  ASSERT_EQ(graph.loops.front()->steps.size(), 1u);
  const auto& step = graph.loops.front()->steps.front().call;
  ASSERT_NE(step.target, nullptr);
  ASSERT_EQ(step.target->stages.size(), 2u);
  ASSERT_EQ(step.target->batches.size(), 2u);
  ASSERT_TRUE(step.target->barrier.has_value());
  const auto* barrier = &*step.target->barrier;
  const auto* writer = step.target->stages.front().output_binding.get();
  ASSERT_NE(writer, nullptr);

  EXPECT_FALSE(step.Invoke(ctx, nullptr).HasValue());
  for (int n : {9, 4, 7}) {
    auto delta = std::make_shared<relational_detail::Relation>();
    delta->schema = schema;
    delta->rows = {Row({Value(n)}), Row({Value(n - 1)})};
    ASSIGN_OR_ASSERT_FAIL(relational_detail::Relation, result,
                          step.Invoke(ctx, nullptr, nullptr, delta));
    ASSERT_EQ(result.InMemoryRows().size(), 2u);
    EXPECT_EQ(result.InMemoryRows()[0], Row({Value(n - 1)}));
    EXPECT_EQ(result.InMemoryRows()[1], Row({Value(n)}));
    EXPECT_EQ(step.target->stages.front().output_binding.get(), writer);
    EXPECT_EQ(writer->Bound(), nullptr);
    EXPECT_EQ(&*step.target->barrier, barrier);
    ASSERT_SUCCESS(step.target->Verify());
  }
  EXPECT_EQ(binds, 2u);
  ASSERT_SUCCESS(ctx.Abort());
}

TEST(HighProgramTest, UnionAndMapExecuteAfterReleasingAllPlans) {
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create("high_values_" + RandomString()));
  const ScopeExit cleanup([&] { db->DeleteAll(); });
  auto ctx = db->BeginReadOnlyContext();
  auto high = [] {
    auto input = Input("t");
    auto both = std::make_shared<SetOperationPlan>(
        std::vector<Plan>{input, input}, SetOperationKind::kUnionAll);
    return ImportHigh(std::make_shared<ProjectionPlan>(
        both, std::vector<ColumnName>{ColumnName("t.x")}));
  }();
  PipelineGraph graph;
  LoweredStream stream;

  ASSERT_SUCCESS(PipelineLowering::LowerOutput(ctx, &graph, &stream, high));
  graph.output_schema = stream.schema;
  PipelineStage output;
  output.id = graph.stages.size();
  output.source = std::move(stream.source);
  output.operators = std::move(stream.operators);
  graph.stages.push_back(std::move(output));
  PipelineExecutor exec(&ctx, std::move(graph));
  DataChunk batch;
  std::vector<int64_t> got;
  while (exec.NextBatch(&batch, 2)) {
    for (size_t i = 0; i < batch.Size(); ++i)
      got.push_back(batch.RowAt(i)[0].AsInt64());
    batch.Reset();
  }

  ASSERT_SUCCESS(exec.GetStatus());
  EXPECT_EQ(got, (std::vector<int64_t>{5, 7, 9, 5, 7, 9}));
  ASSERT_SUCCESS(ctx.Abort());
}

TEST(HighProgramTest, PositionalOrderKeysSurvivePhysicalCompaction) {
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create("order_slot_" + RandomString()));
  const ScopeExit cleanup([&] { db->DeleteAll(); });
  auto ctx = db->BeginReadOnlyContext();
  auto input = Input("t");
  HighProgram::Tail tail(2);
  tail[0].op = HighOp::kOrder;
  tail[0].label = "Sort";
  tail[0].schema = input->GetSchema();
  tail[0].order.push_back({{}, false, std::nullopt, Collation::kNone, 2});
  tail[1].op = HighOp::kMap;
  tail[1].schema = Schema("out", {Column("k", ValueType::kInt64)});
  tail[1].columns.emplace_back("k", ColumnValueExp("t.k"));

  auto query = PipelineLowering::Bind(input, ctx, {}, std::move(tail));
  ASSERT_TRUE(query.program.Valid()) << query.program.GetStatus();
  EXPECT_EQ(query.program.Instructions()[0].live, HighProgram::Mask({1, 0, 1}));
  PipelineGraph graph;
  ASSERT_SUCCESS(PipelineLowering::LowerHigh(query, ctx, &graph));
  PipelineExecutor exec(&ctx, std::move(graph));
  DataChunk result;

  ASSERT_EQ(exec.NextBatch(&result), 3U) << exec.GetStatus();
  EXPECT_TRUE(result.RowAt(0)[0].IsNull());
  EXPECT_EQ(result.RowAt(1)[0], Value(1));
  EXPECT_EQ(result.RowAt(2)[0], Value(1));
  EXPECT_EQ(exec.NextBatch(&result), 0U);
  ASSERT_SUCCESS(exec.GetStatus());
  ASSERT_SUCCESS(ctx.Abort());
}

TEST(HighProgramTest, VerifierReportsInstructionAndChecksStateOperands) {
  const auto input = Input("t");
  HighProgram::Node order;
  order.op = HighOp::kTopN;
  order.schema = input->GetSchema();
  order.order.push_back({{}, true, std::nullopt, Collation::kNone, 3});
  HighProgram::Node window;
  window.op = HighOp::kWindow;
  window.schema =
      input->GetSchema() + Schema("out", {Column("r", ValueType::kInt64)});
  auto call = std::make_shared<WindowFunctionCallExpression>();
  call->function = "SUM";
  call->has_frame = true;
  call->frame_start.type = WindowFrameBoundType::kUnboundedFollowing;
  window.columns.emplace_back("r", call);

  auto bad_slot = ImportHigh(input, {order});
  auto bad_frame = ImportHigh(input, {window});

  EXPECT_EQ(bad_slot.GetStatus().GetCode(), StatusCode::kInvalidArgument);
  EXPECT_NE(bad_slot.GetStatus().GetMessage().find("%1 topn"),
            std::string::npos);
  EXPECT_EQ(bad_frame.GetStatus().GetCode(), StatusCode::kInvalidArgument);
  EXPECT_NE(bad_frame.GetStatus().GetMessage().find("UNBOUNDED FOLLOWING"),
            std::string::npos);
}

TEST(HighProgramTest, PublicationSeparatesReaderFromConcurrentWriters) {
  PipelineGraph graph;
  for (size_t i = 0; i < 4; ++i) {
    auto& stage = graph.stages.emplace_back();
    stage.id = i;
    stage.source = std::make_shared<RowVectorSource>(std::vector<Row>{});
    stage.ready_after = 0;
  }
  const auto* reader = graph.stages[2].source.get();

  graph.RequirePublication(1, reader);
  graph.RequirePublication(0, reader);

  ASSERT_SUCCESS(graph.Verify());
  EXPECT_EQ(graph.WaveEnd(0), 2U);
  EXPECT_EQ(graph.WaveEnd(2), 3U);
  graph.RequirePublication(2, reader);
  EXPECT_EQ(graph.Verify().GetCode(), StatusCode::kInvalidArgument);
}

TEST(HighProgramTest, RejectsUnpublishedDeferredInputBeforeOpeningStages) {
  PipelineGraph graph;
  auto input = std::make_shared<DeferredPipelineSource>("missing");
  input->SetUpstreamStageId(0);
  graph.stages.emplace_back().source = input;

  auto status = graph.Verify();

  EXPECT_EQ(status.GetCode(), StatusCode::kInvalidArgument);
}

TEST(HighProgramTest, RejectsCyclicDataFlowBeforeSlotAnalysis) {
  HighProgram::Node node;
  node.op = HighOp::kMap;
  node.inputs.push_back({0, {}, {}});

  HighProgram program({node});

  EXPECT_FALSE(program.Valid());
}

TEST(HighProgramTest, CompiledStageExecutesAnArbitraryLengthChain) {
  PipelineGraph graph;
  graph.output_schema = Schema("v", {Column("x", ValueType::kInt64)});
  PipelineStage stage;
  stage.source = std::make_shared<RowVectorSource>(
      std::vector<Row>{Row({Value(1)}), Row({Value(2)}), Row({Value(3)})});
  for (int i = 0; i < 5; ++i) {
    auto x = ColumnValueExp("x");
    stage.operators.push_back(std::make_shared<ProjectOp>(
        std::vector<NamedExpression>{
            {"x", BinaryExpressionExp(x, BinaryOperation::kAdd,
                                      ConstantValueExp(Value(1)))}},
        graph.output_schema));
    stage.operators.push_back(std::make_shared<FilterOp>(
        BinaryExpressionExp(x, BinaryOperation::kGreaterThan,
                            ConstantValueExp(Value(i + 2))),
        graph.output_schema));
  }
  graph.stages.push_back(std::move(stage));
  PipelineExecutor exec(nullptr, std::move(graph));
  DataChunk result;

  ASSERT_EQ(exec.NextBatch(&result), 2U);
  EXPECT_EQ(result.RowAt(0)[0], Value(7));
  EXPECT_EQ(result.RowAt(1)[0], Value(8));
  EXPECT_EQ(exec.NextBatch(&result), 0U);
  ASSERT_SUCCESS(exec.GetStatus());
  EXPECT_EQ(exec.Metrics().native_stages,
            JitInt64Kernels::Available() ? 1U : 0U);
  EXPECT_EQ(exec.Metrics().native_stages + exec.Metrics().interpreted_stages,
            1U);
}

TEST(HighProgramTest, InvalidCommandNeverReachesTheRuntime) {
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create("invalid_effect_" + RandomString()));
  auto ctx = db->BeginContext();
  size_t calls = 0;
  const HighCommand replay{StatementType::kCreateTable,
                           HighCommand::Mode::kReplay};
  HighProgram::Node effect;
  effect.op = HighOp::kCommand;
  effect.command = HighCommand{StatementType::kDelete};
  HighProgram::Node rows;
  rows.op = HighOp::kDummyScan;

  auto result = PipelineGraph::ExecuteCommand(
      replay, ctx, [&](StatementType) -> StatusOr<Executor> {
        ++calls;
        return Executor{};
      });
  const HighProgram mixed({rows, effect});

  EXPECT_EQ(result.GetStatus(), Status::kInvalidArgument);
  EXPECT_EQ(calls, 0U);
  EXPECT_FALSE(mixed.Valid());
  EXPECT_EQ(mixed.GetStatus(), Status::kInvalidArgument);
  ASSERT_SUCCESS(ctx.Abort());
}

TEST(HighProgramTest, BuiltInFactoryImportsTheWholeTree) {
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create("emit_high_" + RandomString()));
  auto ctx = db->BeginReadOnlyContext();
  const auto map = std::make_shared<ProjectionPlan>(
      Input("t"), std::vector<ColumnName>{ColumnName("t.x")});

  auto cursor = map->EmitExecutor(ctx);
  std::ostringstream dump;
  cursor->Dump(dump, 0);

  ASSERT_NE(dynamic_cast<PipelineExecutor*>(cursor.get()), nullptr);
  EXPECT_NE(dump.str().find("op=values"), std::string::npos) << dump.str();
  EXPECT_NE(dump.str().find("op=map"), std::string::npos) << dump.str();
  EXPECT_EQ(dump.str().find("op=external"), std::string::npos);
  DataChunk batch;
  ASSERT_EQ(cursor->NextBatch(&batch), 3U);
  EXPECT_EQ(batch.RowAt(1), Row({Value(7)}));
  ASSERT_SUCCESS(cursor->GetStatus());
}

TEST(HighProgramTest, CachedWriteCursorIsLazyAndNeverReopened) {
  struct Write final : ExecutorBase {
    size_t calls{};
    size_t NextBatch(DataChunk*, size_t) override {
      ++calls;
      FailWith(Status::kNoSpace);
      return 0;
    }
    void Dump(std::ostream& out, int) const override { out << "write"; }
  };
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create("write_cursor_" + RandomString()));
  const ScopeExit cleanup([&] { db->DeleteAll(); });
  auto ctx = db->BeginContext();
  auto effect = std::make_shared<Write>();
  const HighCommand cmd{StatementType::kDelete, HighCommand::Mode::kReplay};
  DataChunk batch;

  ASSIGN_OR_ASSERT_FAIL(Executor, cursor,
                        PipelineGraph::ExecuteCommand(
                            cmd, ctx, [&](StatementType) -> StatusOr<Executor> {
                              return Executor(effect);
                            }));
  auto* pipeline = dynamic_cast<PipelineExecutor*>(cursor.get());
  ASSERT_NE(pipeline, nullptr);
  std::ostringstream dump;
  pipeline->Dump(dump, 0);
  EXPECT_NE(dump.str().find("op=command Delete replay"), std::string::npos)
      << dump.str();
  EXPECT_EQ(cursor->NextBatch(&batch, 0), 0U);
  EXPECT_EQ(effect->calls, 0U);
  EXPECT_EQ(cursor->NextBatch(&batch), 0U);
  EXPECT_EQ(cursor->NextBatch(&batch), 0U);

  EXPECT_EQ(effect->calls, 1U);
  EXPECT_EQ(cursor->GetStatus(), Status::kNoSpace);
  EXPECT_EQ(pipeline->Metrics().native_stages +
                pipeline->Metrics().interpreted_stages,
            1U);
  ASSERT_SUCCESS(ctx.Abort());
}

TEST(HighProgramTest, CommandFailureCannotReplayEffects) {
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create("high_command_" + RandomString()));
  auto ctx = db->BeginContext();
  size_t effects = 0;
  const HighCommand cmd{StatementType::kInsert};

  auto res = PipelineGraph::ExecuteCommand(
      cmd, ctx, [&](StatementType op) -> StatusOr<Executor> {
        EXPECT_EQ(op, StatementType::kInsert);
        ++effects;
        return Status::kNoSpace;
      });

  EXPECT_EQ(res.GetStatus(), Status::kNoSpace);
  EXPECT_EQ(effects, 1U);
  ASSERT_SUCCESS(ctx.txn_.Abort());
}

TEST(HighProgramTest, SelectedBytecodeReadsOnlyLiveRowsAndKeepsCodes) {
  if (!BytecodeEnabled()) GTEST_SKIP();
  Schema schema(
      "t", {Column("k", ValueType::kInt64), Column("s", ValueType::kVarChar)});
  auto dict = std::make_shared<const std::vector<std::string>>(
      std::vector<std::string>{"no", "a long blue string"});
  const uint8_t codes[] = {0, 0, 1}, nulls[] = {0, 1, 0};
  std::vector<ColumnVector> cols(2);
  cols[0].Append(Value(std::numeric_limits<int64_t>::max()));
  cols[0].Append(Value(6));
  cols[0].Append(Value(9));
  cols[1].AppendDictCodeBatch(dict, codes, nulls, 3);
  DataChunk src, out;
  src.AdoptColumns(std::move(cols), 3);
  src.SetSelection(std::array<uint32_t, 4>{2, 1, 2, 2});
  auto inc = BinaryExpressionExp(ColumnValueExp("t.k"), BinaryOperation::kAdd,
                                 ConstantValueExp(Value(1)));
  auto equal =
      BinaryExpressionExp(ColumnValueExp("t.s"), BinaryOperation::kEquals,
                          ConstantValueExp(Value("a long blue string")));
  ProjectOp op({{"inc", inc}, {"same", equal}, {"s", ColumnName("t.s")}},
               schema);
  bool exhausted = false;

  ASSERT_SUCCESS(op.Process(nullptr, src, &out, &exhausted));

  EXPECT_TRUE(src.ColumnAt(1).HasDictCodes());
  EXPECT_TRUE(out.ColumnAt(2).HasDictCodes());
  ASSERT_EQ(out.Size(), 4U);
  EXPECT_EQ(out.RowAt(0)[0], Value(10));
  EXPECT_EQ(out.RowAt(0)[1], Value(1));
  EXPECT_EQ(out.RowAt(1)[0], Value(7));
  EXPECT_TRUE(out.RowAt(1)[1].IsNull());
  EXPECT_EQ(out.RowAt(2), out.RowAt(3));
  src.SetSelection(std::array<uint32_t, 1>{0});
  EXPECT_FALSE(op.Process(nullptr, src, &out, &exhausted).ok());
  EXPECT_TRUE(src.ColumnAt(1).HasDictCodes());
}

TEST(HighProgramTest, ParallelOutputDrainsPartialSelectedBatchesAcrossWaves) {
  struct Source final : PipelineSource {
    std::array<int, 2> next{};
    bool SupportsParallelPull() const noexcept override { return true; }
    bool SupportsParallelRoot() const noexcept override { return true; }
    std::string Describe() const override { return "SelectedSource"; }
    StatusOr<bool> NextBatch(PipelineContext*, DataChunk*, size_t) override {
      return StatusError(StatusCode::kRuntimeError, "unexpected serial pull");
    }
    StatusOr<bool> NextBatchParallel(PipelineContext*, size_t id,
                                     DataChunk* out, size_t) override {
      if (next[id] == 5) return false;
      const int base = 100 * static_cast<int>(id) + 10 * next[id]++;
      for (int i = 0; i < 3; ++i) out->Append(Row({Value(base + i)}));
      out->SetSelection(std::array<uint32_t, 3>{2, 0, 2});
      return true;
    }
  };
  ScopeExit restore(
      [] { ProcessMemoryBudget::Global().SetTestAlwaysSpill(false); });
  for (bool disk : {false, true}) {
    ProcessMemoryBudget::Global().SetTestAlwaysSpill(disk);
    PipelineGraph graph;
    graph.requested_dop = 2;
    graph.output_schema = Schema("t", {Column("k", ValueType::kInt64)});
    graph.stages.emplace_back().source = std::make_shared<Source>();
    PipelineExecutor exec(nullptr, std::move(graph));
    DataChunk dst;
    std::vector<int64_t> values, expected;

    while (exec.NextBatch(&dst, 2)) {
      ASSERT_LE(dst.Size(), 2U);
      EXPECT_FALSE(dst.HasSelection());
      for (size_t i = 0; i < dst.Size(); ++i)
        values.push_back(dst.RowAt(i)[0].AsInt64());
    }

    ASSERT_SUCCESS(exec.GetStatus());
    EXPECT_EQ(exec.Metrics().effective_dop, 2U);
    for (int id = 0; id < 2; ++id)
      for (int i = 0; i < 5; ++i)
        for (int r : {2, 0, 2}) expected.push_back(100 * id + 10 * i + r);
    std::ranges::sort(values);
    std::ranges::sort(expected);
    EXPECT_EQ(values, expected);
  }
  auto& mem = ProcessMemoryBudget::Global();
  ScopeExit clear_failure([&] { mem.SetTestSpillIoFailCountdown(0); });
  mem.SetTestAlwaysSpill(true);
  mem.SetTestSpillIoFailCountdown(1);
  PipelineGraph graph;
  graph.requested_dop = 2;
  graph.output_schema = Schema("t", {Column("k", ValueType::kInt64)});
  graph.stages.emplace_back().source = std::make_shared<Source>();
  std::weak_ptr<PipelineSource> live = graph.stages.back().source;
  PipelineExecutor exec(nullptr, std::move(graph));
  DataChunk dst;

  EXPECT_EQ(exec.NextBatch(&dst, 2), 0U);

  const auto status = exec.GetStatus();
  EXPECT_FALSE(status.ok());
  EXPECT_TRUE(live.expired());
  EXPECT_EQ(exec.NextBatch(&dst, 2), 0U);
  EXPECT_EQ(exec.GetStatus(), status);
}

TEST(HighProgramTest, LastUseDonatesOnlyAfterAllReadersFinish) {
  if (!BytecodeEnabled()) GTEST_SKIP();
  auto source = Input("t");
  auto add = BinaryExpressionExp(ColumnValueExp("t.x"), BinaryOperation::kAdd,
                                 ColumnValueExp("t.k"));
  std::vector<NamedExpression> outputs{{"x", ColumnName("t.x")},
                                       {"k", ColumnName("t.k")},
                                       {"x2", ColumnName("t.x")},
                                       {"sum", add}};
  Plan root = std::make_shared<ProjectionPlan>(source, outputs);
  auto high = ImportHigh(root);
  auto last = FindInstruction(high, root.get())->inputs.front().last_use;
  last[0] = 0;
  auto op = std::make_shared<ProjectOp>(outputs, source->GetSchema(), last);
  std::vector<std::shared_ptr<PipelineOperator>> ops{op};
  DataChunk batch, scratch;
  batch.Reset(source->GetSchema());
  batch.Append(Row({Value(3), Value(4), Value(7)}));
  const auto* x = batch.ColumnAt(2).IntegerData().data();
  const auto* k = batch.ColumnAt(0).IntegerData().data();
  bool exhausted = false;

  ASSERT_SUCCESS(
      ApplyOperatorChain(nullptr, ops, &batch, &scratch, &exhausted));

  EXPECT_EQ(batch.ColumnAt(2).IntegerData().data(), x);
  EXPECT_NE(batch.ColumnAt(0).IntegerData().data(), x);
  EXPECT_NE(batch.ColumnAt(1).IntegerData().data(), k);
  EXPECT_EQ(batch.ColumnAt(0).ValueAt(0), Value(7));
  EXPECT_EQ(batch.ColumnAt(3).ValueAt(0), Value(10));
}

TEST(HighProgramTest, ProjectionKeepsRowsAndDictionaryUntilDenseConsumer) {
  Schema schema(
      "t", {Column("k", ValueType::kInt64), Column("v", ValueType::kVarChar)});
  Schema out("t", {Column("v", ValueType::kVarChar)});
  auto pred =
      BinaryExpressionExp(ColumnValueExp("t.k"), BinaryOperation::kGreaterThan,
                          ConstantValueExp(Value(0)));
  std::vector<std::shared_ptr<PipelineOperator>> ops{
      std::make_shared<FilterOp>(pred, schema),
      std::make_shared<ProjectOp>(
          std::vector<NamedExpression>{{"v", ColumnName("t.v")}}, schema)};
  DataChunk batch, scratch;
  batch.Reset(schema, 4);
  const std::array<int64_t, 4> ints{0, 1, 0, 2};
  auto dict = std::make_shared<const std::vector<std::string>>(
      std::vector<std::string>{"left", "right"});
  const std::array<uint8_t, 4> codes{0, 1, 1, 0};
  batch.ColumnAt(0).AppendIntBatch(ValueType::kInt64, false, ints.data(),
                                   nullptr, 4);
  batch.ColumnAt(1).AppendDictCodeBatch(dict, codes.data(), nullptr, 4);
  batch.CommitBatchAppend(4);
  bool exhausted = false;

  ASSERT_SUCCESS(
      ApplyOperatorChain(nullptr, ops, &batch, &scratch, &exhausted, false));

  ASSERT_TRUE(batch.HasSelection());
  EXPECT_EQ(batch.PhysicalSize(), 4U);
  EXPECT_EQ(batch.Size(), 2U);
  ASSERT_TRUE(batch.ColumnAt(0).HasDictCodes());
  batch.MaterializeSelection(&scratch);
  ASSERT_TRUE(batch.ColumnAt(0).HasDictCodes());
  EXPECT_EQ(&batch.ColumnAt(0).DictEntries(), dict.get());
  EXPECT_EQ(batch.ColumnAt(0).StringViewAt(0), "right");
  EXPECT_EQ(batch.ColumnAt(0).StringViewAt(1), "left");
}

TEST(HighProgramTest, WaveBudgetsAccountForResidentStateBeforeWorkersStart) {
  if (ProcessMemoryBudget::Global().OpMemoryOverrideBytes()) GTEST_SKIP();
  ASSIGN_OR_ASSERT_FAIL(
      QueryMemoryGrant, grant,
      QueryMemoryCoordinator::Global().AcquireGrant(4U << 20, 1U << 20));
  PipelineContext ctx(nullptr, std::move(grant));
  std::array<PipelineStageState, 2> wave;
  auto full = ctx.OperatorBudgetBytes();
  ASSERT_GT(full, 0U);

  ctx.BeginWave(wave);

  EXPECT_LE(ctx.OperatorBudgetBytes(), full / 2);
  ctx.BeginWave({});
  EXPECT_EQ(ctx.OperatorBudgetBytes(), full);
  if (!ctx.grant.Unlimited()) {
    ASSERT_TRUE(ctx.grant.TryConsume(full / 4));
    ctx.BeginWave(wave);
    EXPECT_LE(ctx.OperatorBudgetBytes(), (full - full / 4) / 2);
    ctx.grant.ReleaseConsumed(full / 4);
  }
}

TEST(HighProgramTest, RootStateExpiresAtEndOfStreamAndExplainSurvives) {
  struct Source final : PipelineSource {
    StatusOr<bool> NextBatch(PipelineContext*, DataChunk*, size_t) override {
      return false;
    }
    std::string Describe() const override { return "LifetimeSource"; }
  };
  PipelineGraph graph;
  graph.stages.emplace_back().source = std::make_shared<Source>();
  std::weak_ptr<PipelineSource> live = graph.stages.back().source;
  PipelineExecutor exec(nullptr, std::move(graph));
  DataChunk out;

  EXPECT_EQ(exec.NextBatch(&out), 0U);

  EXPECT_EQ(exec.GetStatus(), Status::kSuccess);
  EXPECT_TRUE(live.expired());
  std::ostringstream dump;
  exec.Dump(dump, 0);
  EXPECT_NE(dump.str().find("LifetimeSource"), std::string::npos);
  EXPECT_EQ(exec.NextBatch(&out), 0U);
}

TEST(HighProgramTest, SharedSlotExpiresAtLastConsumer) {
  auto input = Input("t");
  auto root = std::make_shared<SetOperationPlan>(
      std::vector<Plan>{input, input}, SetOperationKind::kUnionAll);
  auto projection = std::make_shared<ProjectionPlan>(
      root, std::vector<ColumnName>{ColumnName("t.s")});

  auto high = ImportHigh(projection);

  const auto* node = FindInstruction(high, root.get());
  ASSERT_NE(node, nullptr);
  ASSERT_EQ(node->inputs.size(), 2U);
  EXPECT_EQ(node->inputs[0].required, HighProgram::Mask({0, 1, 0}));
  EXPECT_EQ(node->inputs[1].required, node->inputs[0].required);
  EXPECT_EQ(node->inputs[0].last_use[1] + node->inputs[1].last_use[1], 1);
}

TEST(HighProgramTest, SharedProducerUnionsDemandsWithoutWideningEitherEdge) {
  auto input = Input("t");
  auto a = std::make_shared<ProjectionPlan>(
      input, std::vector<ColumnName>{ColumnName("t.k")});
  auto b = std::make_shared<ProjectionPlan>(
      input, std::vector<ColumnName>{ColumnName("t.x")});
  auto root = std::make_shared<SetOperationPlan>(std::vector<Plan>{a, b},
                                                 SetOperationKind::kUnionAll);

  auto high = ImportHigh(root);

  ASSERT_NE(FindInstruction(high, input.get()), nullptr);
  EXPECT_EQ(FindInstruction(high, input.get())->live,
            HighProgram::Mask({1, 0, 1}));
  EXPECT_EQ(FindInstruction(high, a.get())->inputs[0].required,
            HighProgram::Mask({1, 0, 0}));
  EXPECT_EQ(FindInstruction(high, b.get())->inputs[0].required,
            HighProgram::Mask({0, 0, 1}));
}

TEST(HighProgramTest,
     JoinKeysExpireAfterProbeAndRepeatedPayloadKeepsMultiplicity) {
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create("high_join_" + RandomString()));
  auto ctx = db->BeginReadOnlyContext();
  const ScopeExit restore(
      [] { ProcessMemoryBudget::Global().SetTestAlwaysSpill(false); });
  for (bool force_spill : {false, true}) {
    ProcessMemoryBudget::Global().SetTestAlwaysSpill(force_spill);
    for (bool composite : {false, true}) {
      auto a = Input("a");
      auto b = Input("b");
      std::vector<ColumnName> left{ColumnName("a.k")}, right{ColumnName("b.k")};
      if (composite) {
        left.emplace_back("a.s");
        right.emplace_back("b.s");
      }
      auto join = std::make_shared<ProductPlan>(a, left, b, right);
      auto root = std::make_shared<ProjectionPlan>(
          join, std::vector<NamedExpression>{{"r", ColumnName("b.x")},
                                             {"l", ColumnName("a.x")},
                                             {"r2", ColumnName("b.x")}});
      auto high = ImportHigh(root);
      const auto* bound = FindInstruction(high, join.get());
      ASSERT_NE(bound, nullptr);
      for (const auto& edge : bound->inputs)
        EXPECT_EQ(edge.keys, composite ? std::vector<slot_t>({0, 1})
                                       : std::vector<slot_t>({0}));
      PipelineLoweringOptions options;
      options.capture_explain = true;

      ASSIGN_OR_ASSERT_FAIL(
          Executor, exec,
          PipelineLowering::LowerToExecutor(root, ctx, options));
      DataChunk batch;
      std::vector<int64_t> pairs;
      while (exec->NextBatch(&batch, 1) > 0) {
        ASSERT_EQ(batch.ColumnCount(), 3U);
        EXPECT_EQ(batch.ColumnAt(0).ValueAt(0), batch.ColumnAt(2).ValueAt(0));
        pairs.push_back(batch.ColumnAt(0).IntegerData()[0] * 10 +
                        batch.ColumnAt(1).IntegerData()[0]);
      }
      std::ranges::sort(pairs);
      std::ostringstream dump;
      exec->Dump(dump, 0);

      EXPECT_EQ(exec->GetStatus(), Status::kSuccess);
      EXPECT_EQ(FindInstruction(high, join.get())->live,
                HighProgram::Mask({0, 0, 1, 0, 0, 1}));
      EXPECT_EQ(FindInstruction(high, a.get())->live,
                HighProgram::Mask({1, static_cast<uint8_t>(composite), 1}));
      EXPECT_EQ(pairs, std::vector<int64_t>({55, 57, 75, 77}));
      EXPECT_NE(dump.str().find("HighIR"), std::string::npos);
    }
  }
}

TEST(HighProgramTest, ComputedProjectionUsesNarrowJoinAcrossNullExtension) {
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create("high_outer_" + RandomString()));
  auto ctx = db->BeginReadOnlyContext();
  const ScopeExit restore(
      [] { ProcessMemoryBudget::Global().SetTestAlwaysSpill(false); });
  for (bool spill : {false, true}) {
    ProcessMemoryBudget::Global().SetTestAlwaysSpill(spill);
    for (auto kind : {JoinKind::kInner, JoinKind::kLeftOuter,
                      JoinKind::kRightOuter, JoinKind::kFullOuter}) {
      SCOPED_TRACE(::testing::Message()
                   << spill << "/" << static_cast<int>(kind));
      Plan join = std::make_shared<ProductPlan>(
          Input("a"), std::vector<ColumnName>{ColumnName("a.k")}, Input("b"),
          std::vector<ColumnName>{ColumnName("b.k")}, kind);
      auto product =
          BinaryExpressionExp(ColumnValueExp("a.x"), BinaryOperation::kMultiply,
                              ColumnValueExp("b.x"));
      Plan root = std::make_shared<ProjectionPlan>(
          join, std::vector<NamedExpression>{{"p", product}});
      PipelineLoweringOptions options;
      options.capture_explain = true;
      options.requested_dop = 4;

      ASSIGN_OR_ASSERT_FAIL(
          Executor, exec,
          PipelineLowering::LowerToExecutor(root, ctx, options));
      std::vector<int64_t> values;
      size_t nulls = 0;
      DataChunk batch;
      while (exec->NextBatch(&batch, 1)) {
        ASSERT_EQ(batch.ColumnCount(), 1U);
        auto value = batch.ColumnAt(0).ValueAt(0);
        if (value.IsNull())
          ++nulls;
        else
          values.push_back(value.value.int_value);
      }
      std::ranges::sort(values);
      std::ostringstream dump;
      exec->Dump(dump, 0);

      EXPECT_EQ(exec->GetStatus(), Status::kSuccess);
      EXPECT_EQ(values, std::vector<int64_t>({25, 35, 35, 49}));
      EXPECT_EQ(nulls, kind == JoinKind::kInner       ? 0U
                       : kind == JoinKind::kFullOuter ? 2U
                                                      : 1U);
      EXPECT_NE(dump.str().find("JoinOutput columns=2/4"), std::string::npos)
          << dump.str();
    }
  }
}

TEST(HighProgramTest, NestedJoinsRebindKeysAndPreserveHiddenOrdering) {
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create("high_chain_" + RandomString()));
  auto ctx = db->BeginReadOnlyContext();
  auto keys = [](const char* key) {
    return std::vector<ColumnName>{ColumnName(key)};
  };
  Plan ab = std::make_shared<ProductPlan>(Input("a"), keys("a.k"), Input("b"),
                                          keys("b.k"));
  Plan abc =
      std::make_shared<ProductPlan>(ab, keys("b.x"), Input("c"), keys("c.x"));
  Plan sorted = std::make_shared<SortPlan>(
      abc, std::vector<SortKey>{{.expression = ColumnValueExp("c.x"),
                                 .ascending = false,
                                 .nulls_first = false}});
  Plan root = std::make_shared<ProjectionPlan>(
      sorted, std::vector<NamedExpression>{{"x", ColumnName("a.x")}});
  PipelineLoweringOptions options;
  options.capture_explain = true;

  ASSIGN_OR_ASSERT_FAIL(Executor, exec,
                        PipelineLowering::LowerToExecutor(root, ctx, options));
  DataChunk batch;
  std::vector<int64_t> rows;
  while (exec->NextBatch(&batch, 2)) {
    ASSERT_EQ(batch.ColumnCount(), 1U);
    for (size_t i = 0; i < batch.Size(); ++i)
      rows.push_back(batch.ColumnAt(0).IntegerData()[i]);
  }
  std::ostringstream dump;
  exec->Dump(dump, 0);

  ASSERT_EQ(exec->GetStatus(), Status::kSuccess);
  ASSERT_EQ(rows.size(), 4U);
  EXPECT_EQ(rows[0] + rows[1], 12);
  EXPECT_EQ(rows[2] + rows[3], 12);
  EXPECT_NE(dump.str().find("JoinOutput columns=2/3"), std::string::npos)
      << dump.str();
}

TEST(HighProgramTest,
     SharedUnionProjectsInLogicalOrderWithoutLosingDuplicates) {
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create("high_union_" + RandomString()));
  auto ctx = db->BeginReadOnlyContext();
  auto input = Input("t");
  Plan reversed = std::make_shared<ProjectionPlan>(
      input, std::vector<ColumnName>{ColumnName("t.x"), ColumnName("t.s"),
                                     ColumnName("t.k")});
  Plan both = std::make_shared<SetOperationPlan>(
      std::vector<Plan>{reversed, reversed}, SetOperationKind::kUnionAll);
  Plan root = std::make_shared<ProjectionPlan>(
      both, std::vector<ColumnName>{ColumnName("t.x"), ColumnName("t.x")});
  auto high = ImportHigh(root);
  PipelineLoweringOptions options;
  options.capture_explain = true;

  ASSIGN_OR_ASSERT_FAIL(Executor, exec,
                        PipelineLowering::LowerToExecutor(root, ctx, options));
  DataChunk batch;
  std::vector<int64_t> rows;
  while (exec->NextBatch(&batch, 2)) {
    ASSERT_EQ(batch.ColumnCount(), 2U);
    for (size_t i = 0; i < batch.Size(); ++i) {
      EXPECT_EQ(batch.ColumnAt(0).ValueAt(i), batch.ColumnAt(1).ValueAt(i));
      rows.push_back(batch.ColumnAt(0).IntegerData()[i]);
    }
  }

  EXPECT_EQ(exec->GetStatus(), Status::kSuccess);
  EXPECT_EQ(FindInstruction(high, input.get())->live,
            HighProgram::Mask({0, 0, 1}));
  EXPECT_EQ(rows, std::vector<int64_t>({5, 7, 9, 5, 7, 9}));
}

TEST(HighProgramTest, UnusedCheckedExpressionStillRaisesError) {
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create("high_checked_" + RandomString()));
  auto ctx = db->BeginReadOnlyContext();
  auto input = Input("t");
  auto overflow = BinaryExpressionExp(
      ColumnValueExp("t.x"), BinaryOperation::kAdd,
      ConstantValueExp(Value(std::numeric_limits<int64_t>::max())));
  Plan project = std::make_shared<ProjectionPlan>(
      input, std::vector<NamedExpression>{{"keep", ColumnName("t.s")},
                                          {"bad", overflow}});
  Plan root = std::make_shared<ProjectionPlan>(
      project, std::vector<ColumnName>{ColumnName("keep")});

  ASSIGN_OR_ASSERT_FAIL(Executor, exec,
                        PipelineLowering::LowerToExecutor(root, ctx));
  DataChunk batch;
  auto n = exec->NextBatch(&batch);

  EXPECT_EQ(n, 0U);
  EXPECT_FALSE(exec->GetStatus().ok());
}

TEST(HighProgramTest, RejectsUnboundScan) {
  HighProgram::Node scan;
  scan.op = HighOp::kScan;

  HighProgram program({scan});

  EXPECT_FALSE(program.Valid());
}

TEST(HighProgramTest, RunsAfterOptimizerTreeIsDestroyed) {
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create("independent_" + RandomString()));
  const Schema schema("t", {Column("k", ValueType::kInt64)});
  {
    auto w = db->BeginContext();
    ASSERT_TRUE(db->CreateTable(w, schema).HasValue());
    ASSIGN_OR_ASSERT_FAIL(Table, t, db->GetTable(w, "t"));
    ASSERT_TRUE(t.Insert(w.txn_, Row({Value(1)})).HasValue());
    ASSERT_EQ(w.txn_.PreCommit(), Status::kSuccess);
  }
  auto ctx = db->BeginReadOnlyContext();
  ASSIGN_OR_ASSERT_FAIL(Table, t, db->GetTable(ctx, "t"));
  Plan scan =
      std::make_shared<FullScanPlan>(t, TableStatistics(schema).ScaleToRows(1));
  Plan join = std::make_shared<ProductPlan>(
      scan, std::vector<ColumnName>{ColumnName("t.k")}, Input("b"),
      std::vector<ColumnName>{ColumnName("b.k")}, JoinKind::kInner);
  Plan root = std::make_shared<HashAggregatePlan>(
      join, AggregatePayload{
                .group_keys = {},
                .aggregates = {NamedExpression(
                    "total", AggregateExpressionExp(AggregationType::kSum,
                                                    ColumnValueExp("b.x")))}});
  std::weak_ptr<const PlanBase> leaf = scan, middle = join, output = root;

  auto query = PipelineLowering::Bind(root, ctx);
  root.reset();
  join.reset();
  scan.reset();

  ASSERT_TRUE(leaf.expired() && middle.expired() && output.expired());
  ASSERT_TRUE(query.program.Valid());
  const ScopeExit restore(
      [] { ProcessMemoryBudget::Global().SetTestAlwaysSpill(false); });
  for (bool spill : {false, true}) {
    ProcessMemoryBudget::Global().SetTestAlwaysSpill(spill);
    PipelineGraph graph;
    graph.requested_dop = 2;
    ASSERT_EQ(PipelineLowering::LowerHigh(query, ctx, &graph),
              Status::kSuccess);
    PipelineExecutor exec(&ctx, std::move(graph));
    DataChunk batch;
    ASSERT_EQ(exec.NextBatch(&batch), 1U);
    EXPECT_EQ(batch.ColumnAt(0).ValueAt(0), Value(12));
    EXPECT_EQ(exec.NextBatch(&batch), 0U);
    EXPECT_EQ(exec.GetStatus(), Status::kSuccess);
  }
}

TEST(HighProgramTest, AggregateUsesPayloadOrdinalAfterKeyExpires) {
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create("high_fused_" + RandomString()));
  auto ctx = db->BeginReadOnlyContext();
  const ScopeExit restore(
      [] { ProcessMemoryBudget::Global().SetTestAlwaysSpill(false); });
  Plan join = std::make_shared<ProductPlan>(
      Input("a"), std::vector<ColumnName>{ColumnName("a.k")}, Input("b"),
      std::vector<ColumnName>{ColumnName("b.k")}, JoinKind::kLeftOuter);
  Plan root = std::make_shared<HashAggregatePlan>(
      join, AggregatePayload{
                .group_keys = {},
                .aggregates = {NamedExpression(
                    "total", AggregateExpressionExp(AggregationType::kSum,
                                                    ColumnValueExp("a.x")))}});
  PipelineLoweringOptions options;
  options.capture_explain = true;
  options.requested_dop = 4;

  for (bool spill : {false, true}) {
    ProcessMemoryBudget::Global().SetTestAlwaysSpill(spill);
    ASSIGN_OR_ASSERT_FAIL(
        Executor, exec, PipelineLowering::LowerToExecutor(root, ctx, options));
    DataChunk batch;
    ASSERT_EQ(exec->NextBatch(&batch), 1U);
    const auto total = batch.ColumnAt(0).ValueAt(0);
    EXPECT_EQ(exec->NextBatch(&batch), 0U);
    std::ostringstream dump;
    exec->Dump(dump, 0);

    EXPECT_EQ(exec->GetStatus(), Status::kSuccess);
    EXPECT_EQ(total, Value(33));
    EXPECT_EQ(dump.str().find("FusedHashProbeAgg"), std::string::npos);
    EXPECT_NE(dump.str().find("Aggregate strategy="), std::string::npos)
        << dump.str();
    EXPECT_NE(dump.str().find("width=1/3 producer"), std::string::npos)
        << dump.str();
  }
}
}  // namespace
}  // namespace tinylamb
