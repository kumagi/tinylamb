/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "executor/detail/pipeline/pipeline_p3a_test.hpp"

#include <gtest/gtest.h>

#include <algorithm>
#include <array>
#include <atomic>
#include <bit>
#include <cmath>
#include <cstdint>
#include <cstdlib>
#include <filesystem>
#include <future>
#include <limits>
#include <map>
#include <memory>
#include <random>
#include <set>
#include <sstream>
#include <string>
#include <unordered_map>
#include <utility>
#include <vector>

#include "common/memory_budget.hpp"
#include "common/parallel_work.hpp"
#include "common/platform/process.hpp"
#include "common/query_grant.hpp"
#include "common/random_string.hpp"
#include "common/runtime_filter.hpp"
#include "common/scope_exit.hpp"
#include "common/test_util.hpp"
#include "database/database.hpp"
#include "database/transaction_context.hpp"
#include "executor/detail/hash_join_mode.hpp"
#include "executor/detail/high_access.hpp"
#include "executor/detail/high_program.hpp"
#include "executor/detail/pipeline/ooc_sinks.hpp"
#include "executor/detail/pipeline/pipeline_ir.hpp"
#include "executor/detail/pipeline/pipeline_ops.hpp"
#include "executor/pipeline_lowering.hpp"
#include "executor/values.hpp"
#include "expression/aggregate_expression.hpp"
#include "expression/binary_expression.hpp"
#include "expression/cast_expression.hpp"
#include "expression/collation.hpp"
#include "expression/column_value.hpp"
#include "expression/constant_value.hpp"
#include "expression/exact_sum.hpp"
#include "expression/expression.hpp"
#include "expression/in_expression.hpp"
#include "expression/jit.hpp"
#include "expression/scalar_utils.hpp"
#include "expression/unary_expression.hpp"
#include "plan/aggregation_plan.hpp"
#include "plan/full_scan_plan.hpp"
#include "plan/product_plan.hpp"
#include "plan/projection_plan.hpp"
#include "plan/relation_rename_plan.hpp"
#include "plan/selection_plan.hpp"
#include "plan/topn_plan.hpp"
#include "plan/values_plan.hpp"
#include "query/sql_engine.hpp"
#include "table/fastlanes_bitpack.hpp"
#include "table/pax_chunk/pax_chunk_internal.hpp"
#include "table/tlcs_file.hpp"
#include "transaction/transaction.hpp"
#include "type/row_block_codec.hpp"
#include "type/schema.hpp"

namespace tinylamb {
namespace {
using namespace pipeline_p3a_test;
using namespace pipeline_tile_test;

TEST(PipelineP3aTest, FilterConsumersWaitForAllNamedHashPublications) {
  struct Reader final : PipelineSource {
    std::vector<std::shared_ptr<OocHashJoinContext>> writers;
    Status failure{Status::kSuccess};
    bool opened{}, opaque{};
    bool HasRuntimeFilterDependency() const noexcept override { return opaque; }
    size_t share{};
    Status Open(PipelineContext* ctx) override {
      opened = true;
      share = ctx->OperatorBudgetBytes();
      RETURN_IF_FAIL(failure);
      for (const auto& writer : writers)
        if (writer->published_ready != writer->publication->build.Ready())
          return Status::kInvalidArgument;
      return Status::kSuccess;
    }
    StatusOr<bool> NextTile(PipelineContext*, TileArena&, TileView*,
                            size_t) override {
      return false;
    }
    std::string Describe() const override { return "Reader"; }
  };
  // Either 0 and 1 start together, or 1 waits on 0 while 2 can start.
  struct Case {
    size_t dependent, dop;
    bool fail, blocked{};
  };
  for (auto [dependent, dop, fail, blocked] :
       {Case{2, 4, false}, Case{2, 4, true}, Case{1, 2, false},
        Case{1, 2, true}, Case{1, 1, false}, Case{1, 1, true},
        Case{1, 2, false, true}}) {
    SCOPED_TRACE(testing::Message()
                 << dependent << "/" << dop << "/" << fail << "/" << blocked);
    PipelineGraph graph;
    graph.requested_dop = dop;
    graph.output_schema = Schema("t", {Column("k", ValueType::kInt64)});
    std::vector<std::shared_ptr<OocHashJoinContext>> writers;
    std::vector<std::shared_ptr<Reader>> readers;
    for (size_t i = 0; i < 6; ++i) {
      OocHashJoinSpec spec;
      spec.left_schema = spec.right_schema = graph.output_schema;
      spec.left_cols = spec.right_cols = {0};
      auto state = std::make_shared<OocHashJoinContext>(std::move(spec));
      const LambHashBuild build{10 + i};
      state->publication = OocHashJoinContext::Publication{build, i};
      writers.push_back(state);
      auto& stage = graph.stages.emplace_back();
      // The serial case deliberately leaves diagnostic IDs unassigned.
      if (dop != 1) stage.id = i;
      stage.source = readers.emplace_back(std::make_shared<Reader>());
      stage.sink = std::make_shared<OocHashBuildSink>(state);
      stage.ready_after = 0;
      stage.completion = build.Done();
    }
    auto& root = graph.stages.emplace_back();
    root.id = readers.size();
    // The fifth build can run immediately. The sixth depends on an
    // unnamed prefix, so its memory must stay outside this group.
    graph.stages[5].ready_after = 3;
    root.source = std::make_shared<RowVectorSource>(std::vector<Row>{});
    readers[2]->opaque = blocked;
    if (fail) {
      readers[0]->failure = Status::kNoSpace;
      // An independent failure cannot supersede the earlier writer.
      readers[4]->failure = Status::kInvalidArgument;
    }

    // Preserve a stronger legacy fence even when a later direct edge
    // happens to have a larger ordinal.
    auto opaque = graph;
    opaque.stages[3].ready_after = 1;
    opaque.RequirePublication(2, readers[3].get());
    opaque.RequirePublication(1, readers[3].get());
    ASSERT_SUCCESS(opaque.Verify());
    EXPECT_EQ(opaque.stages[3].ready_after, 3U);
    EXPECT_TRUE(opaque.stages[3].publications.empty());

    readers[dependent]->writers = {writers[0]};
    readers[3]->writers = {writers[1], writers[2]};
    graph.RequirePublication(0, readers[dependent].get());
    EXPECT_EQ(graph.WaveEnd(0), dependent);
    graph.RequirePublication(2, readers[3].get());
    graph.RequirePublication(1, readers[3].get());
    graph.RequirePublication(2, readers[3].get());

    auto& publications = graph.stages[3].publications;
    ASSERT_EQ(publications.size(), 2U);
    ASSERT_SUCCESS(graph.Verify());
    std::swap(publications[0].ready, publications[1].ready);
    EXPECT_FALSE(graph.Verify().ok());
    std::swap(publications[0].ready, publications[1].ready);
    PipelineContext before(nullptr, QueryMemoryGrant(), 1);
    const size_t budget = before.OperatorBudgetBytes();
    PipelineExecutor exec(nullptr, std::move(graph));
    EXPECT_TRUE(DrainExecutor(&exec).empty());
    EXPECT_EQ(exec.GetStatus().GetCode(),
              fail ? StatusCode::kNoSpace : StatusCode::kSuccess);
    EXPECT_EQ(readers[dependent]->opened, !fail);
    EXPECT_EQ(readers[3]->opened, !fail);
    EXPECT_EQ(writers[3]->published_ready.has_value(), !fail);
    if (!fail && budget / 5 >= (size_t{64} << 10) &&
        !ProcessMemoryBudget::Global().OpMemoryOverrideBytes()) {
      // BeginWave divides the budget before dispatch. This observes the
      // admitted set even with one pool worker, without timing assumptions.
      const bool grouped = dop > 1 && !blocked;
      EXPECT_EQ(readers[0]->share, grouped ? budget / 5 : budget);
      if (grouped) EXPECT_EQ(readers[4]->share, budget / 5);
    }
    EXPECT_EQ(readers[5]->opened, !fail);
  }
}

TEST(PipelineP3aTest, LogicalSlotsResumeAcrossStagesBeforeOnePublication) {
  enum class Fault { kNone, kPull, kConsume, kCombine, kFinalize, kCancel };
  struct Recorder final : PipelineSource, PipelineSink {
    struct Slot {
      std::atomic<size_t> pulls{}, consumed{};
    };
    std::array<Slot, 3> slots;
    std::atomic<size_t> opens{}, inits{}, combines{}, finalizes{};
    std::vector<std::shared_ptr<Recorder>> predecessors;
    Fault fault{};
    std::atomic<bool> cancel{};
    std::atomic<size_t> eof{};
    size_t stage{};

    // Distinct retirement points force all slots across a 32-batch yield
    // and the last slot across two. No ordering between slots is assumed.
    static size_t Batches(size_t id) { return 34 + 17 * id; }
    int64_t Token(size_t id, size_t batch) const {
      return static_cast<int64_t>((stage * slots.size() + id) * 100 + batch);
    }
    bool SupportsParallelPull() const noexcept override { return true; }
    bool SupportsParallelConsume() const noexcept override { return true; }
    std::string Describe() const override { return "Recorder"; }
    Status Init(PipelineContext*, size_t workers) override {
      if (++inits != 1 || workers != slots.size())
        return Status::kInvalidArgument;
      return Status::kSuccess;
    }
    Status OpenParallel(PipelineContext*, size_t workers) override {
      if (++opens != 1 || workers != slots.size())
        return Status::kInvalidArgument;
      for (const auto& prior : predecessors)
        if (prior->finalizes != 1) return Status::kInvalidArgument;
      return Status::kSuccess;
    }
    StatusOr<bool> NextTile(PipelineContext*, TileArena&, TileView*,
                            size_t) override {
      return Status::kInvalidArgument;
    }
    StatusOr<bool> NextTileParallel(PipelineContext*, size_t id,
                                    TileArena& arena, TileView* out,
                                    size_t) override {
      if (id >= slots.size()) return Status::kInvalidArgument;
      const auto batch = slots[id].pulls++;
      if (batch >= Batches(id)) {
        if (++eof == slots.size() && fault == Fault::kCancel)
          cancel.store(true);
        return false;
      }
      if (fault == Fault::kPull && id == 1 && batch == 33)
        return Status::kIOError;
      OocQueryScope::RecordDecode(stage + 1);
      ProcessMemoryBudget::Global().RecordSpillRead(2, 3);
      DataChunk tmp;
      tmp.Append(Row({Value(Token(id, batch))}));
      RETURN_IF_FAIL(TileViewFromDataChunk(tmp, arena, out));
      return true;
    }
    Status ConsumeTile(PipelineContext*, size_t id,
                       const TileView& input) override {
      if (id >= slots.size() || input.Size() != 1)
        return Status::kInvalidArgument;
      const auto batch = slots[id].consumed++;
      if (input.RowAt(0)[0] != Value(Token(id, batch)))
        return Status::kInvalidArgument;
      if (fault == Fault::kConsume && id == 1 && batch == 33)
        return Status::kNoSpace;
      return Status::kSuccess;
    }
    Status Combine(PipelineContext*) override {
      if (++combines != 1) return Status::kInvalidArgument;
      for (size_t id = 0; id < slots.size(); ++id)
        if (slots[id].pulls != Batches(id) + 1 ||
            slots[id].consumed != Batches(id))
          return Status::kInvalidArgument;
      return fault == Fault::kCombine ? Status::kTooBigData : Status::kSuccess;
    }
    StatusOr<std::shared_ptr<PipelineSource>> Finalize(
        PipelineContext*) override {
      if (combines != 1 || ++finalizes != 1) return Status::kInvalidArgument;
      if (fault == Fault::kFinalize) return Status::kCorrupt;
      return std::shared_ptr<PipelineSource>(std::make_shared<RowVectorSource>(
          std::vector<Row>{Row({Value(static_cast<int64_t>(stage))})}));
    }
  };

  for (const auto fault : {Fault::kNone, Fault::kPull, Fault::kConsume,
                           Fault::kCombine, Fault::kFinalize, Fault::kCancel}) {
    SCOPED_TRACE(static_cast<int>(fault));
    PipelineGraph graph;
    graph.capture_explain = fault == Fault::kNone;
    graph.requested_dop = 3;
    graph.output_schema = Schema("t", {Column("k", ValueType::kInt64)});
    std::array<std::shared_ptr<Recorder>, 3> stages;
    for (size_t i = 0; i < stages.size(); ++i) {
      auto& recorder = stages[i];
      recorder = std::make_shared<Recorder>();
      recorder->stage = i;
      auto& stage = graph.stages.emplace_back();
      stage.id = i;
      stage.source = recorder;
      stage.sink = recorder;
      stage.ready_after = i == 2 ? 2 : 0;
    }
    stages[2]->predecessors = {stages[0], stages[1]};
    const bool early = fault == Fault::kPull || fault == Fault::kConsume;
    auto& writer = *stages[early ? 0 : 2];
    writer.fault = fault;
    Transaction::ScopedThreadStatementDeadline deadline(0, &writer.cancel);
    auto binding = std::make_shared<DeferredPipelineSource>();
    binding->SetUpstreamStageId(2);
    auto& output = graph.stages[2];
    output.completion = LambValue{2, 1};
    binding->RequireReady(LambValue::ReadyAfter(output.completion));
    output.output_binding = binding;
    auto& root = graph.stages.emplace_back();
    root.id = 3;
    root.source = binding;
    ASSERT_EQ(graph.WaveEnd(0), 2U);
    ASSERT_SUCCESS(graph.Verify());

    PipelineExecutor exec(nullptr, std::move(graph));
    const auto rows = DrainExecutor(&exec);

    if (fault == Fault::kNone) {
      ASSERT_SUCCESS(exec.GetStatus());
      ASSERT_EQ(rows.size(), 1U);
      EXPECT_EQ(rows.front()[0], Value(2));
      ASSERT_TRUE(binding->Bound());
      constexpr size_t batches = 34 + 51 + 68;
      EXPECT_EQ(exec.Metrics().ooc.decoded_bytes, batches * 6);
      const auto report = exec.ExplainPipeline();
      EXPECT_NE(report.find("spill_read_bytes=" + std::to_string(6 * batches) +
                            "B spill_read_ops=" + std::to_string(3 * batches) +
                            " spill_read_ns=" + std::to_string(9 * batches)),
                std::string::npos);
      EXPECT_EQ(report.find("stage_time[3]"), std::string::npos);
      for (const auto& stage : stages) {
        const auto timing = report.find(
            "stage_time[" + std::to_string(stage->stage) + "]{ elapsed_ns=");
        ASSERT_NE(timing, std::string::npos) << report;
        EXPECT_LT(report.find(" finish_ns=", timing),
                  report.find(" }", timing));
        EXPECT_NE(
            report.find("stage_io[" + std::to_string(stage->stage) +
                        "]{ rows=" + std::to_string(batches) + " decoded=" +
                        std::to_string(batches * (stage->stage + 1)) + " "),
            std::string::npos)
            << report;
        EXPECT_NE(report.find(" read=" + std::to_string(2 * batches) +
                                  " reads=" + std::to_string(batches) +
                                  " read_ns=" + std::to_string(3 * batches),
                              timing),
                  std::string::npos);
        EXPECT_EQ(stage->opens.load(), 1U);
        EXPECT_EQ(stage->inits.load(), 1U);
        EXPECT_EQ(stage->combines.load(), 1U);
        EXPECT_EQ(stage->finalizes.load(), 1U);
      }
      continue;
    }
    EXPECT_TRUE(rows.empty());
    if (fault == Fault::kCancel) {
      EXPECT_EQ(exec.GetStatus().GetCode(), StatusCode::kQueryCanceled);
      EXPECT_EQ(writer.combines.load(), 0U);
      EXPECT_EQ(writer.finalizes.load(), 0U);
      EXPECT_FALSE(binding->Bound());
      continue;
    }
    const auto status = fault == Fault::kPull      ? Status::kIOError
                        : fault == Fault::kConsume ? Status::kNoSpace
                        : fault == Fault::kCombine ? Status::kTooBigData
                                                   : Status::kCorrupt;
    EXPECT_EQ(exec.GetStatus(), status);
    EXPECT_TRUE(DrainExecutor(&exec).empty());
    EXPECT_EQ(exec.GetStatus(), status);
    EXPECT_FALSE(binding->Bound());
    EXPECT_EQ(stages[2]->opens.load(), early ? 0U : 1U);
    EXPECT_EQ(writer.inits.load(), 1U);
    EXPECT_EQ(writer.combines.load(), early ? 0U : 1U);
    EXPECT_EQ(writer.finalizes.load(), fault == Fault::kFinalize ? 1U : 0U);
    if (early) {
      EXPECT_EQ(writer.slots[1].pulls.load(), 34U);
      EXPECT_EQ(writer.slots[1].consumed.load(),
                fault == Fault::kPull ? 33U : 34U);
    }
  }
}

// A zero limit also disables mapped scans in subsequent tests.
void RestoreProcessBudget() noexcept {
  ProcessMemoryBudget::Global().ApplyConfigForTest(
      ProcessMemoryBudget::ComputeConfigFromEnv(), true);
}

TEST(PipelineP3aTest, ReclaimReturnsSlackBeforeEvictingWorkerState) {
  struct Sink final : PipelineSink {
    Status Init(PipelineContext*, size_t) override { return Status::kSuccess; }
    Status ConsumeTile(PipelineContext*, size_t, const TileView&) override {
      return Status::kSuccess;
    }
    StatusOr<std::shared_ptr<PipelineSource>> Finalize(
        PipelineContext*) override {
      return Status::kInvalidArgument;
    }
    Status OnSpillRequested(PipelineContext*, size_t id) override {
      spills.push_back(id);
      return Status::kNoSpace;
    }
    std::string Describe() const override { return "PressureSink"; }
    std::vector<size_t> spills;
  } sink;
  auto& budget = ProcessMemoryBudget::Global();
  budget.ResetForTest(4U << 20, 0, 0, false);
  const ScopeExit reset(RestoreProcessBudget);
  QueryMemoryCoordinator coordinator(&budget);
  constexpr size_t amount = 2U << 20;
  ASSIGN_OR_ASSERT_FAIL(QueryMemoryGrant, grant,
                        coordinator.AcquireGrant(amount, amount, 50));
  const size_t rest = budget.SoftLimit() - amount;
  ASSIGN_OR_ASSERT_FAIL(QueryMemoryGrant, peer,
                        coordinator.AcquireGrant(rest, rest, 50));
  ASSERT_TRUE(peer.TryConsume(rest));
  PipelineContext ctx(nullptr, std::move(grant), 2);
  Status failure;
  // MB-1: unused credit on ctx.grant is reclaimed synchronously to satisfy the
  // 512 KiB request without setting SpillRequested() or spilling.
  ASSERT_TRUE(budget.TryReserveWithReclaim(MemoryPoolKind::kQuery, 512U << 10,
                                           &failure));
  EXPECT_EQ(ctx.grant.GrantedBytes(), amount - (512U << 10));
  EXPECT_FALSE(ctx.grant.SpillRequested());

  ASSERT_SUCCESS(ctx.Reclaim(sink, 1));
  ASSERT_SUCCESS(ctx.Reclaim(sink, 0));

  EXPECT_TRUE(sink.spills.empty());
  EXPECT_FALSE(ctx.grant.SpillRequested());
  EXPECT_EQ(ctx.Reclaim(sink, 1, PipelineContext::ReclaimCause::kFailedPull),
            Status::kNoSpace);

  const size_t held = ctx.grant.GrantedBytes();
  ASSERT_TRUE(ctx.grant.TryConsume(held));
  ASSERT_FALSE(budget.TryReserveWithReclaim(
      MemoryPoolKind::kQuery,
      budget.EffectivePoolMaxBytes(MemoryPoolKind::kQuery), &failure));
  ASSERT_TRUE(ctx.grant.SpillRequested());

  EXPECT_EQ(ctx.Reclaim(sink, 0), Status::kNoSpace);
  ctx.grant.ReleaseConsumed(held);
  peer.ReleaseConsumed(rest);
  budget.Release(MemoryPoolKind::kQuery, 512U << 10);
  EXPECT_EQ(sink.spills, (std::vector<size_t>{1, 0}));
}

TEST(PipelineP3aTest, ResumePreservesPendingInputAndCommittedPrefix) {
  class PressureSource final : public PipelineSource {
   public:
    Status Open(PipelineContext*) override {
      ++opens;
      return Status::kSuccess;
    }
    StatusOr<bool> NextTile(PipelineContext*, TileArena& arena, TileView* out,
                            size_t) override {
      if (cursor == 47 && retries++ == 0) {
        return StatusError(StatusCode::kMemoryLimitExceeded, "retry pull");
      }
      if (cursor == 103) return false;
      DataChunk tmp;
      tmp.Append(Row({Value(cursor++)}));
      RETURN_IF_FAIL(TileViewFromDataChunk(tmp, arena, out));
      return true;
    }
    std::string Describe() const override { return "PressureSource"; }
    int opens{}, cursor{}, retries{};
  };
  auto source = std::make_shared<PressureSource>();
  PipelineGraph g;
  g.output_schema = Schema("t", {Column("k", ValueType::kInt64)});
  g.requested_dop = 1;
  std::vector<OocSortSink::KeySpec> keys{
      {.expression = ColumnValueExp("k"), .column_slot = 0}};
  g.stages.push_back(PipelineStage{
      .name = "sort",
      .source = source,
      .operators = {},
      .sink = std::make_shared<OocSortSink>(keys, g.output_schema),
      .output_binding = nullptr});

  PipelineExecutor exec(nullptr, std::move(g));
  const auto out = DrainExecutor(&exec);

  ASSERT_SUCCESS(exec.GetStatus());
  EXPECT_EQ(source->opens, 1);
  EXPECT_EQ(source->retries, 2);
  ASSERT_EQ(out.size(), 103U);
  for (size_t i = 0; i < out.size(); ++i) {
    EXPECT_EQ(out[i][0].AsInt64(), static_cast<int64_t>(i));
  }
}

TEST(PipelineP3aTest, FusedSumLowersAndKeepsNullAndErrorSemantics) {
  const Schema schema(
      "v", {Column("k", ValueType::kInt64), Column("x", ValueType::kInt64)});
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create("fused_sum_" + RandomString()));
  auto ctx = db->BeginReadOnlyContext();
  auto make_plan = [&](std::vector<Row> rows) -> Plan {
    auto values = std::make_shared<ValuesPlan>(schema, std::move(rows));
    const auto predicate =
        BinaryExpressionExp(ColumnValueExp("k"), BinaryOperation::kGreaterThan,
                            ConstantValueExp(Value(int64_t{0})));
    auto selection =
        std::make_shared<SelectionPlan>(values, predicate, values->GetStats());
    const auto multiply =
        BinaryExpressionExp(ColumnValueExp("x"), BinaryOperation::kMultiply,
                            ConstantValueExp(Value(int64_t{3})));
    auto project = std::make_shared<ProjectionPlan>(
        selection, std::vector<NamedExpression>{{"p", multiply}});
    return std::make_shared<AggregationPlan>(
        project, std::vector<NamedExpression>{
                     {"s", AggregateExpressionExp(AggregationType::kSum,
                                                  ColumnValueExp("p"))}});
  };

  std::vector<Row> values(65536, Row({Value(1), Value(2)}));
  values.emplace_back(Row({Value(-1), Value(INT64_MAX)}));
  values.emplace_back(Row({Value(1), Value()}));
  PipelineLoweringOptions explain_opts;
  explain_opts.capture_explain = true;

  ASSIGN_OR_ASSERT_FAIL(Executor, fused,
                        PipelineLowering::LowerToExecutor(
                            make_plan(std::move(values)), ctx, explain_opts));
  const auto result = DrainExecutor(fused.get());
  ASSERT_TRUE(fused->GetStatus().ok()) << fused->GetStatus();
  ASSERT_EQ(result.size(), 1U);
  EXPECT_EQ(result[0][0].AsInt64(), 65536 * 6);
  std::ostringstream explain;
  fused->Dump(explain, 0);
  // C0: JitBatchKernel executes the stage loop in C++ (Native() == false);
  // per-operator scalar and aggregate kernels still use LLVM when available.
  EXPECT_NE(explain.str().find("llvm_stages=0 "), std::string::npos)
      << explain.str();
  EXPECT_NE(explain.str().find("interpreted_stages="), std::string::npos)
      << explain.str();
  EXPECT_EQ(explain.str().find("interpreted_stages=0 "), std::string::npos)
      << explain.str();
  EXPECT_NE(explain.str().find("jit_kernel_stages="), std::string::npos)
      << explain.str();
  if (auto* pipe = dynamic_cast<PipelineExecutor*>(fused.get())) {
    const PipelineExecutionMetrics m = pipe->Metrics();
    const uint64_t jit_batches =
        m.lamb_select_jit_batches + m.lamb_for_jit_batches +
        m.lamb_dict_jit_batches + m.lamb_rle_jit_batches +
        m.lamb_encoded_jit_batches + m.lamb_project_jit_batches +
        m.lamb_fused_jit_batches + m.lamb_agg_fused_batches +
        m.lamb_group_jit_batches + m.fused_filter_reduce_batches +
        m.fused_map_group_agg_batches + m.fused_star_group_agg_batches;
    EXPECT_LE(m.jit_kernel_stages, m.interpreted_stages);
    if (jit_batches > 0) {
      EXPECT_GE(m.jit_kernel_stages, 1U);
    } else {
      EXPECT_EQ(m.jit_kernel_stages, 0U);
    }
  }

  ASSIGN_OR_ASSERT_FAIL(Executor, empty,
                        PipelineLowering::LowerToExecutor(
                            make_plan({Row({Value(-1), Value(INT64_MAX)}),
                                       Row({Value(), Value(1)})}),
                            ctx));
  const auto null_result = DrainExecutor(empty.get());
  ASSERT_TRUE(empty->GetStatus().ok());
  ASSERT_EQ(null_result.size(), 1U);
  EXPECT_TRUE(null_result[0][0].IsNull());

  ASSIGN_OR_ASSERT_FAIL(
      Executor, overflow,
      PipelineLowering::LowerToExecutor(
          make_plan({Row({Value(1), Value(INT64_MAX)})}), ctx));
  EXPECT_TRUE(DrainExecutor(overflow.get()).empty());
  EXPECT_EQ(overflow->GetStatus(), StatusCode::kIsInfinity);
}

TEST(PipelineP3aTest, FilterProjectLimitAndMetricsWorkEndToEnd) {
  Schema schema(
      "t", {Column("a", ValueType::kInt64), Column("b", ValueType::kInt64)});
  std::vector<Row> input;
  input.reserve(200);
  for (int64_t i = 0; i < 200; ++i) {
    input.push_back(Row({Value(i), Value(i * 10)}));
  }
  auto val_exec = std::make_shared<ValuesExecutor>(std::move(input));
  auto src = std::make_shared<StreamingExecutorSource>(val_exec, "ValuesScan");

  // WHERE a >= 50, project a+b AS sum_ab, LIMIT 5 OFFSET 2.
  Expression pred = BinaryExpressionExp(ColumnValueExp("a"),
                                        BinaryOperation::kGreaterThanEquals,
                                        ConstantValueExp(Value(int64_t{50})));
  auto filter = std::make_shared<FilterOp>(pred, schema);

  std::vector<NamedExpression> proj_exprs;
  proj_exprs.emplace_back(
      "sum_ab", BinaryExpressionExp(ColumnValueExp("a"), BinaryOperation::kAdd,
                                    ColumnValueExp("b")));
  auto project = std::make_shared<ProjectOp>(std::move(proj_exprs), schema);
  auto limit = std::make_shared<LimitOp>(5, 2, true);

  PipelineGraph graph;
  graph.output_schema = Schema("out", {Column("sum_ab", ValueType::kInt64)});
  graph.requested_dop = 4;
  graph.estimated_grant_bytes = size_t{2} << 20;
  graph.min_grant_bytes = size_t{1} << 20;
  graph.stages.push_back(PipelineStage{
      .id = 0,
      .name = "RootStream",
      .source = src,
      .operators = {filter, project, limit},
      .sink = nullptr,
      .output_binding = nullptr,
  });

  PipelineExecutor exec(nullptr, std::move(graph));
  const std::vector<Row> out = DrainExecutor(&exec);
  ASSERT_EQ(exec.GetStatus().GetCode(), StatusCode::kSuccess);
  ASSERT_EQ(out.size(), 5U);
  for (size_t i = 0; i < 5; ++i) {
    const int64_t a = 52 + static_cast<int64_t>(i);
    EXPECT_EQ(out[i][0].AsInt64(), a + (a * 10));
  }
  const PipelineExecutionMetrics m = exec.Metrics();
  EXPECT_DOUBLE_EQ(m.legacy_source_ms, 0.0);
  EXPECT_GT(m.ooc.selection_compactions, 0U);
  EXPECT_GE(m.ooc.compacted_rows, out.size());
  EXPECT_GT(m.ooc.compacted_bytes, 0U);
  std::ostringstream dump;
  exec.Dump(dump, 0);
  for (const auto& report : {exec.ExplainPipeline(), dump.str()}) {
    EXPECT_NE(
        report.find(
            " selection_compactions=" +
            std::to_string(m.ooc.selection_compactions) +
            " compacted_rows=" + std::to_string(m.ooc.compacted_rows) +
            " compacted_bytes=" + std::to_string(m.ooc.compacted_bytes) + "B"),
        std::string::npos);
  }
  EXPECT_EQ(m.ooc.spill_bytes, 0U);
  EXPECT_NE(exec.ExplainPipeline().find("Pipeline:"), std::string::npos);

  // Explicit LegacySource tracks nonzero legacy_source_ms.
  auto legacy_src = std::make_shared<LegacySource>(
      std::make_shared<ValuesExecutor>(
          std::vector<Row>{Row({Value(int64_t{7})})}),
      "TestLegacy");
  PipelineGraph legacy_graph;
  legacy_graph.output_schema = Schema("l", {Column("x", ValueType::kInt64)});
  legacy_graph.stages.push_back(PipelineStage{
      .id = 0,
      .name = "LegacyRoot",
      .source = legacy_src,
      .operators = {},
      .sink = nullptr,
      .output_binding = nullptr,
  });
  PipelineExecutor legacy_exec(nullptr, std::move(legacy_graph));
  EXPECT_EQ(DrainExecutor(&legacy_exec).size(), 1U);
  EXPECT_GT(legacy_exec.Metrics().legacy_source_ms, 0.0);
}

TEST(PipelineP3aTest, OocSortAndTopNSinkHandleSpilledExpressionKeys) {
  OpBudgetOverrideGuard guard(64ULL << 10);

  Schema schema("s", {Column("k", ValueType::kInt64),
                      Column("pad", ValueType::kVarChar)});
  constexpr int kRows = 2500;
  std::vector<Row> input;
  input.reserve(kRows);
  const std::string pad(128, 'S');
  for (int i = 0; i < kRows; ++i) {
    const int64_t v = (static_cast<int64_t>(i) * 97LL) % kRows;
    input.push_back(Row({Value(v), Value(std::string(pad))}));
  }

  // Sort by computed key `-k` descending == ascending `k`!
  Expression neg_k =
      BinaryExpressionExp(ConstantValueExp(Value(int64_t{0})),
                          BinaryOperation::kSubtract, ColumnValueExp("k"));
  std::vector<OocSortSink::KeySpec> keys{
      OocSortSink::KeySpec{.expression = neg_k, .ascending = false}};

  auto binding = std::make_shared<DeferredPipelineSource>("SortOut");
  auto sort_sink = std::make_shared<OocSortSink>(keys, schema, /*limit=*/10,
                                                 /*offset=*/5, "TopN");

  PipelineGraph g;
  g.output_schema = schema;
  g.stages.push_back(PipelineStage{
      .id = 0,
      .name = "SortStage",
      .source = std::make_shared<RowVectorSource>(std::move(input)),
      .operators = {},
      .sink = sort_sink,
      .output_binding = binding,
  });
  g.stages.push_back(PipelineStage{
      .id = 1,
      .name = "Root",
      .source = binding,
      .operators = {},
      .sink = nullptr,
      .output_binding = nullptr,
  });

  PipelineExecutor exec(nullptr, std::move(g));
  const std::vector<Row> out = DrainExecutor(&exec);
  ASSERT_EQ(exec.GetStatus().GetCode(), StatusCode::kSuccess);
  ASSERT_EQ(out.size(), 10U);
  for (size_t i = 0; i < 10; ++i) {
    EXPECT_EQ(out[i][0].AsInt64(), static_cast<int64_t>(5 + i));
  }
}

TEST(PipelineP3aTest, OocSortSinkSizesComputedKeysFromChunkNotEmptySchema) {
  OpBudgetOverrideGuard guard(64ULL << 10);

  // input_schema_ is empty while the source still emits two-column chunks:
  // computed-key and Top-N seq column indices must be sized from the actual
  // chunk width, not the declared (empty) schema.
  Schema empty_schema("empty", {});
  Schema out_schema("out", {Column("k", ValueType::kInt64),
                            Column("pad", ValueType::kVarChar)});
  std::vector<Row> input;
  for (int64_t v : {9, 8, 7, 6, 5}) {
    input.push_back(Row({Value(v), Value(std::string("p"))}));
  }

  // Constant computed key: every row ties on the primary key, so the
  // appended seq column alone decides the bounded Top-N selection.
  std::vector<OocSortSink::KeySpec> keys{OocSortSink::KeySpec{
      .expression = ConstantValueExp(Value(int64_t{7})), .ascending = true}};
  auto sort_sink =
      std::make_shared<OocSortSink>(keys, empty_schema, /*limit=*/3,
                                    /*offset=*/0, "TopN");

  auto binding = std::make_shared<DeferredPipelineSource>("SortOut");
  PipelineGraph g;
  g.output_schema = out_schema;
  g.stages.push_back(PipelineStage{
      .id = 0,
      .name = "SortStage",
      .source = std::make_shared<RowVectorSource>(std::move(input)),
      .operators = {},
      .sink = sort_sink,
      .output_binding = binding,
  });
  g.stages.push_back(PipelineStage{
      .id = 1,
      .name = "Root",
      .source = binding,
      .operators = {},
      .sink = nullptr,
      .output_binding = nullptr,
  });

  PipelineExecutor exec(nullptr, std::move(g));
  const std::vector<Row> out = DrainExecutor(&exec);
  ASSERT_EQ(exec.GetStatus().GetCode(), StatusCode::kSuccess);
  ASSERT_EQ(out.size(), 3U);
  // seq tiebreak keeps the first three arrival rows (k = 9,8,7); a sorter
  // key mis-indexed at payload_cols_=0 would instead order by column 0.
  EXPECT_EQ(out[0][0].AsInt64(), 9);
  EXPECT_EQ(out[1][0].AsInt64(), 8);
  EXPECT_EQ(out[2][0].AsInt64(), 7);
}

TEST(PipelineP3aTest, OocSortSinkValidatesSlotsAndWidthsAgainstChunks) {
  PipelineContext ctx(nullptr, QueryMemoryGrant{});
  OocSortSink sink({{.expression = ColumnValueExp("k"), .column_slot = 0}},
                   Schema{});
  ASSERT_SUCCESS(sink.Init(&ctx, 1));

  DataChunk input;
  input.Append(Row({Value(2)}));
  input.Append(Row({Value(1)}));
  ASSERT_SUCCESS(TestConsumeChunk(sink, &ctx, 0, input));

  DataChunk wrong_width;
  wrong_width.Append(Row({Value(3), Value(4)}));
  EXPECT_EQ(TestConsumeChunk(sink, &ctx, 0, wrong_width),
            Status::kInvalidArgument);

  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<PipelineSource>, source,
                        sink.Finalize(&ctx));
  ASSERT_SUCCESS(source->Open(&ctx));
  DataChunk output;
  auto produced = TestNextChunk(*source, &ctx, &output, 10);
  ASSERT_TRUE(produced.HasValue());
  ASSERT_TRUE(produced.Value());
  ASSERT_EQ(output.Size(), 2U);
  EXPECT_EQ(output.RowAt(0), Row({Value(1)}));
  EXPECT_EQ(output.RowAt(1), Row({Value(2)}));
}

TEST(PipelineP3aTest, BufferedIntSortGathersPayloadInStableOrder) {
  const Schema schema("t", {Column("key", ValueType::kInt64),
                            Column("payload", ValueType::kVarChar)});
  DataChunk first(schema);
  first.Append(Row({Value(2), Value("first two")}));
  first.Append(Row({Value(), Value("null")}));
  DataChunk second(schema);
  second.Append(Row({Value(2), Value("second two")}));
  second.Append(Row({Value(-1), Value("negative")}));
  const std::vector<Row> expected = {
      Row({Value("negative")}), Row({Value("first two")}),
      Row({Value("second two")}), Row({Value("null")})};

  for (const bool request_spill : {false, true}) {
    SCOPED_TRACE(request_spill);
    PipelineContext ctx(nullptr, QueryMemoryGrant{});
    OocSortSink sink(
        {{.expression = ColumnValueExp("key"), .nulls_first = false}}, schema,
        std::nullopt, 0, "BufferedSort");
    sink.SetOutputProjection({1}, Schema("t", {schema.GetColumn(1)}));
    ASSERT_SUCCESS(sink.Init(&ctx, 1));
    ASSERT_SUCCESS(TestConsumeChunk(sink, &ctx, 0, first));
    if (request_spill) {
      ASSERT_SUCCESS(sink.OnSpillRequested(&ctx));
    }
    ASSERT_SUCCESS(TestConsumeChunk(sink, &ctx, 0, second));
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<PipelineSource>, source,
                          sink.Finalize(&ctx));
    ASSERT_SUCCESS(source->Open(&ctx));
    DataChunk output;
    std::vector<Row> actual;
    for (;;) {
      ASSIGN_OR_ASSERT_FAIL(bool, produced,
                            TestNextChunk(*source, &ctx, &output, 2));
      if (!produced) {
        break;
      }
      ASSERT_LE(output.Size(), 2U);
      for (size_t i = 0; i < output.Size(); ++i) {
        actual.push_back(output.RowAt(i));
      }
    }

    EXPECT_EQ(actual, expected);
    EXPECT_EQ(source->Describe().find("tuple K15") != std::string::npos,
              !request_spill);
  }
}

TEST(PipelineP3aTest, OocGroupAggSinkSpillsCombinableDistinctAndHandlesSkew) {
  OpBudgetOverrideGuard guard(64ULL << 10);

  Schema schema("g",
                {Column("k", ValueType::kInt64), Column("v", ValueType::kInt64),
                 Column("pad", ValueType::kVarChar)});
  // Empty scalar aggregate must produce 1 row: (0, NULL).
  {
    auto c_agg = std::make_shared<AggregateExpression>(AggregationType::kCount,
                                                       nullptr, false);
    auto s_agg = std::make_shared<AggregateExpression>(
        AggregationType::kSum, ColumnValueExp("v"), false);
    Schema out_s("out", {Column("c", ValueType::kInt64),
                         Column("s", ValueType::kInt64)});
    auto agg_sink = std::make_shared<OocGroupAggSink>(
        schema, std::vector<Expression>{},
        std::vector<const AggregateExpression*>{c_agg.get(), s_agg.get()},
        out_s);
    PipelineGraph g;
    g.output_schema = out_s;
    g.stages.push_back(PipelineStage{
        .id = 0,
        .name = "EmptyScalarAgg",
        .source = std::make_shared<EmptyPipelineSource>(),
        .operators = {},
        .sink = agg_sink,
        .output_binding = nullptr,
    });
    PipelineExecutor exec(nullptr, std::move(g));
    const std::vector<Row> out = DrainExecutor(&exec);
    ASSERT_EQ(exec.GetStatus().GetCode(), StatusCode::kSuccess);
    ASSERT_EQ(out.size(), 1U);
    EXPECT_EQ(out[0][0].AsInt64(), 0);
    EXPECT_TRUE(out[0][1].IsNull());
  }

  // High-cardinality combinable GROUP BY (COUNT, SUM) + heavy skew!
  {
    constexpr int kRows = 6000;
    std::vector<Row> input;
    input.reserve(kRows);
    const std::string pad(100, 'A');
    std::unordered_map<int64_t, int64_t> expected_sum;
    std::unordered_map<int64_t, int64_t> expected_cnt;
    for (int i = 0; i < kRows; ++i) {
      // 70% key = 999 (skew), 30% distinct keys in 7..5999 (1800 keys, exceeds
      // 64KiB).
      const int64_t k = (i % 10 < 7) ? 999 : i;
      const int64_t val = i % 50;
      input.push_back(Row({Value(k), Value(val), Value(std::string(pad))}));
      expected_sum[k] += val;
      ++expected_cnt[k];
    }

    auto cnt = std::make_shared<AggregateExpression>(AggregationType::kCount,
                                                     nullptr, false);
    auto sum = std::make_shared<AggregateExpression>(
        AggregationType::kSum, ColumnValueExp("v"), false);
    Schema out_s("out", {Column("k", ValueType::kInt64),
                         Column("cnt", ValueType::kInt64),
                         Column("sum", ValueType::kInt64)});
    auto agg_sink = std::make_shared<OocGroupAggSink>(
        schema, std::vector<Expression>{ColumnValueExp("k")},
        std::vector<const AggregateExpression*>{cnt.get(), sum.get()}, out_s);
    PipelineGraph g;
    g.output_schema = out_s;
    g.stages.push_back(PipelineStage{
        .id = 0,
        .name = "SpillCombinableGroupAgg",
        .source = std::make_shared<RowVectorSource>(std::move(input)),
        .operators = {},
        .sink = agg_sink,
        .output_binding = nullptr,
    });
    PipelineExecutor exec(nullptr, std::move(g));
    const std::vector<Row> out = DrainExecutor(&exec);
    ASSERT_EQ(exec.GetStatus().GetCode(), StatusCode::kSuccess);
    ASSERT_EQ(out.size(), expected_cnt.size());
    for (const Row& r : out) {
      const int64_t k = r[0].AsInt64();
      EXPECT_EQ(r[1].AsInt64(), expected_cnt.at(k));
      EXPECT_EQ(r[2].AsInt64(), expected_sum.at(k));
    }
    EXPECT_GT(exec.Metrics().ooc.spill_bytes, 0U);
  }

  // Non-combinable COUNT(DISTINCT v) spilling + skewed group sorted fallback.
  {
    constexpr int kRows = 2500;
    std::vector<Row> input;
    input.reserve(kRows);
    const std::string pad(120, 'D');
    for (int i = 0; i < kRows; ++i) {
      // 80% in heavy key 7 with values i % 37.
      const int64_t k = (i % 5 != 0) ? 7 : i;
      const int64_t v = (k == 7) ? (i % 37) : (i % 3);
      input.push_back(Row({Value(k), Value(v), Value(std::string(pad))}));
    }
    auto cd = std::make_shared<AggregateExpression>(
        AggregationType::kCount, ColumnValueExp("v"), /*distinct=*/true);
    Schema out_s("out", {Column("k", ValueType::kInt64),
                         Column("cd", ValueType::kInt64)});
    auto agg_sink = std::make_shared<OocGroupAggSink>(
        schema, std::vector<Expression>{ColumnValueExp("k")},
        std::vector<const AggregateExpression*>{cd.get()}, out_s);
    PipelineGraph g;
    g.output_schema = out_s;
    g.stages.push_back(PipelineStage{
        .id = 0,
        .name = "CountDistinctSkewAgg",
        .source = std::make_shared<RowVectorSource>(std::move(input)),
        .operators = {},
        .sink = agg_sink,
        .output_binding = nullptr,
    });
    PipelineExecutor exec(nullptr, std::move(g));
    const std::vector<Row> out = DrainExecutor(&exec);
    ASSERT_EQ(exec.GetStatus().GetCode(), StatusCode::kSuccess);
    std::unordered_map<int64_t, int64_t> got;
    for (const Row& r : out) {
      got[r[0].AsInt64()] = r[1].AsInt64();
    }
    EXPECT_EQ(got.at(7), 37);
    EXPECT_EQ(got.size(), 501U);  // group 7 + 500 distinct non-heavy keys
    EXPECT_GT(exec.Metrics().ooc.skew_fallbacks, 0U);
  }
}

TEST(PipelineP3aTest, HashJoinPreservesBuildRowAtMaxTileRow) {
  using Index = PipelineJoinHashIndex;
  const Schema schema("t", {Column("key", ValueType::kInt64)});
  // TileView row counts are uint32_t, so the highest addressable build row is
  // kNullRowIndex - 1 (a 2^32-row tile cannot be constructed, preventing any
  // row index from aliasing kNullRowIndex).
  const uint32_t row = kNullRowIndex - 1U;
  OocHashJoinSpec spec;
  spec.left_schema = spec.right_schema = schema;
  spec.left_cols = spec.right_cols = {0};
  auto join = std::make_shared<OocHashJoinContext>(std::move(spec));
  // Model a single candidate at the highest logical offset without
  // materializing billions of preceding rows or their hash entries.
  {
    TileArena arena(nullptr, TileArenaBilling::kExternallyAccounted);
    ASSIGN_OR_ASSERT_FAIL(
        TileColumnView, col,
        TileColumnView::MakeConstValue(Value(7), row + 1U, arena));
    TileView tile;
    tile.SetColumns(row + 1U, {col});
    ASSIGN_OR_ASSERT_FAIL(BufferPin, pin, arena.FreezeToPin());
    if (pin) tile.AddPin(std::move(pin));
    join->build_tile = std::move(tile);
  }
  join->key_mode = Index::KeyMode::kInt64;
  join->int_key_type = ValueType::kInt64;
  join->hash_index.Init(join->key_mode, 1);
  join->hash_index.Insert(Index::HashInt64(7), 7, {}, row);
  join->build_total_rows = static_cast<uint64_t>(row) + 1U;
  join->finalized = true;
  std::vector<DataChunk> chunks(1);
  chunks.front().Append(Row({Value(7)}));
  OocAdaptiveHashProbeSource source(
      join, MakeTestTileSource(std::move(chunks), "Probe"), {});
  PipelineContext ctx(nullptr, QueryMemoryGrant(), 1);
  DataChunk out;

  ASSERT_SUCCESS(source.Open(&ctx));
  ASSIGN_OR_ASSERT_FAIL(bool, has, TestNextChunk(source, &ctx, &out, 1));

  ASSERT_TRUE(has);
  ASSERT_EQ(out.Size(), 1U);
  EXPECT_EQ(out.RowAt(0), Row({Value(7), Value(7)}));
}

TEST(PipelineP3aTest, JoinIndexLimitsIncludeBucketWidthAndGatherSentinel) {
  constexpr uint64_t max_rows = UINT32_MAX;
  constexpr uint64_t max_tuple_rows = (max_rows + 1) / 2;

  EXPECT_TRUE(OocHashJoinContext::FitsTupleIndex(max_tuple_rows));
  EXPECT_FALSE(OocHashJoinContext::FitsTupleIndex(max_tuple_rows + 1));
  EXPECT_TRUE(OocHashJoinContext::FitsGather(max_rows));
  EXPECT_FALSE(OocHashJoinContext::FitsGather(max_rows + 1));
  EXPECT_FALSE(OocHashJoinContext::FitsTupleIndex(UINT64_MAX));
}

TEST(PipelineP3aTest, JoinIndexBudgetCoversFixedStorageAfterResize) {
  using Index = PipelineJoinHashIndex;
  Index index;

  for (auto mode : {Index::KeyMode::kInt64, Index::KeyMode::kBytes}) {
    for (size_t rows : {100000U, 12U, 11U, 0U}) {
      index.Init(mode, rows);

      EXPECT_EQ(index.AllocatedBytes(), Index::EstimateFixedBytes(rows, mode));
      EXPECT_LE(index.AllocatedBytes(), Index::EstimateFixedBytes(rows));
    }
  }
  EXPECT_EQ(Index::EstimateFixedBytes(UINT64_MAX), SIZE_MAX);

  index.Init(Index::KeyMode::kInt64, 0);
  for (int64_t key = 0; key < 64; ++key)
    index.Insert(Index::HashInt64(key), key, {}, static_cast<size_t>(key));

  EXPECT_EQ(index.ViewInt64Slots().mask, 127U);
  for (int64_t key = 0; key < 64; ++key) {
    const auto e = index.Find(Index::HashInt64(key), key, {});
    ASSERT_NE(e, Index::kNil);
    EXPECT_EQ(index.RowIndex(e), static_cast<size_t>(key));
  }
}

TEST(PipelineP3aTest, JoinIndexFlatAoS16SwissGroupAndK14HashParity) {
  using Index = PipelineJoinHashIndex;
  const std::vector<int64_t> edge_keys{INT64_MIN, INT64_MIN + 1, -1, 0, 1,
                                       42,        INT64_MAX};
  for (int64_t k : edge_keys) {
    EXPECT_EQ(Index::HashInt64(k), HashInt64(k));
    EXPECT_EQ(Index::HashInt64(k), BlockedBloomRuntimeFilter::MixKey(k));
  }
  const std::string with_nul("ab\0cd", 5);
  for (std::string_view s :
       {std::string_view{}, std::string_view("x"), std::string_view(with_nul),
        std::string_view("longer_key_spanning_multiple_wyhash_lanes_012345")}) {
    EXPECT_EQ(Index::HashBytes(s), HashBytes64(s));
    EXPECT_EQ(Index::HashBytes(s),
              BlockedBloomRuntimeFilter::HashBytesKey(s, false));
  }
  EXPECT_EQ(HashSpec::kBucketBits + HashSpec::kSaltBits + HashSpec::kRadixBits,
            64U);

  Index int_idx;
  int_idx.Init(Index::KeyMode::kInt64, 0);
  for (size_t i = 0; i < edge_keys.size(); ++i) {
    int_idx.Insert(Index::HashInt64(edge_keys[i]), edge_keys[i], {}, i);
  }
  for (int64_t k = 100; k < 300; ++k) {
    int_idx.Insert(Index::HashInt64(k * 97), k * 97, {},
                   static_cast<size_t>(k));
  }
  int_idx.Insert(Index::HashInt64(INT64_MIN), INT64_MIN, {}, 999);
  const auto view = int_idx.ViewInt64Slots();
  ASSERT_NE(view.slots, nullptr);
  EXPECT_EQ(reinterpret_cast<uintptr_t>(view.slots) % alignof(FlatAoS16Slot),
            0U);
  EXPECT_FALSE(int_idx.HasUniqueKeys());
  const size_t min_head =
      int_idx.Find(Index::HashInt64(INT64_MIN), INT64_MIN, {});
  ASSERT_NE(min_head, Index::kNil);
  EXPECT_EQ(int_idx.RowIndex(min_head), 999U);
  const size_t min_next = int_idx.ChainNext(min_head);
  ASSERT_NE(min_next, Index::kNil);
  EXPECT_EQ(int_idx.RowIndex(min_next), 0U);
  EXPECT_EQ(int_idx.ChainNext(min_next), Index::kNil);
  for (size_t i = 1; i < edge_keys.size(); ++i) {
    const size_t e =
        int_idx.Find(Index::HashInt64(edge_keys[i]), edge_keys[i], {});
    ASSERT_NE(e, Index::kNil);
    EXPECT_EQ(int_idx.RowIndex(e), i);
  }
  EXPECT_EQ(int_idx.Find(Index::HashInt64(INT64_MAX - 1), INT64_MAX - 1, {}),
            Index::kNil);

  // Force 20 distinct keys with identical group and Tag7 (0x55) into a 64-slot
  // kBytes index (no Grow) so probing overflows the first 16-slot Swiss group.
  Index byte_idx;
  byte_idx.Init(Index::KeyMode::kBytes, 40);
  EXPECT_EQ(byte_idx.AllocatedBytes(),
            Index::EstimateFixedBytes(40, Index::KeyMode::kBytes));
  constexpr uint64_t kSameTagHash =
      (uint64_t{0x55} << HashSpec::kSaltShift) | uint64_t{3};
  constexpr uint64_t kOtherTagHash =
      (uint64_t{0x2A} << HashSpec::kSaltShift) | uint64_t{3};
  std::vector<std::string> collide;
  for (size_t i = 0; i < 20; ++i) {
    collide.push_back("dup_tag_" + std::to_string(i));
    byte_idx.Insert(kSameTagHash, 0, collide.back(), i);
  }
  byte_idx.Insert(kSameTagHash, 0, collide[19], 1234);
  for (size_t i = 0; i < 19; ++i) {
    const size_t e = byte_idx.Find(kSameTagHash, 0, collide[i]);
    ASSERT_NE(e, Index::kNil);
    EXPECT_EQ(byte_idx.RowIndex(e), i);
  }
  const size_t e19 = byte_idx.Find(kSameTagHash, 0, collide[19]);
  ASSERT_NE(e19, Index::kNil);
  EXPECT_EQ(byte_idx.RowIndex(e19), 1234U);
  EXPECT_EQ(byte_idx.RowIndex(byte_idx.ChainNext(e19)), 19U);
  EXPECT_EQ(byte_idx.Find(kSameTagHash, 0, "dup_tag_missing"), Index::kNil);
  EXPECT_EQ(byte_idx.Find(kOtherTagHash, 0, collide[0]), Index::kNil);

  // Exercise kBytes Grow() across multiple doublings and mode-switch cleanup.
  byte_idx.Init(Index::KeyMode::kBytes, 0);
  std::vector<std::string> keys{"", with_nul};
  for (size_t i = 0; i < 220; ++i) {
    keys.push_back(
        std::string((i % 70) + 1, static_cast<char>('a' + (i % 26))) + "_" +
        std::to_string(i));
  }
  for (size_t i = 0; i < keys.size(); ++i) {
    byte_idx.Insert(Index::HashBytes(keys[i]), 0, keys[i], i);
  }
  for (size_t i = 0; i < keys.size(); ++i) {
    const size_t e = byte_idx.Find(Index::HashBytes(keys[i]), 0, keys[i]);
    ASSERT_NE(e, Index::kNil);
    EXPECT_EQ(byte_idx.RowIndex(e), i);
  }
  EXPECT_EQ(byte_idx.Find(Index::HashBytes("absent"), 0, "absent"),
            Index::kNil);
  byte_idx.Init(Index::KeyMode::kInt64, 10);
  EXPECT_EQ(byte_idx.AllocatedBytes(),
            Index::EstimateFixedBytes(10, Index::KeyMode::kInt64));
  byte_idx.Init(Index::KeyMode::kBytes, 10);
  EXPECT_EQ(byte_idx.AllocatedBytes(),
            Index::EstimateFixedBytes(10, Index::KeyMode::kBytes));
}

TEST(PipelineP3aTest, LateIndexSpillCommitsOrRollsBackPackedInput) {
  const Schema schema(
      "t", {Column("k", ValueType::kInt64), Column("v", ValueType::kInt64)});
  DataChunk input(schema);
  for (int64_t i = 0; i < 128; ++i) input.Append(Row({Value(i), Value(i + 1)}));

  for (const auto& [tuple, reclaim] :
       {std::pair{false, false}, std::pair{true, false}, std::pair{false, true},
        std::pair{true, true}}) {
    SCOPED_TRACE(testing::Message() << tuple << "/" << reclaim);
    ASSIGN_OR_ASSERT_FAIL(
        QueryMemoryGrant, grant,
        QueryMemoryCoordinator::Global().AcquireGrant(192U << 10, 192U << 10));
    PipelineContext ctx(nullptr, std::move(grant), 2);
    OocHashJoinSpec spec;
    spec.left_schema = spec.right_schema = schema;
    spec.kind = JoinKind::kInner;
    spec.left_cols = {0};
    if (tuple) spec.left_cols.push_back(1);
    spec.right_cols = spec.left_cols;
    auto join = std::make_shared<OocHashJoinContext>(std::move(spec));
    OocHashBuildSink sink(join);
    ASSERT_SUCCESS(sink.Init(&ctx, 2));
    ASSERT_SUCCESS(TestConsumeChunk(sink, &ctx, 0, input));
    ASSERT_SUCCESS(sink.Combine(&ctx));
    ASSERT_EQ(join->build_tuples.has_value(), tuple);
    ASSERT_EQ(join->build_tile.has_value(), !tuple);
    // Leave room for a spill batch but not for the fixed hash index.
    join->resident_grant_cache->FlushUnusedCache();
    const auto held = ctx.grant.GrantedBytes() - ctx.grant.UsedBytes() - 4096;
    ASSERT_TRUE(ctx.grant.TryConsume(held));

    {
      Transaction::ScopedThreadStatementDeadline expired(1);
      EXPECT_EQ(reclaim ? sink.OnSpillRequested(&ctx).GetCode()
                        : sink.Finalize(&ctx).GetStatus().GetCode(),
                StatusCode::kQueryCanceled);
    }

    ASSERT_FALSE(join->finalized);
    ASSERT_FALSE(join->spilled);
    EXPECT_TRUE(join->build_rows.empty());
    EXPECT_TRUE(join->build_positions.empty());
    EXPECT_EQ(join->build_tuples.has_value(), tuple);
    EXPECT_EQ(join->build_tile.has_value(), !tuple);
    EXPECT_EQ(join->BuildRowCount(), input.Size());

    if (reclaim) {
      ASSERT_SUCCESS(sink.OnSpillRequested(&ctx));
      EXPECT_EQ(join->BuildRowCount(), 0U);
      EXPECT_FALSE(join->finalized);
    }
    ASSERT_TRUE(sink.Finalize(&ctx).HasValue());

    ASSERT_TRUE(join->spilled);
    EXPECT_FALSE(join->build_tile);
    EXPECT_FALSE(join->build_tuples);
    EXPECT_EQ(join->BuildRowCount(), 0U);
    size_t spilled = 0;
    for (const auto& bucket : join->build_buckets) spilled += bucket.row_count;
    EXPECT_EQ(spilled, input.Size());
    EXPECT_EQ(ctx.grant.UsedBytes(), held);
    ctx.grant.ReleaseConsumed(held);
  }
}

TEST(PipelineP3aTest, BuildMatchFlagsMustFitBeforePublication) {
  using Index = PipelineJoinHashIndex;
  const Schema schema("t", {Column("k", ValueType::kInt64)});
  DataChunk input(schema);
  for (int64_t i = 0; i < 128; ++i) input.Append(Row({Value(i)}));
  const size_t index =
      Index::EstimateFixedBytes(input.Size(), Index::KeyMode::kInt64);

  for (const auto kind :
       {JoinKind::kSemi, JoinKind::kAnti, JoinKind::kLeftOuter}) {
    SCOPED_TRACE(static_cast<int>(kind));
    ASSIGN_OR_ASSERT_FAIL(
        QueryMemoryGrant, grant,
        QueryMemoryCoordinator::Global().AcquireGrant(192U << 10, 192U << 10));
    PipelineContext ctx(nullptr, std::move(grant), 2);
    OocHashJoinSpec spec;
    spec.left_schema = spec.right_schema = schema;
    spec.left_cols = spec.right_cols = {0};
    spec.kind = kind;
    spec.build_left = true;
    auto join = std::make_shared<OocHashJoinContext>(std::move(spec));
    OocHashBuildSink sink(join);
    ASSERT_SUCCESS(sink.Init(&ctx, 2));
    ASSERT_SUCCESS(TestConsumeChunk(sink, &ctx, 0, input));
    ASSERT_SUCCESS(sink.Combine(&ctx));
    ASSERT_TRUE(join->build_tile);
    join->resident_grant_cache->FlushUnusedCache();
    const size_t available = ctx.grant.GrantedBytes() - ctx.grant.UsedBytes();
    ASSERT_GT(available, index);
    const size_t held = available - index;
    ASSERT_TRUE(ctx.grant.TryConsume(held));

    ASSERT_TRUE(sink.Finalize(&ctx).HasValue());

    EXPECT_TRUE(join->spilled);
    EXPECT_TRUE(join->build_matched.empty());
    size_t spilled = 0;
    for (const auto& bucket : join->build_buckets) spilled += bucket.row_count;
    EXPECT_EQ(spilled, input.Size());
    EXPECT_EQ(ctx.grant.UsedBytes(), held);
    ctx.grant.ReleaseConsumed(held);
  }
}

TEST(PipelineP3aTest, TupleResidualLeavesSliceGatherAfterProbe) {
  if (!StageEvalEnabled()) GTEST_SKIP();
  OocHashJoinSpec spec;
  spec.left_cols = spec.right_cols = {0};
  spec.left_schema = Schema("l", {Column("lk", ValueType::kVarChar),
                                  Column("payload", ValueType::kInt64)});
  spec.right_schema = Schema("r", {Column("rk", ValueType::kVarChar),
                                   Column("rv", ValueType::kInt64)});
  const auto schema = spec.left_schema + spec.right_schema;
  auto predicate = BinaryExpressionExp(
      FunctionCallExp("length", {ColumnValueExp("r.rk")}),
      BinaryOperation::kEquals, ColumnValueExp("l.payload"));
  OocHashJoinContext join(std::move(spec));

  ASSERT_TRUE(LambFilterStage::Match(predicate, schema, nullptr));
  EXPECT_FALSE(join.TryBindTupleResidual(predicate, schema));
  EXPECT_FALSE(join.tuple_residual);
}

TEST(PipelineP3aTest, TupleScalarResidualPreservesStrictOnAndGrantReplay) {
  if (!StageEvalEnabled()) GTEST_SKIP();
  const ScopedEnvVar sync_jit("TINYLAMB_JIT_SYNC", "1");
  using enum BinaryOperation;
  const Schema left("l", {Column("lk", ValueType::kVarChar),
                          Column("payload", ValueType::kInt64),
                          Column("lv", ValueType::kInt64)});
  const Schema right("r", {Column("rk", ValueType::kVarChar),
                           Column("rv", ValueType::kInt64)});
  DataChunk build(right), probe(left);
  for (auto v : {Value(4), Value(), Value(-1), Value(9)})
    build.Append(Row({Value("a"), v}));
  probe.Append(Row({Value("a"), Value(7), Value(2)}));
  probe.Append(Row({Value("a"), Value(8), Value()}));
  probe.Append(Row({Value("a"), Value(9), Value(3)}));
  probe.Append(Row({Value("a"), Value(0), Value(99)}));
  std::vector<uint32_t> probe_sel{2, 1, 0, 2};
  probe_sel.resize(32, 3);
  probe.SetSelection(probe_sel);
  auto rv = ColumnValueExp("rv");
  auto safe = BinaryExpressionExp(rv, kGreaterThan, ConstantValueExp(Value(0)));
  auto matches = BinaryExpressionExp(FunctionCallExp("sqrt", {rv}), kEquals,
                                     ColumnValueExp("lv"));
  // The first 64 candidates run cold at threshold 128. Later batches
  // promote the same predicate, even when a previous pair failed to match.
  // Run coldest threshold first so R4b cache-hit promotion from an earlier
  // iteration does not mask the cold warmup checks at 1000 and 128.
  for (const char* limit : {"1000", "128", "1"}) {
    ScopedEnvVar threshold("TINYLAMB_JIT_THRESHOLD_ROWS", limit);
    SCOPED_TRACE(limit);
    for (bool exhaust : {false, true}) {
      for (bool guarded : {false, true}) {
        SCOPED_TRACE(testing::Message() << exhaust << "/" << guarded);
        const auto predicate = guarded
                                   ? BinaryExpressionExp(safe, kAnd, matches)
                                   : BinaryExpressionExp(matches, kAnd, safe);
        OocHashJoinSpec spec;
        spec.left_cols = spec.right_cols = {0};
        spec.left_schema = left;
        spec.right_schema = right;
        auto join = std::make_shared<OocHashJoinContext>(std::move(spec));
        ASSERT_TRUE(join->TryBindTupleResidual(predicate, left + right));
        ASSIGN_OR_ASSERT_FAIL(
            QueryMemoryGrant, grant,
            QueryMemoryCoordinator::Global().AcquireGrant(1U << 20, 1U << 20));
        PipelineContext ctx(nullptr, std::move(grant), 1);
        OocHashBuildSink sink(join);
        ASSERT_SUCCESS(sink.Init(&ctx, 1));
        ASSERT_SUCCESS(TestConsumeChunk(sink, &ctx, 0, build));
        ASSERT_SUCCESS(sink.Combine(&ctx));
        ASSERT_TRUE(sink.Finalize(&ctx).HasValue());
        ASSERT_TRUE(join->tuple_index_ready);
        auto input = MakeTestTileSource(std::vector<DataChunk>{probe});
        OocAdaptiveHashProbeSource source(join, input, {}, "Probe");
        ASSERT_TRUE(source.BindOutputColumns({1}, 5));
        ASSERT_SUCCESS(source.Open(&ctx));
        const size_t held =
            exhaust ? ctx.grant.GrantedBytes() - ctx.grant.UsedBytes() : 0;
        ASSERT_TRUE(ctx.grant.TryConsume(held));
        const auto before = ctx.grant.UsedBytes();

        DataChunk out;
        auto next = TestNextChunk(source, &ctx, &out, 64);

        EXPECT_EQ(ctx.grant.UsedBytes(), before);
        const bool native = guarded && !exhaust && JitInt64Kernels::Available();
        EXPECT_EQ(ctx.lamb_select_jit_batches.load() > 0,
                  native && std::string_view(limit) == "1");
        if (!guarded) {
          EXPECT_EQ(next.GetStatus().GetCode(), StatusCode::kInvalidArgument);
          EXPECT_TRUE(out.Empty());
        } else {
          std::vector<int64_t> payload;
          while (next.HasValue() && next.Value()) {
            for (size_t i = 0; i < out.Size(); ++i)
              payload.push_back(out.RowAt(i)[0].AsInt64());
            next = TestNextChunk(source, &ctx, &out, 64);
          }
          ASSERT_SUCCESS(next.GetStatus());
          EXPECT_EQ(ctx.lamb_select_jit_batches.load() > 0,
                    native && std::string_view(limit) != "1000");
          EXPECT_EQ(ctx.grant.UsedBytes(), held);
          EXPECT_EQ(payload, (std::vector<int64_t>{9, 7, 9}));
        }
        ctx.grant.ReleaseConsumed(held);
      }
    }
  }
}

TEST(PipelineP3aTest, ReleaseResidentMemoryDropsTupleIndexWithGrant) {
  OocHashJoinContext join(OocHashJoinSpec{});
  join.build_tuples.emplace();
  join.build_tuple_ptrs.push_back(nullptr);
  join.tuple_table.dir = std::make_unique<uint64_t[]>(16);
  join.tuple_table.slab =
      std::make_unique<OocHashJoinContext::TupleHashTable::Line[]>(1);
  join.tuple_table.buckets = 16;
  join.tuple_table.rows = 1;
  join.tuple_index_ready = true;

  join.ReleaseResidentMemory();

  EXPECT_FALSE(join.tuple_index_ready);
  EXPECT_FALSE(join.build_tuples);
  EXPECT_EQ(join.build_tuple_ptrs.capacity(), 0U);
  EXPECT_TRUE(join.tuple_table.Empty());
  EXPECT_EQ(join.tuple_table.slab, nullptr);
  EXPECT_EQ(join.tuple_table.rows, 0U);
}

TEST(PipelineP3aTest, ParallelIndexOwnsDisjointRangesWithinGrant) {
  using Index = PipelineJoinHashIndex;
  ASSIGN_OR_ASSERT_FAIL(
      QueryMemoryGrant, grant,
      QueryMemoryCoordinator::Global().AcquireGrant(16384, 0));
  PipelineContext ctx(nullptr, std::move(grant), 3);
  DataChunk chunk(Schema("t", {Column("key", ValueType::kInt64)}));
  for (int64_t k = 0; k < 193; ++k) chunk.Append(Row({Value(k)}));
  chunk.Append(Row({Value()}));
  // Uneven ranges, repeated logical references, empty and skewed buckets.
  std::vector<uint32_t> selected(1021);
  for (size_t i = 0; i < selected.size(); ++i)
    selected[i] = i % 3 ? static_cast<uint32_t>(i % 194) : 42;
  chunk.SetSelection(selected);
  TileArena tile_arena(nullptr, TileArenaBilling::kExternallyAccounted);
  TileView tile;
  ASSERT_SUCCESS(TileViewFromDataChunk(chunk, tile_arena, &tile));

  for (bool exhausted : {false, true}) {
    const auto held = exhausted ? ctx.grant.GrantedBytes() : 0;
    ASSERT_TRUE(ctx.grant.TryConsume(held));
    Index index;
    RuntimeFilterBuilder filter;

    ASSERT_SUCCESS(index.BuildInt64Parallel(tile, 0, 3, &filter, &ctx));

    EXPECT_EQ(ctx.grant.UsedBytes(), held);
    ctx.grant.ReleaseConsumed(held);
    EXPECT_TRUE(filter.saw_null());
    const auto group = filter.Build();
    ASSERT_TRUE(group);
    for (uint32_t key = 0; key < 193; ++key) {
      EXPECT_FALSE(group->Reject(key));
      auto entry = index.Find(Index::HashInt64(key), key, {});
      for (size_t r = selected.size(); r-- > 0;) {
        if (selected[r] != key) continue;
        ASSERT_NE(entry, Index::kNil);
        EXPECT_EQ(index.RowIndex(entry), r);
        entry = index.ChainNext(entry);
      }
      EXPECT_EQ(entry, Index::kNil);
    }
  }
  Index cancelled;
  RuntimeFilterBuilder unpublished;
  Transaction::ScopedThreadStatementDeadline expired(1);
  EXPECT_EQ(
      cancelled.BuildInt64Parallel(tile, 0, 3, &unpublished, &ctx).GetCode(),
      StatusCode::kQueryCanceled);
  EXPECT_TRUE(unpublished.empty());
  EXPECT_EQ(ctx.grant.UsedBytes(), 0U);
}

TEST(PipelineP3aTest, ParallelIndexLinksLogicalRowsAcrossPartitionOverflow) {
  using Index = PipelineJoinHashIndex;
  const Schema schema("t", {Column("key", ValueType::kInt64)});
  DataChunk chunk;
  chunk.Initialize(schema, 1024);
  // Drive distinct keys to the final slot of the final partition. The
  // table grows to 2048 buckets for this batch. A second pass must wrap.
  std::vector<int64_t> keys;
  for (int64_t k = 0; keys.size() < 8; ++k)
    if ((Index::HashInt64(k) & 2047) == 2047) keys.push_back(k);
  std::vector<uint32_t> selected;
  for (uint32_t i = 0; i < 1024; ++i) {
    chunk.Append(Row({i % 11 == 0 ? Value() : Value(keys[i % 8])}));
    selected.push_back(1023 - i);
  }
  chunk.SetSelection(selected);
  std::vector<Row> rows;
  for (size_t i = 0; i < chunk.Size(); ++i) rows.push_back(chunk.RowAt(i));
  TileArena tile_arena(nullptr, TileArenaBilling::kExternallyAccounted);
  TileView tile;
  ASSERT_SUCCESS(TileViewFromDataChunk(chunk, tile_arena, &tile));

  for (size_t dop : {1U, 4U}) {
    Index columnar, ordinary;
    ASSERT_SUCCESS(columnar.BuildInt64Parallel(tile, 0, dop, nullptr));
    ASSERT_SUCCESS(ordinary.BuildInt64Parallel(rows, 0, dop, nullptr));

    for (auto k : keys) {
      for (const auto* index : {&columnar, &ordinary}) {
        auto entry = index->Find(Index::HashInt64(k), k, {});
        for (size_t i = rows.size(); i-- > 0;) {
          if (rows[i][0].IsNull() || rows[i][0].AsInt64() != k) continue;
          ASSERT_NE(entry, Index::kNil);
          EXPECT_EQ(index->RowIndex(entry), i);
          entry = index->ChainNext(entry);
        }
        EXPECT_EQ(entry, Index::kNil);
      }
    }
  }
}

TEST(PipelineP3aTest, HashProbeKeepsOrderAndDuplicateChains) {
  const Schema probe_schema("p", {Column("key", ValueType::kInt64),
                                  Column("keep", ValueType::kInt64)});
  const Schema build_schema("b", {Column("key", ValueType::kInt64),
                                  Column("tag", ValueType::kInt64)});
  const Schema projected_schema("pp", {Column("keep", ValueType::kInt64),
                                       Column("key", ValueType::kInt64)});
  const Expression compare =
      BinaryExpressionExp(ColumnValueExp("keep"), BinaryOperation::kGreaterThan,
                          ConstantValueExp(Value(int64_t{0})));
  const Expression filter = BinaryExpressionExp(
      compare, BinaryOperation::kAnd,
      UnaryExpressionExp(ColumnValueExp("key"), UnaryOperation::kIsNotNull));
  OocHashJoinSpec spec;
  spec.left_schema = projected_schema;
  spec.right_schema = build_schema;
  spec.left_cols = {1};
  spec.right_cols = {0};
  spec.dynamic_filter = true;
  auto join = std::make_shared<OocHashJoinContext>(std::move(spec));

  std::vector<Row> build;
  build.emplace_back(Row({Value(7), Value(101)}));
  build.emplace_back(Row({Value(7), Value(102)}));
  for (int64_t i = 20; i < 150; ++i) {
    build.emplace_back(Row({Value(i), Value(-i)}));
  }

  constexpr int64_t kMiss = 10000;
  std::vector<DataChunk> chunks;
  for (size_t i = 0; i < 66; ++i) {
    DataChunk batch;
    batch.Reset(probe_schema, 1024);
    for (size_t row = 0; row < 1024; ++row) {
      batch.Append(Row({Value(kMiss), Value(row == 0 ? 1 : 0)}));
    }
    chunks.push_back(std::move(batch));
  }
  DataChunk sparse;
  sparse.Reset(probe_schema, 13);
  for (size_t row = 0; row < 13; ++row) {
    const bool hit = row == 1 || row == 5 || row == 12;
    sparse.Append(Row({Value(hit ? 7 : kMiss), Value(hit ? 1 : 0)}));
  }
  chunks.push_back(std::move(sparse));
  DataChunk dense;
  dense.Reset(probe_schema, 1024);
  for (size_t row = 0; row < 1024; ++row) {
    dense.Append(Row({Value(row == 15 ? 7 : kMiss), Value(2)}));
  }
  chunks.push_back(std::move(dense));
  DataChunk nullable;
  nullable.Reset(probe_schema, 3);
  nullable.Append(Row({Value(7), Value()}));
  nullable.Append(Row({Value(), Value(3)}));
  nullable.Append(Row({Value(7), Value(3)}));
  chunks.push_back(std::move(nullable));

  auto probe_source = std::make_shared<OocAdaptiveHashProbeSource>(
      join, MakeTestTileSource(std::move(chunks), "Probe"),
      std::vector<std::shared_ptr<PipelineOperator>>{
          std::make_shared<FilterOp>(filter, probe_schema),
          std::make_shared<ProjectOp>(
              std::vector<NamedExpression>{{"keep", ColumnValueExp("keep")},
                                           {"key", ColumnValueExp("key")}},
              probe_schema),
          std::make_shared<RenameOp>("p", "pp")});
  PipelineGraph graph;
  graph.output_schema = projected_schema + build_schema;
  graph.stages.push_back(PipelineStage{
      .id = 0,
      .name = "Build",
      .source = std::make_shared<RowVectorSource>(std::move(build)),
      .operators = {},
      .sink = std::make_shared<OocHashBuildSink>(join),
      .output_binding = nullptr,
  });
  graph.stages.push_back(PipelineStage{
      .id = 1,
      .name = "Probe",
      .source = probe_source,
      .operators = {},
      .sink = nullptr,
      .output_binding = nullptr,
  });
  PipelineExecutor executor(nullptr, std::move(graph));
  const auto rows = DrainExecutor(&executor);
  ASSERT_TRUE(executor.GetStatus().ok()) << executor.GetStatus();
  ASSERT_EQ(rows.size(), 10U);
  EXPECT_EQ(join->probe_stats.dynamic_filter_probe_rows, 1094U);
  EXPECT_EQ(join->probe_stats.dynamic_filter_rejected, 1089U);
  constexpr std::array<int64_t, 5> kProbeTags{1, 1, 1, 2, 3};
  for (size_t i = 0; i < rows.size(); ++i) {
    EXPECT_EQ(rows[i][0].AsInt64(), kProbeTags[i / 2]);
    EXPECT_EQ(rows[i][1].AsInt64(), 7);
    EXPECT_EQ(rows[i][3].AsInt64(), 101 + static_cast<int64_t>(i % 2));
  }
  {
    std::ostringstream explain;
    probe_source->DumpExplain(explain, 0);
    EXPECT_EQ(explain.str().find("FilteredHashProbe"), std::string::npos);
    EXPECT_NE(explain.str().find("HashJoin"), std::string::npos)
        << explain.str();
  }
}

TEST(PipelineP3aTest, OocGroupAggSinkSpillsSharedChildMultiDistinctInO1Ram) {
  // Multiple DISTINCT aggregates sharing the same child expression
  // (e.g. COUNT(DISTINCT v), SUM(DISTINCT v), AVG(DISTINCT v)) plus a
  // non-distinct sibling must use the O(1)-RAM sorted skew fallback instead of
  // failing with TooBigData under a tight 16 KiB operator budget.
  const Schema in_schema("t", {Column("v", ValueType::kInt64)});
  const Schema out_schema(
      "out",
      {Column("cd", ValueType::kInt64), Column("sd", ValueType::kInt64),
       Column("ad", ValueType::kDouble), Column("cnt", ValueType::kInt64)});
  std::vector<Expression> aggs = {
      AggregateExpressionExp(AggregationType::kCount, ColumnValueExp("v"),
                             /*distinct=*/true),
      AggregateExpressionExp(AggregationType::kSum, ColumnValueExp("v"),
                             /*distinct=*/true),
      AggregateExpressionExp(AggregationType::kAvg, ColumnValueExp("v"),
                             /*distinct=*/true),
      AggregateExpressionExp(AggregationType::kCount, Expression()),
  };
  ASSIGN_OR_ASSERT_FAIL(
      QueryMemoryGrant, grant,
      QueryMemoryCoordinator::Global().AcquireGrant(16384, 0));
  PipelineContext ctx(nullptr, std::move(grant), 1);
  OocGroupAggSink sink(in_schema, {}, std::move(aggs), out_schema);
  ASSERT_SUCCESS(sink.Init(&ctx, 1));
  constexpr int64_t kDistinctVals = 400;
  for (int rep = 0; rep < 3; ++rep) {
    DataChunk chunk;
    chunk.Initialize(in_schema, kDistinctVals);
    for (int64_t v = 1; v <= kDistinctVals; ++v) {
      chunk.Append(Row({Value(v)}));
    }
    ASSERT_SUCCESS(TestConsumeChunk(sink, &ctx, 0, chunk));
  }
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<PipelineSource>, out_src,
                        sink.Finalize(&ctx));
  ASSERT_SUCCESS(out_src->Open(&ctx));
  std::vector<Row> rows;
  DataChunk out_chunk;
  while (true) {
    ASSIGN_OR_ASSERT_FAIL(bool, has,
                          TestNextChunk(*out_src, &ctx, &out_chunk, 64));
    if (!has) {
      break;
    }
    for (size_t r = 0; r < out_chunk.Size(); ++r) {
      rows.push_back(out_chunk.RowAt(r));
    }
  }
  ASSERT_EQ(rows.size(), 1U);
  EXPECT_EQ(rows[0][0].AsInt64(), kDistinctVals);
  EXPECT_EQ(rows[0][1].AsInt64(), kDistinctVals * (kDistinctVals + 1) / 2);
  EXPECT_DOUBLE_EQ(rows[0][2].AsDouble(),
                   static_cast<double>(kDistinctVals + 1) / 2.0);
  EXPECT_EQ(rows[0][3].AsInt64(), kDistinctVals * 3);
}

TEST(PipelineP3aTest, OocGroupAggSinkSpillsGroupedMultiDistinctInO1Ram) {
  const Schema in_schema(
      "t", {Column("g", ValueType::kInt64), Column("t", ValueType::kVarChar),
            Column("v", ValueType::kInt64)});
  const Schema out_schema(
      "out",
      {Column("g", ValueType::kInt64), Column("ct", ValueType::kInt64),
       Column("sv", ValueType::kInt64), Column("mv", ValueType::kInt64)});
  std::vector<Expression> group_keys = {ColumnValueExp("g")};
  std::vector<Expression> aggs = {
      AggregateExpressionExp(AggregationType::kCount, ColumnValueExp("t"),
                             /*distinct=*/true),
      AggregateExpressionExp(AggregationType::kSum, ColumnValueExp("v"),
                             /*distinct=*/true),
      AggregateExpressionExp(AggregationType::kMax, ColumnValueExp("v"),
                             /*distinct=*/false),
  };
  ASSIGN_OR_ASSERT_FAIL(
      QueryMemoryGrant, grant,
      QueryMemoryCoordinator::Global().AcquireGrant(16384, 0));
  PipelineContext ctx(nullptr, std::move(grant), 1);
  OocGroupAggSink sink(in_schema, std::move(group_keys), std::move(aggs),
                       out_schema);
  ASSERT_SUCCESS(sink.Init(&ctx, 1));

  constexpr int64_t kDistinctPerGroup = 350;
  for (int rep = 0; rep < 2; ++rep) {
    DataChunk chunk;
    chunk.Initialize(in_schema, (kDistinctPerGroup * 2) + 1);
    for (int64_t g = 1; g <= 2; ++g) {
      for (int64_t i = 1; i <= kDistinctPerGroup; ++i) {
        chunk.Append(Row({Value(g), Value("str_" + std::to_string(i)),
                          Value((g * 1000) + i)}));
      }
    }
    chunk.Append(Row({Value(int64_t{3}), Value(), Value()}));
    ASSERT_SUCCESS(TestConsumeChunk(sink, &ctx, 0, chunk));
  }

  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<PipelineSource>, out_src,
                        sink.Finalize(&ctx));
  ASSERT_SUCCESS(out_src->Open(&ctx));
  std::vector<Row> rows;
  DataChunk out_chunk;
  while (true) {
    ASSIGN_OR_ASSERT_FAIL(bool, has,
                          TestNextChunk(*out_src, &ctx, &out_chunk, 64));
    if (!has) {
      break;
    }
    for (size_t r = 0; r < out_chunk.Size(); ++r) {
      rows.push_back(out_chunk.RowAt(r));
    }
  }

  std::ranges::sort(rows, [](const Row& a, const Row& b) {
    return a[0].AsInt64() < b[0].AsInt64();
  });
  ASSERT_EQ(rows.size(), 3U);
  for (int64_t g = 1; g <= 2; ++g) {
    const Row& r = rows[static_cast<size_t>(g - 1)];
    EXPECT_EQ(r[0].AsInt64(), g);
    EXPECT_EQ(r[1].AsInt64(), kDistinctPerGroup);
    const int64_t want_sum = (kDistinctPerGroup * g * 1000) +
                             (kDistinctPerGroup * (kDistinctPerGroup + 1) / 2);
    EXPECT_EQ(r[2].AsInt64(), want_sum);
    EXPECT_EQ(r[3].AsInt64(), (g * 1000) + kDistinctPerGroup);
  }
  EXPECT_EQ(rows[2][0].AsInt64(), 3);
  EXPECT_EQ(rows[2][1].AsInt64(), 0);
  EXPECT_TRUE(rows[2][2].IsNull());
  EXPECT_TRUE(rows[2][3].IsNull());
}

TEST(PipelineP3aTest, OocGroupAggSinkSpillsGroupedMultiDistinctAllNullGroup) {
  const Schema in_schema(
      "t", {Column("g", ValueType::kInt64), Column("t", ValueType::kVarChar),
            Column("v", ValueType::kInt64)});
  const Schema out_schema(
      "out", {Column("g", ValueType::kInt64), Column("ct", ValueType::kInt64),
              Column("sv", ValueType::kInt64)});
  std::vector<Expression> group_keys = {ColumnValueExp("g")};
  std::vector<Expression> aggs = {
      AggregateExpressionExp(AggregationType::kCount, ColumnValueExp("t"),
                             /*distinct=*/true),
      AggregateExpressionExp(AggregationType::kSum, ColumnValueExp("v"),
                             /*distinct=*/true),
  };
  ASSIGN_OR_ASSERT_FAIL(
      QueryMemoryGrant, grant,
      QueryMemoryCoordinator::Global().AcquireGrant(16384, 0));
  PipelineContext ctx(nullptr, std::move(grant), 1);
  OocGroupAggSink sink(in_schema, std::move(group_keys), std::move(aggs),
                       out_schema);
  ASSERT_SUCCESS(sink.Init(&ctx, 1));

  constexpr int64_t kDistinctVals = 400;
  DataChunk chunk;
  chunk.Initialize(in_schema, kDistinctVals + 2);
  for (int64_t i = 1; i <= kDistinctVals; ++i) {
    chunk.Append(Row(
        {Value(int64_t{1}), Value("payload_" + std::to_string(i)), Value(i)}));
  }
  chunk.Append(Row({Value(int64_t{2}), Value(), Value()}));
  chunk.Append(Row({Value(int64_t{2}), Value(), Value()}));
  ASSERT_SUCCESS(TestConsumeChunk(sink, &ctx, 0, chunk));

  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<PipelineSource>, out_src,
                        sink.Finalize(&ctx));
  ASSERT_SUCCESS(out_src->Open(&ctx));
  std::vector<Row> rows;
  DataChunk out_chunk;
  while (true) {
    ASSIGN_OR_ASSERT_FAIL(bool, has,
                          TestNextChunk(*out_src, &ctx, &out_chunk, 64));
    if (!has) {
      break;
    }
    for (size_t r = 0; r < out_chunk.Size(); ++r) {
      rows.push_back(out_chunk.RowAt(r));
    }
  }

  std::ranges::sort(rows, [](const Row& a, const Row& b) {
    return a[0].AsInt64() < b[0].AsInt64();
  });
  ASSERT_EQ(rows.size(), 2U);
  EXPECT_EQ(rows[0][0].AsInt64(), 1);
  EXPECT_EQ(rows[0][1].AsInt64(), kDistinctVals);
  EXPECT_EQ(rows[0][2].AsInt64(), kDistinctVals * (kDistinctVals + 1) / 2);
  EXPECT_EQ(rows[1][0].AsInt64(), 2);
  EXPECT_EQ(rows[1][1].AsInt64(), 0);
  EXPECT_TRUE(rows[1][2].IsNull());
}

TEST(PipelineP3aTest, MultiDistinctFuseBitsetDrainAndMixedCollationSpill) {
  const auto ci = static_cast<uint8_t>(Collation::kCaseInsensitive);
  const auto bin = static_cast<uint8_t>(Collation::kBinary);

  // 1. Ungrouped: narrow-range bitset hit (a), narrow->wide drain fallback (b),
  //    case-insensitive string distinct (s_ci), plus non-distinct multiplicity.
  {
    const Schema in_schema(
        "t",
        {Column("a", ValueType::kInt64), Column("b", ValueType::kInt64),
         Column("s_ci", ValueType::kVarChar), Column("x", ValueType::kInt64)});
    const Schema out_schema(
        "out",
        {Column("ca", ValueType::kInt64), Column("cb", ValueType::kInt64),
         Column("cs", ValueType::kInt64), Column("cnt", ValueType::kInt64),
         Column("sx", ValueType::kInt64)});
    std::vector<Expression> aggs = {
        AggregateExpressionExp(AggregationType::kCount, ColumnValueExp("a"),
                               /*distinct=*/true),
        AggregateExpressionExp(AggregationType::kCount, ColumnValueExp("b"),
                               /*distinct=*/true),
        AggregateExpressionExp(AggregationType::kCount, ColumnValueExp("s_ci"),
                               /*distinct=*/true),
        AggregateExpressionExp(AggregationType::kCount, ColumnValueExp("*"),
                               /*distinct=*/false),
        AggregateExpressionExp(AggregationType::kSum, ColumnValueExp("x"),
                               /*distinct=*/false),
    };
    ASSIGN_OR_ASSERT_FAIL(
        QueryMemoryGrant, grant,
        QueryMemoryCoordinator::Global().AcquireGrant(32768, 0));
    PipelineContext ctx(nullptr, std::move(grant), 1);
    OocGroupAggSink sink(in_schema, {}, std::move(aggs), out_schema);
    ASSERT_SUCCESS(sink.Init(&ctx, 1));

    DataChunk chunk(in_schema, 1024);
    int64_t total_rows = 0;
    int64_t total_x = 0;
    for (int rep = 0; rep < 2; ++rep) {
      for (int64_t i = 0; i < 300; ++i) {
        const int64_t a = 50 + (i % 40);
        const int64_t b = (i == 299) ? int64_t{5000000} : (10 + (i % 25));
        const std::string s =
            (rep == 0 ? "Key_" : "key_") + std::to_string(i % 20);
        const int64_t x = 2;
        chunk.Append(Row({Value(a), Value(b),
                          Value(std::string(s)).WithCollation(ci), Value(x)}));
        ++total_rows;
        total_x += x;
      }
    }
    chunk.Append(
        Row({Value(), Value(int64_t{10}), Value(), Value(int64_t{5})}));
    ++total_rows;
    total_x += 5;

    ASSERT_SUCCESS(TestConsumeChunk(sink, &ctx, 0, chunk));
    ASSERT_SUCCESS(sink.OnSpillRequested(&ctx));
    ASSERT_SUCCESS(sink.Combine(&ctx));
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<PipelineSource>, out_src,
                          sink.Finalize(&ctx));
    ASSERT_SUCCESS(out_src->Open(&ctx));
    DataChunk out_chunk;
    ASSIGN_OR_ASSERT_FAIL(bool, has,
                          TestNextChunk(*out_src, &ctx, &out_chunk, 16));

    ASSERT_TRUE(has);
    ASSERT_EQ(out_chunk.Size(), 1U);
    const Row r = out_chunk.RowAt(0);
    EXPECT_EQ(r[0].AsInt64(), 40);
    EXPECT_EQ(r[1].AsInt64(), 26);  // 25 narrow + 5000000 after drain fallback
    EXPECT_EQ(r[2].AsInt64(), 20);
    EXPECT_EQ(r[3].AsInt64(), total_rows);
    EXPECT_EQ(r[4].AsInt64(), total_x);
  }

  // 2. Grouped: fused tagged sorter with mixed und:ci and binary VARCHAR
  //    distinct columns, NULLs, all-NULL group, and non-distinct multiplicity.
  {
    const Schema in_schema(
        "tg",
        {Column("g", ValueType::kInt64), Column("s_ci", ValueType::kVarChar),
         Column("s_bin", ValueType::kVarChar), Column("x", ValueType::kInt64)});
    const Schema out_schema(
        "og",
        {Column("g", ValueType::kInt64), Column("c_ci", ValueType::kInt64),
         Column("c_bin", ValueType::kInt64), Column("cnt", ValueType::kInt64),
         Column("sx", ValueType::kInt64)});
    std::vector<Expression> aggs = {
        AggregateExpressionExp(AggregationType::kCount, ColumnValueExp("s_ci"),
                               /*distinct=*/true),
        AggregateExpressionExp(AggregationType::kCount, ColumnValueExp("s_bin"),
                               /*distinct=*/true),
        AggregateExpressionExp(AggregationType::kCount, ColumnValueExp("*"),
                               /*distinct=*/false),
        AggregateExpressionExp(AggregationType::kSum, ColumnValueExp("x"),
                               /*distinct=*/false),
    };
    ASSIGN_OR_ASSERT_FAIL(
        QueryMemoryGrant, grant,
        QueryMemoryCoordinator::Global().AcquireGrant(16384, 0));
    PipelineContext ctx(nullptr, std::move(grant), 1);
    OocGroupAggSink sink(in_schema,
                         std::vector<Expression>{ColumnValueExp("g")},
                         std::move(aggs), out_schema);
    ASSERT_SUCCESS(sink.Init(&ctx, 1));

    DataChunk chunk(in_schema, 1024);
    for (int64_t i = 0; i < 300; ++i) {
      const std::string ci_s =
          (i % 2 == 0 ? "Ab_" : "ab_") + std::to_string(i % 15);
      const std::string bin_s =
          (i % 2 == 0 ? "Ab_" : "ab_") + std::to_string(i % 15);
      chunk.Append(Row(
          {Value(int64_t{1}), Value(std::string(ci_s)).WithCollation(ci),
           Value(std::string(bin_s)).WithCollation(bin), Value(int64_t{3})}));
    }
    chunk.Append(Row({Value(int64_t{2}), Value(), Value(), Value(int64_t{7})}));
    ASSERT_SUCCESS(TestConsumeChunk(sink, &ctx, 0, chunk));
    ASSERT_SUCCESS(sink.OnSpillRequested(&ctx));
    ASSERT_SUCCESS(sink.Combine(&ctx));
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<PipelineSource>, out_src,
                          sink.Finalize(&ctx));
    ASSERT_SUCCESS(out_src->Open(&ctx));
    std::vector<Row> rows;
    DataChunk out_chunk;
    while (true) {
      ASSIGN_OR_ASSERT_FAIL(bool, has,
                            TestNextChunk(*out_src, &ctx, &out_chunk, 64));
      if (!has) break;
      for (size_t r = 0; r < out_chunk.Size(); ++r) {
        rows.push_back(out_chunk.RowAt(r));
      }
      out_chunk.Reset();
    }

    std::ranges::sort(rows, [](const Row& a, const Row& b) {
      return a[0].AsInt64() < b[0].AsInt64();
    });
    ASSERT_EQ(rows.size(), 2U);
    EXPECT_EQ(rows[0][0].AsInt64(), 1);
    EXPECT_EQ(rows[0][1].AsInt64(), 15);
    EXPECT_EQ(rows[0][2].AsInt64(), 30);
    EXPECT_EQ(rows[0][3].AsInt64(), 300);
    EXPECT_EQ(rows[0][4].AsInt64(), 900);
    EXPECT_EQ(rows[1][0].AsInt64(), 2);
    EXPECT_EQ(rows[1][1].AsInt64(), 0);
    EXPECT_EQ(rows[1][2].AsInt64(), 0);
    EXPECT_EQ(rows[1][3].AsInt64(), 1);
    EXPECT_EQ(rows[1][4].AsInt64(), 7);
  }
}

TEST(PipelineP3aTest,
     OocGroupAggSinkSpilledDumpExplainReportsDeferredBeforeDrainAndCountAfter) {
  const Schema in_schema(
      "t", {Column("g", ValueType::kInt64), Column("v", ValueType::kInt64)});
  const Schema out_schema("out", {Column("g", ValueType::kInt64),
                                  Column("cnt", ValueType::kInt64)});
  std::vector<Expression> group_keys = {ColumnValueExp("g")};
  std::vector<Expression> aggs = {
      AggregateExpressionExp(AggregationType::kCount, Expression()),
  };
  ProcessMemoryBudget::Global().SetTestAlwaysSpill(true);
  const ScopeExit reset_spill(
      [] { ProcessMemoryBudget::Global().SetTestAlwaysSpill(false); });

  ASSIGN_OR_ASSERT_FAIL(
      QueryMemoryGrant, grant,
      QueryMemoryCoordinator::Global().AcquireGrant(1 << 20, 0));
  PipelineContext ctx(nullptr, std::move(grant), 1);
  OocGroupAggSink sink(in_schema, std::move(group_keys), std::move(aggs),
                       out_schema);
  ASSERT_SUCCESS(sink.Init(&ctx, 1));
  for (int rep = 0; rep < 3; ++rep) {
    DataChunk chunk;
    chunk.Initialize(in_schema, 500);
    for (int64_t i = 0; i < 500; ++i) {
      chunk.Append(Row({Value(i % 7), Value(i)}));
    }
    ASSERT_SUCCESS(TestConsumeChunk(sink, &ctx, 0, chunk));
  }

  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<PipelineSource>, out_src,
                        sink.Finalize(&ctx));
  std::ostringstream pre_drain;
  sink.DumpExplain(pre_drain, 0);

  EXPECT_NE(pre_drain.str().find("(groups=deferred, input_rows=1500)"),
            std::string::npos)
      << pre_drain.str();
  EXPECT_EQ(pre_drain.str().find("(groups=0,"), std::string::npos)
      << pre_drain.str();

  ASSERT_SUCCESS(out_src->Open(&ctx));
  size_t total_rows = 0;
  DataChunk out_chunk;
  while (true) {
    ASSIGN_OR_ASSERT_FAIL(bool, has,
                          TestNextChunk(*out_src, &ctx, &out_chunk, 64));
    if (!has) {
      break;
    }
    total_rows += out_chunk.Size();
  }
  EXPECT_EQ(total_rows, 7U);

  std::ostringstream post_drain;
  sink.DumpExplain(post_drain, 0);

  EXPECT_NE(post_drain.str().find("(groups=7, input_rows=1500)"),
            std::string::npos)
      << post_drain.str();
}

TEST(PipelineP3aTest, SinklessQueryTakesZeroGrantAndRunsWhenPoolExhausted) {
  auto db_or = Database::Create("p3a_sinkless_" + RandomString());
  ASSERT_TRUE(db_or.HasValue());
  auto db = db_or.MoveValue();
  Schema sc("t", {Column("a", ValueType::kInt64)});
  {
    TransactionContext ctx = db->BeginContext();
    ASSERT_TRUE(db->CreateTable(ctx, sc).HasValue());
    Table tbl = db->GetTable(ctx, "t").MoveValue();
    for (int64_t i = 0; i < 16; ++i) {
      ASSERT_TRUE(tbl.Insert(ctx.txn_, Row({Value(i)})).HasValue());
    }
    ASSERT_SUCCESS(ctx.txn_.PreCommit());
  }

  auto& budget = ProcessMemoryBudget::Global();
  budget.ResetForTest(size_t{4} << 20);
  const ScopeExit reset(RestoreProcessBudget);
  const size_t query_ceiling =
      budget.EffectivePoolMaxBytes(MemoryPoolKind::kQuery);
  ASSERT_GT(query_ceiling, 0U);
  // Exhaust the entire query pool so any grant-requiring query would queue.
  ASSERT_TRUE(budget.TryReserve(MemoryPoolKind::kQuery, query_ceiling));

  TransactionContext ctx = db->BeginContext();
  Table scan_tbl = db->GetTable(ctx, "t").MoveValue();
  Plan scan_plan = std::make_shared<FullScanPlan>(
      scan_tbl, TableStatistics(scan_tbl.GetSchema()));
  ASSIGN_OR_ASSERT_FAIL(PipelineGraph, graph,
                        PipelineLowering::Lower(scan_plan, ctx));

  EXPECT_EQ(graph.estimated_grant_bytes, 0U);
  EXPECT_EQ(graph.min_grant_bytes, 0U);

  PipelineExecutor exec(&ctx, std::move(graph));
  DataChunk chunk;
  size_t total_rows = 0;
  while (exec.NextBatch(&chunk) > 0) {
    total_rows += chunk.Size();
  }
  EXPECT_EQ(exec.GetStatus(), Status::kSuccess);
  EXPECT_EQ(total_rows, 16U);

  budget.Release(MemoryPoolKind::kQuery, query_ceiling);
}

TEST(PipelineP3aTest, ParallelBlockingSinksMatchSerialInMemoryAndSpill) {
  auto make_rows = [](size_t count) {
    std::vector<Row> rows;
    rows.reserve(count);
    for (size_t i = 0; i < count; ++i) {
      const auto k = static_cast<int64_t>((i * 37 + 13) % 97);
      const auto v = static_cast<int64_t>(i % 500);
      rows.emplace_back(std::vector<Value>{
          Value(k), Value(v), Value("s_" + std::to_string(k % 19))});
    }
    return rows;
  };
  auto make_chunks = [&](size_t total_rows, size_t batch_size) {
    const std::vector<Row> all = make_rows(total_rows);
    std::vector<DataChunk> chunks;
    for (size_t i = 0; i < all.size(); i += batch_size) {
      DataChunk c;
      const size_t end = std::min(all.size(), i + batch_size);
      for (size_t j = i; j < end; ++j) {
        c.Append(all[j]);
      }
      chunks.push_back(std::move(c));
    }
    return chunks;
  };
  auto canonical_rows = [](const std::vector<Row>& rows) {
    std::vector<std::string> out;
    out.reserve(rows.size());
    for (const Row& r : rows) {
      out.push_back(r.ToString());
    }
    std::sort(out.begin(), out.end());
    return out;
  };

  const Schema schema(
      "t", {Column("k", ValueType::kInt64), Column("v", ValueType::kInt64),
            Column("s", ValueType::kVarChar)});

  const ScopeExit reset_spill(
      [] { ProcessMemoryBudget::Global().SetTestAlwaysSpill(false); });

  for (const bool force_spill : {false, true}) {
    ProcessMemoryBudget::Global().SetTestAlwaysSpill(force_spill);

    // 1. OocSortSink (with FilterOp + ProjectOp)
    auto run_sort = [&](size_t requested_dop, size_t* seen_workers,
                        size_t* seen_dop) {
      auto src = MakeTestTileSource(make_chunks(2400, 64), "SortInput");
      Expression pred = BinaryExpressionExp(
          ColumnValueExp("v"), BinaryOperation::kGreaterThanEquals,
          ConstantValueExp(Value(int64_t{50})));
      auto filter = std::make_shared<FilterOp>(pred, schema);
      EXPECT_TRUE(filter->IsParallelSafe());
      std::vector<NamedExpression> proj_exprs;
      proj_exprs.emplace_back("k", ColumnValueExp("k"));
      proj_exprs.emplace_back("v", ColumnValueExp("v"));
      auto project = std::make_shared<ProjectOp>(std::move(proj_exprs), schema);
      EXPECT_TRUE(project->IsParallelSafe());

      Schema proj_schema("p", {Column("k", ValueType::kInt64),
                               Column("v", ValueType::kInt64)});
      auto sink = std::make_shared<OocSortSink>(
          std::vector<OocSortSink::KeySpec>{
              OocSortSink::KeySpec{.expression = ColumnValueExp("k"),
                                   .ascending = true},
              OocSortSink::KeySpec{.expression = ColumnValueExp("v"),
                                   .ascending = false}},
          proj_schema, std::nullopt, 0, "ParallelSort");
      EXPECT_TRUE(sink->SupportsParallelConsume());

      PipelineGraph g;
      g.output_schema = proj_schema;
      g.requested_dop = requested_dop;
      g.estimated_grant_bytes = size_t{16} << 20;
      g.min_grant_bytes = size_t{1} << 20;
      g.stages.push_back(PipelineStage{.id = 0,
                                       .name = "SortStage",
                                       .source = src,
                                       .operators = {filter, project},
                                       .sink = sink,
                                       .output_binding = nullptr});

      PipelineExecutor exec(nullptr, std::move(g));
      std::vector<Row> out = DrainExecutor(&exec);
      EXPECT_EQ(exec.GetStatus(), Status::kSuccess);
      *seen_workers = sink->WorkerCount();
      *seen_dop = exec.Metrics().effective_dop;
      return out;
    };

    size_t sort_w1 = 0, sort_d1 = 0, sort_w4 = 0, sort_d4 = 0;
    const std::vector<Row> sort_serial = run_sort(1, &sort_w1, &sort_d1);
    const std::vector<Row> sort_parallel = run_sort(4, &sort_w4, &sort_d4);
    EXPECT_EQ(sort_w1, 1U);
    EXPECT_EQ(sort_d1, 1U);
    EXPECT_GE(sort_w4, 2U);
    EXPECT_GE(sort_d4, 2U);
    ASSERT_EQ(sort_serial.size(), sort_parallel.size());
    for (size_t i = 0; i < sort_serial.size(); ++i) {
      EXPECT_EQ(sort_serial[i].ToString(), sort_parallel[i].ToString())
          << "force_spill=" << force_spill << " idx=" << i;
    }

    // 2. OocDistinctSink
    auto run_distinct = [&](size_t requested_dop, size_t* seen_workers,
                            size_t* seen_dop) {
      auto src = MakeTestTileSource(make_chunks(2400, 64), "DistinctInput");
      auto sink = std::make_shared<OocDistinctSink>(
          schema, std::vector<slot_t>{0, 2}, "ParallelDistinct");
      EXPECT_TRUE(sink->SupportsParallelConsume());

      PipelineGraph g;
      g.output_schema = schema;
      g.requested_dop = requested_dop;
      g.estimated_grant_bytes = size_t{16} << 20;
      g.min_grant_bytes = size_t{1} << 20;
      g.stages.push_back(PipelineStage{.id = 0,
                                       .name = "DistinctStage",
                                       .source = src,
                                       .operators = {},
                                       .sink = sink,
                                       .output_binding = nullptr});

      PipelineExecutor exec(nullptr, std::move(g));
      std::vector<Row> out = DrainExecutor(&exec);
      EXPECT_EQ(exec.GetStatus(), Status::kSuccess);
      *seen_workers = sink->WorkerCount();
      *seen_dop = exec.Metrics().effective_dop;
      return out;
    };

    size_t dist_w1 = 0, dist_d1 = 0, dist_w4 = 0, dist_d4 = 0;
    const std::vector<Row> dist_serial = run_distinct(1, &dist_w1, &dist_d1);
    const std::vector<Row> dist_parallel = run_distinct(4, &dist_w4, &dist_d4);
    EXPECT_GE(dist_w4, 2U);
    EXPECT_GE(dist_d4, 2U);
    // Distinct keys (k, s) must match 1-to-1 regardless of worker order.
    auto extract_ks = [](const std::vector<Row>& rows) {
      std::vector<std::string> out;
      out.reserve(rows.size());
      for (const Row& r : rows) {
        out.push_back(r[0].AsString() + "|" + r[2].AsString());
      }
      std::sort(out.begin(), out.end());
      return out;
    };
    EXPECT_EQ(extract_ks(dist_serial), extract_ks(dist_parallel))
        << "force_spill=" << force_spill;

    // 3. OocGroupAggSink
    auto run_group_agg = [&](size_t requested_dop, size_t* seen_workers,
                             size_t* seen_dop) {
      auto src = MakeTestTileSource(make_chunks(2400, 64), "GroupAggInput");
      Schema out_schema("g", {Column("k", ValueType::kInt64),
                              Column("cnt", ValueType::kInt64),
                              Column("sum_v", ValueType::kInt64)});
      auto sink = std::make_shared<OocGroupAggSink>(
          schema, std::vector<Expression>{ColumnValueExp("k")},
          std::vector<Expression>{
              AggregateExpressionExp(AggregationType::kCount,
                                     ColumnValueExp("*")),
              AggregateExpressionExp(AggregationType::kSum,
                                     ColumnValueExp("v"))},
          out_schema, "ParallelGroupAgg");
      EXPECT_TRUE(sink->SupportsParallelConsume());

      PipelineGraph g;
      g.output_schema = out_schema;
      g.requested_dop = requested_dop;
      g.estimated_grant_bytes = size_t{16} << 20;
      g.min_grant_bytes = size_t{1} << 20;
      g.stages.push_back(PipelineStage{.id = 0,
                                       .name = "GroupAggStage",
                                       .source = src,
                                       .operators = {},
                                       .sink = sink,
                                       .output_binding = nullptr});

      PipelineExecutor exec(nullptr, std::move(g));
      std::vector<Row> out = DrainExecutor(&exec);
      EXPECT_EQ(exec.GetStatus(), Status::kSuccess);
      *seen_workers = sink->WorkerCount();
      *seen_dop = exec.Metrics().effective_dop;
      return out;
    };

    size_t agg_w1 = 0, agg_d1 = 0, agg_w4 = 0, agg_d4 = 0;
    const std::vector<Row> agg_serial = run_group_agg(1, &agg_w1, &agg_d1);
    const std::vector<Row> agg_parallel = run_group_agg(4, &agg_w4, &agg_d4);
    EXPECT_GE(agg_w4, 2U);
    EXPECT_GE(agg_d4, 2U);
    EXPECT_EQ(canonical_rows(agg_serial), canonical_rows(agg_parallel))
        << "force_spill=" << force_spill;

    // 4. OocHashBuildSink + OocAdaptiveHashProbeSource
    auto run_hash_join = [&](size_t requested_dop, size_t* seen_workers,
                             size_t* seen_dop) {
      Schema left_s("l", {Column("lk", ValueType::kInt64),
                          Column("lv", ValueType::kInt64)});
      Schema right_s("r", {Column("rk", ValueType::kInt64),
                           Column("rv", ValueType::kInt64)});
      std::vector<DataChunk> build_chunks;
      for (int64_t base = 0; base < 1600; base += 64) {
        DataChunk c;
        for (int64_t i = base; i < base + 64; ++i) {
          c.Append(Row({Value(i % 200), Value(i)}));
        }
        build_chunks.push_back(std::move(c));
      }
      std::vector<DataChunk> probe_chunks;
      for (int64_t base = 0; base < 400; base += 64) {
        DataChunk c;
        for (int64_t i = base; i < std::min<int64_t>(400, base + 64); ++i) {
          c.Append(Row({Value(i % 250), Value(i * 10)}));
        }
        probe_chunks.push_back(std::move(c));
      }

      OocHashJoinSpec spec;
      spec.left_cols = {0};
      spec.right_cols = {0};
      spec.left_schema = left_s;
      spec.right_schema = right_s;
      spec.kind = JoinKind::kInner;
      spec.build_left = false;
      spec.dynamic_filter = true;

      auto jctx = std::make_shared<OocHashJoinContext>(std::move(spec));
      auto build_sink = std::make_shared<OocHashBuildSink>(jctx, "Build");
      EXPECT_TRUE(build_sink->SupportsParallelConsume());
      auto build_src =
          MakeTestTileSource(std::move(build_chunks), "BuildInput");
      auto probe_src =
          MakeTestTileSource(std::move(probe_chunks), "ProbeInput");
      auto join_src = std::make_shared<OocAdaptiveHashProbeSource>(
          jctx, probe_src, std::vector<std::shared_ptr<PipelineOperator>>{},
          "HashJoin");

      PipelineGraph g;
      g.output_schema = Schema(
          "j",
          {Column("lk", ValueType::kInt64), Column("lv", ValueType::kInt64),
           Column("rk", ValueType::kInt64), Column("rv", ValueType::kInt64)});
      g.requested_dop = requested_dop;
      g.estimated_grant_bytes = size_t{16} << 20;
      g.min_grant_bytes = size_t{1} << 20;
      g.stages.push_back(PipelineStage{.id = 0,
                                       .name = "HashBuild",
                                       .source = build_src,
                                       .operators = {},
                                       .sink = build_sink,
                                       .output_binding = nullptr});
      g.stages.push_back(PipelineStage{.id = 1,
                                       .name = "HashProbe",
                                       .source = join_src,
                                       .operators = {},
                                       .sink = nullptr,
                                       .output_binding = nullptr});

      PipelineExecutor exec(nullptr, std::move(g));
      std::vector<Row> out = DrainExecutor(&exec);
      EXPECT_EQ(exec.GetStatus(), Status::kSuccess);
      *seen_workers = build_sink->WorkerCount();
      *seen_dop = exec.Metrics().effective_dop;
      return out;
    };

    size_t hj_w1 = 0, hj_d1 = 0, hj_w4 = 0, hj_d4 = 0;
    const std::vector<Row> hj_serial = run_hash_join(1, &hj_w1, &hj_d1);
    const std::vector<Row> hj_parallel = run_hash_join(4, &hj_w4, &hj_d4);
    EXPECT_GE(hj_w4, 2U);
    EXPECT_GE(hj_d4, 2U);
    EXPECT_EQ(canonical_rows(hj_serial), canonical_rows(hj_parallel))
        << "force_spill=" << force_spill;
  }
}

TEST(PipelineP3aTest, ParallelBlockingStageStaysSerialForDistinctOnAndLimitOp) {
  const Schema schema(
      "t", {Column("k", ValueType::kInt64), Column("v", ValueType::kInt64)});
  auto make_chunks = []() {
    std::vector<DataChunk> chunks;
    for (int64_t b = 0; b < 512; b += 64) {
      DataChunk c;
      for (int64_t i = b; i < b + 64; ++i) {
        c.Append(Row({Value(i % 10), Value(i)}));
      }
      chunks.push_back(std::move(c));
    }
    return chunks;
  };

  // DISTINCT ON depends on input order -> must stay at dop=1.
  {
    auto src = MakeTestTileSource(make_chunks(), "Input");
    auto sink = std::make_shared<OocDistinctSink>(
        schema, std::vector<slot_t>{}, "DistinctOn",
        std::vector<Expression>{ColumnValueExp("k")});
    EXPECT_FALSE(sink->SupportsParallelConsume());

    PipelineGraph g;
    g.output_schema = schema;
    g.requested_dop = 4;
    g.estimated_grant_bytes = size_t{16} << 20;
    g.min_grant_bytes = size_t{1} << 20;
    g.stages.push_back(PipelineStage{.id = 0,
                                     .name = "DistinctOnStage",
                                     .source = src,
                                     .operators = {},
                                     .sink = sink,
                                     .output_binding = nullptr});

    PipelineExecutor exec(nullptr, std::move(g));
    const std::vector<Row> out = DrainExecutor(&exec);
    ASSERT_EQ(exec.GetStatus(), Status::kSuccess);
    EXPECT_EQ(out.size(), 10U);
    EXPECT_EQ(sink->WorkerCount(), 1U);
    EXPECT_EQ(exec.Metrics().effective_dop, 1U);
  }

  // Stateful LimitOp in stage operators -> must stay at dop=1 even with a
  // parallel-capable OocSortSink.
  {
    auto src = MakeTestTileSource(make_chunks(), "Input");
    auto limit_op = std::make_shared<LimitOp>(25, 5, true);
    EXPECT_FALSE(limit_op->IsParallelSafe());
    auto sink = std::make_shared<OocSortSink>(
        std::vector<OocSortSink::KeySpec>{OocSortSink::KeySpec{
            .expression = ColumnValueExp("v"), .ascending = true}},
        schema, std::nullopt, 0, "SortAfterLimit");
    EXPECT_TRUE(sink->SupportsParallelConsume());

    PipelineGraph g;
    g.output_schema = schema;
    g.requested_dop = 4;
    g.estimated_grant_bytes = size_t{16} << 20;
    g.min_grant_bytes = size_t{1} << 20;
    g.stages.push_back(PipelineStage{.id = 0,
                                     .name = "LimitSortStage",
                                     .source = src,
                                     .operators = {limit_op},
                                     .sink = sink,
                                     .output_binding = nullptr});

    PipelineExecutor exec(nullptr, std::move(g));
    const std::vector<Row> out = DrainExecutor(&exec);
    ASSERT_EQ(exec.GetStatus(), Status::kSuccess);
    ASSERT_EQ(out.size(), 25U);
    EXPECT_EQ(out.front()[1].AsInt64(), 5);
    EXPECT_EQ(out.back()[1].AsInt64(), 29);
    EXPECT_EQ(sink->WorkerCount(), 1U);
    EXPECT_EQ(exec.Metrics().effective_dop, 1U);
  }
}

TEST(PipelineP3aTest, CaptureExplainDefaultsFalseInPipelineLoweringOptions) {
  const Schema schema("v", {Column("a", ValueType::kInt64)});
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create("p3a_cap_explain_" + RandomString()));
  auto ctx = db->BeginReadOnlyContext();
  auto values =
      std::make_shared<ValuesPlan>(schema, std::vector<Row>{Row({Value(1)})});

  ASSIGN_OR_ASSERT_FAIL(PipelineGraph, default_graph,
                        PipelineLowering::Lower(values, ctx));
  PipelineLoweringOptions enabled_opts;
  enabled_opts.capture_explain = true;
  ASSIGN_OR_ASSERT_FAIL(PipelineGraph, enabled_graph,
                        PipelineLowering::Lower(values, ctx, enabled_opts));

  EXPECT_FALSE(default_graph.capture_explain);
  EXPECT_TRUE(enabled_graph.capture_explain);
  EXPECT_EQ(ctx.Abort(), Status::kSuccess);
  db->DeleteAll();
}

TEST(PipelineP3aTest, FusedColumnarFilterAggSupportsAvgDoubleDateAndOverflow) {
  const Schema schema(
      "t",
      {Column("k", ValueType::kInt64), Column("d", ValueType::kDate),
       Column("f", ValueType::kDouble), Column("flag", ValueType::kInt64)});
  ASSIGN_OR_ASSERT_FAIL(
      std::unique_ptr<Database>, db,
      Database::Create("p3a_col_fused_agg_" + RandomString()));
  const ScopeExit cleanup([&] { db->DeleteAll(); });
  auto ctx = db->BeginReadOnlyContext();
  std::vector<Row> rows;
  rows.emplace_back(std::vector<Value>{Value(int64_t{10}),
                                       Value::DateFromDays(100), Value(1.5),
                                       Value(int64_t{1})});
  rows.emplace_back(std::vector<Value>{Value(int64_t{20}),
                                       Value::DateFromDays(200), Value(2.5),
                                       Value(int64_t{1})});
  rows.emplace_back(std::vector<Value>{Value(int64_t{999}),
                                       Value::DateFromDays(50), Value(100.0),
                                       Value(int64_t{0})});
  rows.emplace_back(
      std::vector<Value>{Value(), Value(), Value(), Value(int64_t{1})});

  auto values = std::make_shared<ValuesPlan>(schema, std::move(rows));
  auto sel = std::make_shared<SelectionPlan>(
      values,
      BinaryExpressionExp(ColumnValueExp("flag"), BinaryOperation::kGreaterThan,
                          ConstantValueExp(Value(int64_t{0}))),
      values->GetStats());
  auto agg = std::make_shared<AggregationPlan>(
      sel, std::vector<NamedExpression>{
               {"avg_k", AggregateExpressionExp(
                             AggregationType::kAvg,
                             CastExpressionExp(ColumnValueExp("k"), "DOUBLE"))},
               {"sum_f", AggregateExpressionExp(AggregationType::kSum,
                                                ColumnValueExp("f"))},
               {"min_d", AggregateExpressionExp(AggregationType::kMin,
                                                ColumnValueExp("d"))},
               {"cnt", AggregateExpressionExp(AggregationType::kCount,
                                              ColumnValueExp("*"))}});
  PipelineLoweringOptions opts;
  opts.capture_explain = true;
  opts.requested_dop = 4;
  opts.subquery_executor = [](TransactionContext&, const SelectStatement&,
                              const relational_detail::Scope*)
      -> StatusOr<relational_detail::Relation> {
    return StatusError(StatusCode::kNotImplemented, "sentinel");
  };

  ASSIGN_OR_ASSERT_FAIL(PipelineGraph, graph,
                        PipelineLowering::Lower(agg, ctx, opts));
  ASSERT_TRUE(static_cast<bool>(graph.subquery_executor));
  ASSERT_FALSE(graph.stages.empty());
  EXPECT_NE(dynamic_cast<OocGroupAggSink*>(graph.stages.front().sink.get()),
            nullptr);
  PipelineExecutor exec(&ctx, std::move(graph));
  const std::vector<Row> res = DrainExecutor(&exec);

  ASSERT_EQ(exec.GetStatus(), Status::kSuccess);
  ASSERT_EQ(res.size(), 1U);
  EXPECT_DOUBLE_EQ(res[0][0].AsDouble(), 15.0);
  EXPECT_DOUBLE_EQ(res[0][1].AsDouble(), 4.0);
  EXPECT_EQ(res[0][2], Value::DateFromDays(100));
  EXPECT_EQ(res[0][3].AsInt64(), 3);
  std::ostringstream explain;
  exec.Dump(explain, 0);
  EXPECT_NE(explain.str().find("Aggregate strategy="), std::string::npos)
      << explain.str();

  std::vector<Row> overflow_rows;
  overflow_rows.emplace_back(std::vector<Value>{Value(int64_t{INT64_MAX}),
                                                Value::DateFromDays(1),
                                                Value(1.0), Value(int64_t{1})});
  overflow_rows.emplace_back(std::vector<Value>{Value(int64_t{1}),
                                                Value::DateFromDays(2),
                                                Value(1.0), Value(int64_t{1})});
  auto ov_values =
      std::make_shared<ValuesPlan>(schema, std::move(overflow_rows));
  auto ov_agg = std::make_shared<AggregationPlan>(
      ov_values, std::vector<NamedExpression>{
                     {"sum_k", AggregateExpressionExp(AggregationType::kSum,
                                                      ColumnValueExp("k"))},
                     {"min_d", AggregateExpressionExp(AggregationType::kMin,
                                                      ColumnValueExp("d"))}});
  ASSIGN_OR_ASSERT_FAIL(Executor, ov_exec,
                        PipelineLowering::LowerToExecutor(ov_agg, ctx));
  (void)DrainExecutor(ov_exec.get());
  EXPECT_EQ(ov_exec->GetStatus(), StatusCode::kIsInfinity);
  EXPECT_EQ(ctx.Abort(), Status::kSuccess);
}

TEST(PipelineP3aTest, OversizedKeyDoesNotReplaySpilledPrefix) {
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create("key_replay_" + RandomString()));
  auto ro = db->BeginReadOnlyContext();
  auto& memory = ProcessMemoryBudget::Global();
  const bool previous = memory.AlwaysSpillEnabled();
  const ScopeExit restore([&] { memory.SetTestAlwaysSpill(previous); });
  memory.SetTestAlwaysSpill(true);
  const Schema in(
      "v", {Column("k", ValueType::kVarChar), Column("x", ValueType::kDouble)});
  const Schema out(
      "o", {Column("k", ValueType::kVarChar), Column("s", ValueType::kDouble)});
  DataChunk batch(in, 2);
  batch.Append(Row({Value("first"), Value(1.5)}));
  batch.Append(Row({Value(std::string(1U << 23, 'z')), Value(2.0)}));
  PipelineContext ctx(&ro, QueryMemoryGrant(), 1);
  OocGroupAggSink sink(in, std::vector<Expression>{ColumnValueExp("k")},
                       std::vector<Expression>{AggregateExpressionExp(
                           AggregationType::kSum, ColumnValueExp("x"))},
                       out);

  ASSERT_SUCCESS(sink.Init(&ctx, 1));
  ASSERT_SUCCESS(TestConsumeChunk(sink, &ctx, 0, batch));
  ASSERT_SUCCESS(sink.Combine(&ctx));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<PipelineSource>, result,
                        sink.Finalize(&ctx));
  ASSERT_SUCCESS(result->Open(&ctx));

  size_t count = 0;
  for (;;) {
    DataChunk rows;
    ASSIGN_OR_ASSERT_FAIL(bool, more, TestNextChunk(*result, &ctx, &rows));
    if (!more) break;
    for (size_t i = 0; i < rows.Size(); ++i) {
      const auto row = rows.RowAt(i);
      EXPECT_EQ(row[1], row[0] == Value("first") ? Value(1.5) : Value(2.0));
      ++count;
    }
  }
  EXPECT_EQ(count, 2U);
}

TEST(PipelineP3aTest, GrantUsesPhysicalStatesAndBoundsLocalGroups) {
  const Schema in(
      "v", {Column("k", ValueType::kInt64), Column("x", ValueType::kDouble),
            Column("y", ValueType::kDouble)});
  const Schema out(
      "o", {Column("k", ValueType::kInt64), Column("avg", ValueType::kDouble),
            Column("s", ValueType::kDouble)});
  auto estimate = [&](const char* col, size_t groups, size_t rows,
                      size_t workers) {
    OocGroupAggSink sink(
        in, std::vector<Expression>{ColumnValueExp("k")},
        std::vector<Expression>{
            AggregateExpressionExp(AggregationType::kAvg, ColumnValueExp("x")),
            AggregateExpressionExp(AggregationType::kSum, ColumnValueExp(col))},
        out);
    sink.SetGroupEstimate(groups, rows);
    return sink.PreferredGrantBytes(workers);
  };

  const size_t shared = estimate("x", 500, 1000, 2);

  EXPECT_LT(shared, estimate("y", 500, 1000, 2));
  EXPECT_GT(shared, estimate("x", 500, 1000, 1));
  // A worker never holds more groups than its 500 input rows.
  EXPECT_LT(shared, estimate("x", 5000, 1000, 2));
  EXPECT_LT(estimate("x", 5000, 1000, 2),
            estimate("x", size_t{1} << 40, 1000, 2));
  EXPECT_EQ(estimate("x", size_t{1} << 40, 1000, 2),
            estimate("x", size_t{1} << 41, 1000, 2));
  EXPECT_EQ(estimate("x", SIZE_MAX, SIZE_MAX, 2), SIZE_MAX);

  // Above the 4096-group parallel radix merge threshold, multi-worker
  // PreferredGrantBytes reserves headroom for output chunks and a full
  // min(workers, num_parts) merge wave (MA-9). Every worker sees all 8000
  // keys of its 80000 rows here.
  const size_t one_w = estimate("x", 8000, 160000, 1);
  const size_t two_w = estimate("x", 8000, 160000, 2);
  const size_t four_w = estimate("x", 8000, 320000, 4);
  EXPECT_GT(two_w, 2 * one_w);
  EXPECT_GT(four_w, 2 * two_w);
}

TEST(PipelineP3aTest, ExpectedWorkerGroupsModelsKeyRepeats) {
  constexpr size_t kTenM = 10'000'000;
  const size_t low_dup = OocGroupAggSink::ExpectedWorkerGroups(kTenM, kTenM, 8);
  const size_t high_dup = OocGroupAggSink::ExpectedWorkerGroups(1000, kTenM, 8);
  const size_t matched =
      OocGroupAggSink::ExpectedWorkerGroups(1'250'000, kTenM, 8);
  const size_t unknown_rows = OocGroupAggSink::ExpectedWorkerGroups(4096, 0, 8);
  const size_t no_domain = OocGroupAggSink::ExpectedWorkerGroups(0, kTenM, 8);
  const size_t one_key = OocGroupAggSink::ExpectedWorkerGroups(1, kTenM, 8);
  const size_t one_row = OocGroupAggSink::ExpectedWorkerGroups(kTenM, 1, 8);
  const size_t huge =
      OocGroupAggSink::ExpectedWorkerGroups(SIZE_MAX, SIZE_MAX, 8);
  const size_t huge_domain =
      OocGroupAggSink::ExpectedWorkerGroups(SIZE_MAX, 1000, 2);

  // D >> R_w: about one group per row, so all 8 workers together hold ~R
  // (1 - e^-0.125 = 94% of R), not 8 * D.
  EXPECT_LE(8 * low_dup, kTenM);
  EXPECT_GE(8 * low_dup, kTenM * 93 / 100);
  // R_w >> D: every worker holds the whole domain (8 * D in total).
  EXPECT_EQ(high_dup, 1000U);
  // R_w == D: a uniform draw repeats keys, 1 - 1/e = 63% of min(D, R_w).
  EXPECT_GE(matched, 1'250'000U * 63 / 100);
  EXPECT_LE(matched, 1'250'000U * 64 / 100);
  EXPECT_EQ(unknown_rows, 4096U);
  EXPECT_EQ(no_domain, 0U);
  EXPECT_EQ(one_key, 1U);
  EXPECT_EQ(one_row, 1U);
  EXPECT_GT(huge, 0U);
  EXPECT_LE(huge, SIZE_MAX / 8 + 1);
  EXPECT_EQ(huge_domain, 500U);
}

TEST(PipelineP3aTest, GrantModelsWorkerKeyRepeats) {
  const Schema in(
      "v", {Column("k", ValueType::kInt64), Column("x", ValueType::kInt64)});
  const Schema out(
      "o", {Column("k", ValueType::kInt64), Column("s", ValueType::kInt64)});
  auto estimate = [&](size_t groups, size_t rows, size_t workers) {
    OocGroupAggSink sink(in, std::vector<Expression>{ColumnValueExp("k")},
                         std::vector<Expression>{AggregateExpressionExp(
                             AggregationType::kSum, ColumnValueExp("x"))},
                         out);
    sink.SetGroupEstimate(groups, rows);
    return sink.PreferredGrantBytes(workers);
  };

  const size_t matched = estimate(1'250'000, 10'000'000, 8);
  const size_t saturated = estimate(1'250'000, size_t{1} << 40, 8);
  const size_t low_dup = estimate(10'000'000, 10'000'000, 8);
  const size_t all_distinct = estimate(size_t{1} << 40, 10'000'000, 8);
  const size_t high_dup = estimate(1000, 10'000'000, 8);
  const size_t high_dup_one = estimate(1000, 10'000'000, 1);

  // Workers whose 1.25M rows draw from 1.25M keys hold ~63% of them, so the
  // request sits well below the every-worker-holds-the-domain bound.
  EXPECT_LT(matched, saturated * 4 / 5);
  // 10M rows over 10M keys hold fewer groups than 10M all-distinct rows,
  // never 8 tables of 10M groups.
  EXPECT_LT(low_dup, all_distinct);
  EXPECT_GT(low_dup, all_distinct * 3 / 4);
  // A tiny domain stays one full table per worker.
  EXPECT_GT(high_dup, 4 * high_dup_one);
  EXPECT_LT(high_dup, saturated);
  EXPECT_EQ(estimate(0, 10'000'000, 8), 0U);
  // SetGroupEstimate ignores an estimate without input rows.
  EXPECT_EQ(estimate(4096, 0, 8), 0U);
  EXPECT_EQ(estimate(SIZE_MAX, SIZE_MAX, 8), SIZE_MAX);
}

TEST(PipelineP3aTest, SpillMergesSharedAndDemotedPartialLayouts) {
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create("mixed_partial_" + RandomString()));
  auto ro = db->BeginReadOnlyContext();
  const Schema in(
      "v", {Column("k", ValueType::kInt64), Column("x", ValueType::kInt64)});
  const Schema out(
      "o", {Column("k", ValueType::kInt64), Column("s", ValueType::kInt64),
            Column("a", ValueType::kDouble), Column("n", ValueType::kInt64)});
  const auto key = BinaryExpressionExp(
      ColumnValueExp("k"), BinaryOperation::kAdd, ConstantValueExp(Value(1)));
  const auto x = ColumnValueExp("x");
  PipelineContext ctx(&ro, QueryMemoryGrant(), 1);
  OocGroupAggSink sink(in, std::vector<Expression>{key},
                       std::vector<Expression>{
                           AggregateExpressionExp(AggregationType::kSum, x),
                           AggregateExpressionExp(AggregationType::kAvg, x),
                           AggregateExpressionExp(AggregationType::kCount, x)},
                       out);
  DataChunk batch(in);
  batch.Append(Row({Value(7), Value(2)}));
  batch.Append(Row({Value(7), Value(5)}));
  batch.Append(Row({Value(7), Value()}));

  ASSERT_SUCCESS(sink.Init(&ctx, 1));
  ASSERT_SUCCESS(TestConsumeChunk(sink, &ctx, 0, batch));
  ASSERT_SUCCESS(sink.OnSpillRequested(&ctx));
  // A computed group key with a selection demotes the second batch.
  batch.SetSelection(std::vector<uint32_t>{1, 1, 2});
  ASSERT_SUCCESS(TestConsumeChunk(sink, &ctx, 0, batch));
  ASSERT_SUCCESS(sink.OnSpillRequested(&ctx));
  ASSERT_SUCCESS(sink.Combine(&ctx));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<PipelineSource>, result,
                        sink.Finalize(&ctx));
  EXPECT_EQ(result->Describe().find("restore_states="), std::string::npos);
  ASSERT_SUCCESS(result->Open(&ctx));
  DataChunk rows;
  ASSIGN_OR_ASSERT_FAIL(bool, got, TestNextChunk(*result, &ctx, &rows));

  ASSERT_TRUE(got);
  ASSERT_EQ(rows.Size(), 1U);
  EXPECT_EQ(rows.RowAt(0), Row({Value(8), Value(17), Value(4.25), Value(4)}));
  ASSIGN_OR_ASSERT_FAIL(bool, more, TestNextChunk(*result, &ctx, &rows));
  EXPECT_FALSE(more);
}

TEST(PipelineP3aTest, SharedStateRestoresAcrossSkewSortRuns) {
  OpBudgetOverrideGuard guard(64ULL << 10);
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create("skew_states_" + RandomString()));
  auto ro = db->BeginReadOnlyContext();
  const Schema in(
      "v", {Column("k", ValueType::kVarChar), Column("x", ValueType::kInt64)});
  const Schema out(
      "o", {Column("k", ValueType::kVarChar), Column("a", ValueType::kDouble),
            Column("c", ValueType::kInt64), Column("s", ValueType::kInt64)});
  PipelineContext ctx(&ro, QueryMemoryGrant(), 1);
  OocQueryScope scope(&ctx.ooc_metrics, &ctx.grant);
  const auto x = ColumnValueExp("x");
  OocGroupAggSink sink(in, std::vector<Expression>{ColumnValueExp("k")},
                       std::vector<Expression>{
                           AggregateExpressionExp(AggregationType::kAvg, x),
                           AggregateExpressionExp(AggregationType::kCount, x),
                           AggregateExpressionExp(AggregationType::kSum, x)},
                       out);
  const Value key(std::string(4096, 'k'));
  DataChunk batch(in);
  batch.Append(Row({key, Value(INT64_MAX)}));
  batch.Append(Row({key, Value(3)}));
  batch.Append(Row({key, Value(-INT64_MAX)}));
  batch.Append(Row({key, Value()}));

  ASSERT_SUCCESS(sink.Init(&ctx, 1));
  for (int i = 0; i < 40; ++i) {
    ASSERT_SUCCESS(TestConsumeChunk(sink, &ctx, 0, batch));
    ASSERT_SUCCESS(sink.OnSpillRequested(&ctx));
  }
  ASSERT_SUCCESS(sink.Combine(&ctx));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<PipelineSource>, result,
                        sink.Finalize(&ctx));
  ASSERT_SUCCESS(result->Open(&ctx));
  DataChunk rows;
  ASSIGN_OR_ASSERT_FAIL(bool, got, TestNextChunk(*result, &ctx, &rows));

  EXPECT_GT(ctx.ooc_metrics.skew_fallbacks.load(), 0U);
  EXPECT_NE(result->Describe().find("restore_states=2/3"), std::string::npos);
  ASSERT_TRUE(got);
  ASSERT_EQ(rows.Size(), 1U);
  EXPECT_EQ(rows.RowAt(0), Row({key, Value(1.0), Value(120), Value(120)}));
  ASSIGN_OR_ASSERT_FAIL(bool, more, TestNextChunk(*result, &ctx, &rows));
  EXPECT_FALSE(more);
}

TEST(PipelineP3aTest, IntegerSumAndAverageShareOnlyTheTransition) {
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create("int_share_" + RandomString()));
  auto ro = db->BeginReadOnlyContext();
  auto& memory = ProcessMemoryBudget::Global();
  const bool previous = memory.AlwaysSpillEnabled();
  const ScopeExit restore([&] { memory.SetTestAlwaysSpill(previous); });
  const Schema in(
      "v", {Column("k", ValueType::kInt64), Column("x", ValueType::kInt64)});
  const auto sum =
      AggregateExpressionExp(AggregationType::kSum, ColumnValueExp("x"));
  const auto avg =
      AggregateExpressionExp(AggregationType::kAvg, ColumnValueExp("x"));
  auto run = [&](bool sum_first, bool overflow) -> Status {
    const Column s("s", ValueType::kInt64), a("a", ValueType::kDouble);
    const Schema out("o", {Column("k", ValueType::kInt64), sum_first ? s : a,
                           sum_first ? a : s});
    PipelineContext ctx(&ro, QueryMemoryGrant(), 2);
    OocGroupAggSink sink(
        in, std::vector<Expression>{ColumnValueExp("k")},
        std::vector<Expression>{sum_first ? sum : avg, sum_first ? avg : sum},
        out);
    DataChunk left(in), right(in);
    left.Append(Row({Value(0), Value(INT64_MAX)}));
    left.Append(Row({Value(0), Value(1)}));
    left.Append(Row({Value(1), Value()}));
    right.Append(Row({Value(0), Value(overflow ? INT64_MAX : -INT64_MAX)}));
    right.Append(Row({Value(0), Value()}));

    RETURN_IF_FAIL(sink.Init(&ctx, 2));
    RETURN_IF_FAIL(TestConsumeChunk(sink, &ctx, 0, left));
    RETURN_IF_FAIL(TestConsumeChunk(sink, &ctx, 1, right));
    RETURN_IF_FAIL(sink.Combine(&ctx));
    ASSIGN_OR_RETURN(std::shared_ptr<PipelineSource>, result,
                     sink.Finalize(&ctx));
    RETURN_IF_FAIL(result->Open(&ctx));
    if (memory.AlwaysSpillEnabled()) {
      EXPECT_NE(result->Describe().find("restore_states=1/2"),
                std::string::npos);
    }

    std::ostringstream explain;
    sink.DumpExplain(explain, 0);
    EXPECT_NE(explain.str().find("states=1/2"), std::string::npos)
        << explain.str();
    size_t seen = 0;
    for (;;) {
      DataChunk rows;
      ASSIGN_OR_RETURN(bool, more, TestNextChunk(*result, &ctx, &rows));
      if (!more) break;
      for (size_t i = 0; i < rows.Size(); ++i) {
        const auto row = rows.RowAt(i);
        if (row[0] == Value(0)) {
          EXPECT_EQ(row[sum_first ? 1 : 2], Value(1));
          EXPECT_EQ(row[sum_first ? 2 : 1], Value(1.0 / 3.0));
          seen |= 1;
        } else {
          EXPECT_EQ(row[0], Value(1));
          EXPECT_TRUE(row[1].IsNull());
          EXPECT_TRUE(row[2].IsNull());
          seen |= 2;
        }
      }
    }
    EXPECT_EQ(seen, 3U);
    return Status::kSuccess;
  };

  for (bool spill : {false, true}) {
    memory.SetTestAlwaysSpill(spill);
    for (bool sum_first : {false, true}) {
      SCOPED_TRACE(spill);
      SCOPED_TRACE(sum_first);
      ASSERT_SUCCESS(run(sum_first, false));
      EXPECT_EQ(run(sum_first, true).GetCode(), StatusCode::kIsInfinity);
    }
  }
}

TEST(PipelineP3aTest, GroupInsertionPreservesExactSumsAcrossRehashAndFlush) {
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create("group_insert_" + RandomString()));
  auto ro = db->BeginReadOnlyContext();
  auto& memory = ProcessMemoryBudget::Global();
  const bool previous = memory.AlwaysSpillEnabled();
  const ScopeExit restore([&] { memory.SetTestAlwaysSpill(previous); });
  const Schema in(
      "v", {Column("k", ValueType::kInt64), Column("x", ValueType::kDouble)});
  const Schema out(
      "o",
      {Column("k", ValueType::kInt64), Column("avg", ValueType::kDouble),
       Column("s", ValueType::kDouble), Column("count", ValueType::kInt64)});
  constexpr int groups = 521;
  DataChunk batch(in, groups * 3);
  for (double x : {1e80, 1.0, -1e80})
    for (int i = 0; i < groups; ++i)
      batch.Append(Row({Value(i * 8191), Value(x)}));

  for (bool spill : {false, true}) {
    memory.SetTestAlwaysSpill(spill);
    PipelineContext ctx(&ro, QueryMemoryGrant(), 2);
    OocGroupAggSink sink(
        in, std::vector<Expression>{ColumnValueExp("k")},
        std::vector<Expression>{
            AggregateExpressionExp(AggregationType::kAvg, ColumnValueExp("x")),
            AggregateExpressionExp(AggregationType::kSum, ColumnValueExp("x")),
            AggregateExpressionExp(AggregationType::kCount,
                                   ColumnValueExp("x"))},
        out);
    ASSERT_SUCCESS(sink.Init(&ctx, 2));
    ASSERT_SUCCESS(TestConsumeChunk(sink, &ctx, 0, batch));
    ASSERT_SUCCESS(TestConsumeChunk(sink, &ctx, 1, batch));
    ASSERT_SUCCESS(sink.Combine(&ctx));
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<PipelineSource>, result,
                          sink.Finalize(&ctx));
    ASSERT_SUCCESS(result->Open(&ctx));

    std::ostringstream explain;
    sink.DumpExplain(explain, 0);
    EXPECT_NE(explain.str().find("states=2/3"), std::string::npos)
        << explain.str();
    std::unordered_map<int64_t, Value> sums;
    for (;;) {
      DataChunk rows;
      ASSIGN_OR_ASSERT_FAIL(bool, more, TestNextChunk(*result, &ctx, &rows));
      if (!more) break;
      for (size_t i = 0; i < rows.Size(); ++i) {
        auto row = rows.RowAt(i);
        EXPECT_EQ(row[1], Value(1.0 / 3.0));
        EXPECT_EQ(row[3], Value(6));
        ASSERT_TRUE(sums.emplace(row[0].value.int_value, row[2]).second);
      }
    }
    ASSERT_EQ(sums.size(), groups);
    for (int i = 0; i < groups; ++i) EXPECT_EQ(sums.at(i * 8191), Value(2.0));
  }
}

TEST(PipelineP3aTest, AggregationComposesSelectionAndSpill) {
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create("agg_rows_" + RandomString()));
  auto ro = db->BeginReadOnlyContext();
  const ScopeExit restore(
      [] { ProcessMemoryBudget::Global().SetTestAlwaysSpill(false); });
  const Schema in(
      "v", {Column("k", ValueType::kInt64), Column("x", ValueType::kInt64)});
  const Schema out(
      "o", {Column("k", ValueType::kInt64), Column("s", ValueType::kInt64)});
  DataChunk batch(in, 4);
  batch.Append(Row({Value(1), Value(91)}));
  batch.Append(Row({Value(2), Value(7)}));
  batch.Append(Row({Value(1), Value(-1)}));
  batch.Append(Row({Value(1), Value(5)}));
  batch.SetSelection(std::array<uint32_t, 4>{3, 2, 1, 3});

  for (bool spill : {false, true}) {
    ProcessMemoryBudget::Global().SetTestAlwaysSpill(spill);
    for (bool computed : {false, true}) {
      auto child = ColumnValueExp("x");
      Expression value = computed
                             ? BinaryExpressionExp(child, BinaryOperation::kAdd,
                                                   ConstantValueExp(Value(1)))
                             : child;
      PipelineContext ctx(&ro, QueryMemoryGrant(), 2);
      OocGroupAggSink sink(in, std::vector<Expression>{ColumnValueExp("k")},
                           std::vector<Expression>{AggregateExpressionExp(
                               AggregationType::kSum, value)},
                           out);

      ASSERT_TRUE(sink.SupportsSelectionInput());
      ASSERT_SUCCESS(sink.Init(&ctx, 2));
      ASSERT_SUCCESS(TestConsumeChunk(sink, &ctx, 1, batch));
      ASSERT_SUCCESS(sink.Combine(&ctx));
      ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<PipelineSource>, result,
                            sink.Finalize(&ctx));
      ASSERT_SUCCESS(result->Open(&ctx));
      DataChunk rows;
      std::unordered_map<int64_t, int64_t> sums;
      for (;;) {
        rows.Reset();
        ASSIGN_OR_ASSERT_FAIL(bool, more, TestNextChunk(*result, &ctx, &rows));
        if (!more) break;
        for (size_t i = 0; i < rows.Size(); ++i) {
          auto row = rows.RowAt(i);
          ASSERT_TRUE(
              sums.emplace(row[0].value.int_value, row[1].value.int_value)
                  .second);
        }
      }

      ASSERT_EQ(sums.size(), 2U);
      EXPECT_EQ(sums.at(1), computed ? 12 : 9);
      EXPECT_EQ(sums.at(2), computed ? 8 : 7);
      EXPECT_TRUE(batch.HasSelection());
    }
  }
}

TEST(PipelineP3aTest, CompactGroupAggHandlesSelectionDenseAndTopKHint) {
  const Schema in_schema(
      "v", {Column("k", ValueType::kInt64), Column("x", ValueType::kInt64)});
  const Schema out_schema(
      "out",
      {Column("k", ValueType::kInt64), Column("avg_x", ValueType::kDouble),
       Column("sum_x", ValueType::kInt64), Column("cnt", ValueType::kInt64)});
  ASSIGN_OR_ASSERT_FAIL(
      std::unique_ptr<Database>, db,
      Database::Create("p3a_compact_sel_topk_" + RandomString()));
  const ScopeExit cleanup([&] { db->DeleteAll(); });
  auto ro = db->BeginReadOnlyContext();

  auto avg_expr = AggregateExpressionExp(
      AggregationType::kAvg, CastExpressionExp(ColumnValueExp("x"), "DOUBLE"));
  auto sum_expr =
      AggregateExpressionExp(AggregationType::kSum, ColumnValueExp("x"));
  auto cnt_expr =
      AggregateExpressionExp(AggregationType::kCount, ColumnValueExp("*"));
  auto sink = std::make_shared<OocGroupAggSink>(
      in_schema, std::vector<Expression>{ColumnValueExp("k")},
      std::vector<Expression>{avg_expr, sum_expr, cnt_expr}, out_schema,
      "GroupAgg");
  PipelineContext pctx(&ro, QueryMemoryGrant(), 4);
  ASSERT_EQ(sink->Init(&pctx, 2), Status::kSuccess);

  DataChunk dense_sel_chunk(in_schema, 8);
  for (int64_t i = 0; i < 6; ++i) {
    dense_sel_chunk.Append(Row({Value(10 + (i % 3)), Value(i + 1)}));
  }
  const std::array<uint32_t, 4> sel_idx{5, 3, 1, 0};
  dense_sel_chunk.SetSelection(sel_idx);
  ASSERT_EQ(TestConsumeChunk(*sink, &pctx, 0, dense_sel_chunk),
            Status::kSuccess);

  DataChunk outlier_chunk(in_schema, 4);
  outlier_chunk.Append(Row({Value(int64_t{50000}), Value(int64_t{42})}));
  outlier_chunk.Append(Row({Value(), Value(int64_t{7})}));
  ASSERT_EQ(TestConsumeChunk(*sink, &pctx, 1, outlier_chunk), Status::kSuccess);
  ASSERT_EQ(sink->Combine(&pctx), Status::kSuccess);
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<PipelineSource>, out_src,
                        sink->Finalize(&pctx));
  PipelineGraph res_g;
  res_g.output_schema = out_schema;
  res_g.stages.push_back(PipelineStage{.id = 0,
                                       .name = "Out",
                                       .source = out_src,
                                       .operators = {},
                                       .sink = nullptr,
                                       .output_binding = nullptr});
  PipelineExecutor out_exec(&ro, std::move(res_g));
  const std::vector<Row> grouped_rows = DrainExecutor(&out_exec);

  ASSERT_EQ(out_exec.GetStatus(), Status::kSuccess);
  std::unordered_map<int64_t, int64_t> sums;
  bool seen_null_key = false;
  for (const Row& r : grouped_rows) {
    if (r[0].IsNull()) {
      seen_null_key = true;
      EXPECT_EQ(r[2].AsInt64(), 7);
      EXPECT_EQ(r[3].AsInt64(), 1);
    } else {
      sums[r[0].AsInt64()] = r[2].AsInt64();
    }
  }
  EXPECT_TRUE(seen_null_key);
  EXPECT_EQ(sums[10], 1 + 4);
  EXPECT_EQ(sums[11], 2);
  EXPECT_EQ(sums[12], 6);
  EXPECT_EQ(sums[50000], 42);

  std::vector<Row> hi_rows;
  hi_rows.reserve(6000);
  for (int64_t i = 0; i < 6000; ++i) {
    hi_rows.emplace_back(std::vector<Value>{Value(i), Value(i * 10)});
  }
  auto hi_vals = std::make_shared<ValuesPlan>(in_schema, std::move(hi_rows));
  AggregatePayload hi_payload;
  hi_payload.group_keys = {{"k", ColumnValueExp("k")}};
  hi_payload.aggregates = {{"s", AggregateExpressionExp(AggregationType::kSum,
                                                        ColumnValueExp("x"))}};
  auto hi_agg = std::make_shared<AggregationPlan>(
      hi_vals, std::move(hi_payload), AggregationStrategy::kHash);
  auto hi_topn = std::make_shared<TopNPlan>(
      hi_agg,
      std::vector<TopNKey>{{.expression = ColumnValueExp("s"),
                            .ascending = false,
                            .nulls_first = false}},
      3, 1);
  PipelineLoweringOptions topk_opts;
  topk_opts.requested_dop = 4;
  ASSIGN_OR_ASSERT_FAIL(PipelineGraph, topk_graph,
                        PipelineLowering::Lower(hi_topn, ro, topk_opts));
  std::shared_ptr<OocGroupAggSink> agg_sink;
  for (const PipelineStage& st : topk_graph.stages) {
    if (auto ga = std::dynamic_pointer_cast<OocGroupAggSink>(st.sink)) {
      agg_sink = ga;
    }
  }
  ASSERT_NE(agg_sink, nullptr);
  const auto topk_hint = agg_sink->GetTopKHint();
  ASSERT_TRUE(topk_hint.has_value());
  if (topk_hint.has_value()) {
    EXPECT_EQ(topk_hint->keep_count, 4U);
  }
  PipelineExecutor topk_exec(&ro, std::move(topk_graph));
  const std::vector<Row> top3 = DrainExecutor(&topk_exec);

  ASSERT_EQ(topk_exec.GetStatus(), Status::kSuccess);
  ASSERT_EQ(top3.size(), 3U);
  EXPECT_EQ(top3[0][0].AsInt64(), 5998);
  EXPECT_EQ(top3[1][0].AsInt64(), 5997);
  EXPECT_EQ(top3[2][0].AsInt64(), 5996);

  const Schema dbl_schema(
      "dv", {Column("k", ValueType::kInt64), Column("d", ValueType::kDouble)});
  std::vector<Row> ov_rows;
  ov_rows.emplace_back(std::vector<Value>{Value(int64_t{1}), Value(1e308)});
  ov_rows.emplace_back(std::vector<Value>{Value(int64_t{1}), Value(1e308)});
  ov_rows.emplace_back(std::vector<Value>{Value(int64_t{999}), Value(1.0)});
  auto ov_vals = std::make_shared<ValuesPlan>(dbl_schema, std::move(ov_rows));
  AggregatePayload ov_payload;
  ov_payload.group_keys = {{"k", ColumnValueExp("k")}};
  ov_payload.aggregates = {{"s", AggregateExpressionExp(AggregationType::kSum,
                                                        ColumnValueExp("d"))}};
  auto ov_agg = std::make_shared<AggregationPlan>(
      ov_vals, std::move(ov_payload), AggregationStrategy::kHash);
  auto ov_topn = std::make_shared<TopNPlan>(
      ov_agg,
      std::vector<TopNKey>{{.expression = ColumnValueExp("k"),
                            .ascending = false,
                            .nulls_first = false}},
      1, 0);
  ASSIGN_OR_ASSERT_FAIL(Executor, ov_topn_exec,
                        PipelineLowering::LowerToExecutor(ov_topn, ro));
  (void)DrainExecutor(ov_topn_exec.get());
  EXPECT_EQ(ov_topn_exec->GetStatus(), StatusCode::kIsInfinity);
  EXPECT_EQ(ro.Abort(), Status::kSuccess);
}

TEST(PipelineP3aTest, WorkerScanAcceptsScalarResidualWithoutBytecode) {
  if (!StageEvalEnabled()) GTEST_SKIP();
  const ScopedEnvVar parallel("TINYLAMB_DISABLE_PARALLEL_SCAN", nullptr);
  const ScopedEnvVar worker("TINYLAMB_DISABLE_WORKER_SCAN_FILTER", nullptr);
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create("scan_ssa_" + RandomString()));
  const ScopeExit cleanup([&] { db->DeleteAll(); });
  const Schema schema("t", {Column("k", ValueType::kInt64)});
  auto writer = db->BeginContext();
  ASSIGN_OR_ASSERT_FAIL(Table, table, db->CreateTable(writer, schema));
  for (const auto& value : {Value(0), Value(), Value(4), Value(9)})
    ASSERT_SUCCESS(table.Insert(writer.txn_, Row({value})).GetStatus());
  ASSERT_SUCCESS(writer.PreCommit());
  auto reader = db->BeginReadOnlyContext();
  const auto stats = TableStatistics(schema).ScaleToRows(kParallelScanMinRows);
  const auto scan = std::make_shared<FullScanPlan>(table, stats);
  for (bool force_ast : {false, true}) {
    std::optional<ScopedEnvVar> ast;
    if (force_ast) ast.emplace("TINYLAMB_JIT_TIER", "ast");
    for (int limit : {1, 2}) {
      const auto predicate = BinaryExpressionExp(
          FunctionCallExp("sqrt", {ColumnValueExp("k")}),
          BinaryOperation::kGreaterThan, ConstantValueExp(Value(limit)));
      auto plan = std::make_shared<SelectionPlan>(scan, predicate, stats);

      ASSIGN_OR_ASSERT_FAIL(PipelineGraph, graph,
                            PipelineLowering::Lower(plan, reader));
      ASSERT_FALSE(graph.stages.empty());
      const auto* source = dynamic_cast<const ParallelTableScanSource*>(
          graph.stages.back().source.get());
      ASSERT_NE(source, nullptr);
      EXPECT_EQ(source->HasRowFilter(), !force_ast);
      PipelineExecutor exec(&reader, std::move(graph));
      const auto rows = DrainExecutor(&exec);

      ASSERT_SUCCESS(exec.GetStatus());
      ASSERT_EQ(rows.size(), limit == 1 ? 2U : 1U);
      int64_t sum = 0;
      for (const Row& row : rows) sum += row[0].AsInt64();
      EXPECT_EQ(sum, limit == 1 ? 13 : 9);
    }
  }
  ASSERT_SUCCESS(reader.Abort());
}

TEST(PipelineP3aTest,
     WorkerScanPromotesNumericFiltersAndReplaysConjunctErrors) {
  if (!StageEvalEnabled()) GTEST_SKIP();
  const ScopedEnvVar sync_jit("TINYLAMB_JIT_SYNC", "1");
  ScopedEnvVar threshold("TINYLAMB_JIT_THRESHOLD_ROWS", "128");
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create("scan_filter_" + RandomString()));
  const ScopeExit cleanup([&] { db->DeleteAll(); });
  const Schema schema(
      "t", {Column("k", ValueType::kInt64), Column("d", ValueType::kInt64)});
  auto writer = db->BeginContext();
  ASSIGN_OR_ASSERT_FAIL(Table, table, db->CreateTable(writer, schema));
  int64_t key = 0;
  for (auto d : {Value(2), Value(0), Value(), Value(4), Value(-2), Value(1)}) {
    ASSERT_EQ(table.Insert(writer.txn_, Row({Value(key++), d})).GetStatus(),
              Status::kSuccess);
  }
  for (int64_t pad = 0; pad < 186; ++pad) {
    ASSERT_EQ(
        table.Insert(writer.txn_, Row({Value(key++), Value(-1)})).GetStatus(),
        Status::kSuccess);
  }
  ASSERT_EQ(writer.PreCommit(), Status::kSuccess);
  auto reader = db->BeginReadOnlyContext();
  PipelineContext ctx(&reader, QueryMemoryGrant{});
  ParallelTableScanSource scan(&table, schema);
  auto install = [&](std::vector<Expression> clauses, bool scalar = true) {
    ASSERT_EQ(scan.Reset(&ctx), Status::kSuccess);
    auto filter =
        relational_detail::CompileScanFilter(clauses, schema, nullptr, !scalar);
    relational_detail::WorkerScanFilterPrograms programs;
    if (scalar) {
      EXPECT_FALSE(filter.residual_program);
    } else {
      programs = relational_detail::CompileWorkerFilter(filter, schema);
      EXPECT_FALSE(programs.complete);
    }
    scan.SetRowFilter(std::move(clauses), std::move(filter),
                      std::move(programs));
    ASSERT_EQ(scan.Open(&ctx), Status::kSuccess);
  };
  using enum BinaryOperation;
  auto number = [](int n) { return ConstantValueExp(Value(n)); };
  const auto k = ColumnValueExp("k"), d = ColumnValueExp("d");
  const auto positive = BinaryExpressionExp(
      BinaryExpressionExp(number(8), kDivide, d), kGreaterThan, number(0));
  const auto nonzero = BinaryExpressionExp(d, kNotEquals, number(0));
  const auto jit = JitInt64Kernels::Available();
  DataChunk batch;

  install({BinaryExpressionExp(BinaryExpressionExp(k, kAdd, number(1)),
                               kGreaterThan, number(0))});
  for (size_t i = 0; i < 3; ++i) {
    ASSIGN_OR_ASSERT_FAIL(bool, got, TestNextChunk(scan, &ctx, &batch, 64));

    ASSERT_TRUE(got);
    ASSERT_EQ(batch.Size(), 64U);
    EXPECT_EQ(ctx.lamb_select_jit_batches.load(), jit ? i : 0U);
  }

  // The scan contract rejects NULL and allows a false conjunct to
  // suppress an earlier error. Only the first order can run without replay.
  for (bool reverse : {false, true}) {
    if (reverse)
      install({positive, nonzero});
    else
      install({nonzero, positive});
    const auto before = ctx.lamb_select_jit_batches.load();
    ASSIGN_OR_ASSERT_FAIL(
        bool, got, TestNextChunk(scan, &ctx, &batch, kDefaultVectorSize));

    ASSERT_TRUE(got);
    ASSERT_EQ(batch.Size(), 3U);
    EXPECT_EQ(batch.RowAt(0)[0], Value(0));
    EXPECT_EQ(batch.RowAt(1)[0], Value(3));
    EXPECT_EQ(batch.RowAt(2)[0], Value(5));
    EXPECT_EQ(ctx.lamb_select_jit_batches.load(), before + (jit && !reverse));
  }

  // Warming the compiled residual must not override the metadata-only binding.
  ASSERT_TRUE(relational_detail::CompileScanFilter({positive}, schema)
                  .residual_program);
  install({positive});
  const auto failure = TestNextChunk(scan, &ctx, &batch, kDefaultVectorSize);
  EXPECT_EQ(failure.GetStatus().GetCode(), StatusCode::kIsInfinity);
  EXPECT_TRUE(batch.Empty());

  // A single input column can also run directly on its packed representation.
  const auto select_batches = [&] {
    return ctx.lamb_select_jit_batches.load() +
           ctx.lamb_for_jit_batches.load() + ctx.lamb_dict_jit_batches.load() +
           ctx.lamb_rle_jit_batches.load();
  };
  for (const auto& rem : {BinaryExpressionExp(k, kModulo, number(2)),
                          FunctionCallExp("mod", {k, number(2)})}) {
    install({BinaryExpressionExp(rem, kEquals, number(0))});
    const auto before = select_batches();
    ASSIGN_OR_ASSERT_FAIL(
        bool, got, TestNextChunk(scan, &ctx, &batch, kDefaultVectorSize));

    ASSERT_TRUE(got);
    ASSERT_EQ(batch.Size(), 96U);
    for (size_t i = 0; i < batch.Size(); ++i)
      EXPECT_EQ(batch.RowAt(i)[0], Value(static_cast<int64_t>(i * 2)));
    EXPECT_EQ(select_batches(), before + jit);
  }

  // A replacement outside LambScalar must not reuse the promoted binding.
  const auto narrow =
      BinaryExpressionExp(CastExpressionExp(k, "INT32"), kLessThan, number(3));
  ASSERT_FALSE(LambFilterStage::Match(narrow, schema));
  install({narrow}, false);
  const auto before = select_batches();
  ASSIGN_OR_ASSERT_FAIL(bool, got,
                        TestNextChunk(scan, &ctx, &batch, kDefaultVectorSize));

  ASSERT_TRUE(got);
  ASSERT_EQ(batch.Size(), 3U);
  for (size_t i = 0; i < batch.Size(); ++i)
    EXPECT_EQ(batch.RowAt(i)[0], Value(static_cast<int64_t>(i)));
  EXPECT_EQ(select_batches(), before);

  // A mixed binding must replay the original clauses on a batch error.
  // The zero divisor is rejected by the final clause only on the first scan.
  install({narrow, positive, nonzero}, false);
  ASSIGN_OR_ASSERT_FAIL(bool, matched,
                        TestNextChunk(scan, &ctx, &batch, kDefaultVectorSize));

  ASSERT_TRUE(matched);
  ASSERT_EQ(batch.Size(), 1U);
  EXPECT_EQ(batch.RowAt(0)[0], Value(0));
  EXPECT_EQ(select_batches(), before);

  install({narrow, positive}, false);
  const auto unsuppressed =
      TestNextChunk(scan, &ctx, &batch, kDefaultVectorSize);

  EXPECT_EQ(unsuppressed.GetStatus().GetCode(), StatusCode::kIsInfinity);
  EXPECT_TRUE(batch.Empty());
  ASSERT_EQ(scan.Reset(&ctx), Status::kSuccess);
  scan.ClearRowFilter();
  EXPECT_FALSE(scan.HasRowFilter());
  EXPECT_EQ(reader.Abort(), Status::kSuccess);
}

TEST(PipelineP3aTest,
     SelectionReplayChargesOnlyLiveRowsAndDiscardsFailedPrefix) {
  if (!StageEvalEnabled()) GTEST_SKIP();
  const Schema schema(
      "t", {Column("s", ValueType::kVarChar), Column("i", ValueType::kInt64)});
  const auto s = ColumnValueExp("s");
  const auto zero = ConstantValueExp(Value(0));
  const auto active = BinaryExpressionExp(ColumnValueExp("i"),
                                          BinaryOperation::kGreaterThan, zero);
  const auto length =
      FunctionCallExp("length", {FunctionCallExp("concat", {s, s})});
  const auto predicate = BinaryExpressionExp(
      FunctionCallExp("if", {active, length, ConstantValueExp(Value(1))}),
      BinaryOperation::kGreaterThan, zero);
  const auto stage = LambFilterStage::Match(predicate, schema);
  ASSERT_TRUE(stage && stage->predicate);
  ASSERT_TRUE(stage->predicate->program.NeedsArena());

  const ScopedEnvVar sync_jit("TINYLAMB_JIT_SYNC", "1");
  for (const char* threshold : {"1000", "1"}) {
    SCOPED_TRACE(threshold);
    ScopedEnvVar limit("TINYLAMB_JIT_THRESHOLD_ROWS", threshold);
    FilterOp op(predicate, schema, stage);
    ASSIGN_OR_ASSERT_FAIL(
        QueryMemoryGrant, grant,
        QueryMemoryCoordinator::Global().AcquireGrant(1024, 1024));
    PipelineContext ctx(nullptr, std::move(grant));
    DataChunk src_chunk(schema);
    src_chunk.Append(Row({Value("skip"), Value(0)}));
    src_chunk.Append(Row({Value(), Value(1)}));
    src_chunk.Append(Row({Value(std::string(8192, 'b')), Value(1)}));
    const std::array<uint32_t, 4> original{0, 1, 2, 0};
    TileArena arena(nullptr, TileArenaBilling::kExternallyAccounted);
    TileView input;
    ASSERT_SUCCESS(TileViewFromDataChunk(src_chunk, arena, &input));
    input.SetSelection(original.data(), original.size());
    bool exhausted = false, handled = false;

    const auto failure = op.ProcessTileInPlaceSelection(&ctx, arena, &input,
                                                        &exhausted, &handled);

    EXPECT_EQ(failure.GetCode(), StatusCode::kMemoryLimitExceeded);
    EXPECT_FALSE(handled);
    ASSERT_TRUE(std::ranges::equal(input.Selection(), original));
    EXPECT_EQ(ctx.grant.UsedBytes(), 0U);
    EXPECT_EQ(op.DirectJitBatches(), 0U);

    const std::array<uint32_t, 3> retry_sel{0, 1, 0};
    input.SetSelection(retry_sel.data(), retry_sel.size());
    ASSERT_SUCCESS(op.ProcessTileInPlaceSelection(&ctx, arena, &input,
                                                  &exhausted, &handled));

    EXPECT_TRUE(handled);
    ASSERT_EQ(input.Size(), 2U);
    EXPECT_TRUE(
        std::ranges::equal(input.Selection(), std::array<uint32_t, 2>{0, 0}));
    EXPECT_EQ(ctx.grant.UsedBytes(), 0U);
    EXPECT_EQ(op.DirectJitBatches(),
              JitInt64Kernels::Available() && std::string_view(threshold) == "1"
                  ? 1U
                  : 0U);
  }
}

void CheckProjectedPackedScan(const char* scheme, bool lazy = false,
                              bool dates = false, bool floating = false) {
  SCOPED_TRACE(scheme);
  ScopedEnvVar threshold("TINYLAMB_JIT_THRESHOLD_ROWS", "4");
  ScopedEnvVar encoding("TINYLAMB_FORCE_SCHEME", scheme);
  ScopedEnvVar mapping("TINYLAMB_TLCS_MMAP_LIMIT_BYTES", "16777216");
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create("scan_for_" + RandomString()));
  const ScopeExit cleanup([&] { db->DeleteAll(); });
  const auto type = dates ? ValueType::kDate : ValueType::kInt64;
  const Schema schema(
      "t", {Column("k0", ValueType::kInt64), Column("k1", type),
            Column("k2", type), Column("k4", ValueType::kInt64),
            Column("id", floating ? ValueType::kDouble : ValueType::kInt64)});
  {
    auto writer = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, table, db->CreateTable(writer, schema));
    for (int64_t i = 0; i < (lazy ? 65537 : 257); ++i) {
      const auto key = [i](int64_t lo, int64_t hi) {
        if (i % 7 == 0) return Value();
        return Value(i % 4 == 0 ? hi : lo);
      };
      // Exercise unsigned offsets above the sign bit of each packed width.
      // The two predicate columns have different NULL maps and run ends.
      const auto typed = [dates](Value value) {
        return dates && !value.IsNull()
                   ? Value::DateFromDays(value.value.int_value)
                   : value;
      };
      // Keep some keys near the predicate threshold so the narrow
      // columns affect the result even alongside full-width words.
      const int64_t id = i % 5 ? i + (i % 2 ? 1LL : -1LL) * (1LL << 40) : i;
      const Row row({key(6, 6),
                     typed(i % 11 ? Value(i % 3 ? 5 : 250) : Value()),
                     typed(key(-9000, 50000)), key(-1000000000, 1800000000),
                     i % 13 == 0 ? Value()
                     : floating  ? Value(i % 5 ? 0.25 : -0.5)
                                 : Value(id)});
      ASSERT_SUCCESS(table.Insert(writer.txn_, row).GetStatus());
    }
    ASSERT_SUCCESS(writer.PreCommit());
  }
  {
    auto compact = db->BeginContext();
    ASSERT_SUCCESS(db->CompactTableToTlcs(compact, "t"));
    ASSERT_SUCCESS(compact.PreCommit());
  }
  auto reader = db->BeginReadOnlyContext();
  ASSIGN_OR_ASSERT_FAIL(Table, table, db->GetTable(reader, "t"));
  if (lazy) {
    table.SetLSTableStore(nullptr);
    ASSERT_NE(table.GetBackingTlcsStore(), nullptr);
    (void)table.GetBackingTlcsStore()->EvictDecodedCacheForTest(SIZE_MAX);
    (void)table.EvictIdleColumnarHeadroom(SIZE_MAX);
  }
  const auto store =
      GetOrBuildLSTableStore(reader.txn_, table, true, nullptr, lazy);
  ASSERT_NE(store, nullptr);
  ASSERT_EQ(store->is_block_lazy, lazy);
  ASSERT_FALSE(store->blocks.empty());
  constexpr std::array<uint8_t, 4> widths{0, 1, 2, 4};
  struct Case {
    slot_t col;
    size_t keys;
  };
  for (const auto [col, keys] : {Case{0, 1}, Case{1, 1}, Case{2, 1}, Case{3, 1},
                                 Case{2, 2}, Case{2, 3}, Case{2, 4}}) {
    if ((floating && keys != 4) || (dates && (col != 2 || keys > 2)) ||
        (lazy && col != 2) || (keys >= 3 && std::string_view(scheme) != "for"))
      continue;
    SCOPED_TRACE(keys);
    SCOPED_TRACE(static_cast<int>(widths[col]));
    std::vector<std::unique_ptr<LSTableLazyDecodedBlock>> transient;
    const auto* key_block = store->ResolveBlockColumn(0, col, &transient);
    ASSERT_NE(key_block, nullptr);
    const auto& packed = *key_block;
    if (std::string_view(scheme) == "for") {
      ASSERT_TRUE(packed.int_cells.empty());
      ASSERT_EQ(packed.for_width, widths[col]);
    } else if (std::string_view(scheme) == "narrowdict") {
      ASSERT_NE(packed.dict, nullptr);
      ASSERT_FALSE(packed.dict_codes.empty());
    } else {
      ASSERT_TRUE(FindPaxPackedView(packed.pax_native_bytes, 0));
    }
    ASSERT_TRUE(packed.has_null);
    std::vector<slot_t> slots;
    if (keys >= 3) slots.push_back(0);
    if (keys >= 2) slots.push_back(1);
    slots.push_back(col);
    slots.push_back(4);
    std::vector<Column> fields;
    for (auto slot : slots) fields.push_back(schema.GetColumn(slot));
    const Schema projected("t", std::move(fields));
    const auto k = ColumnValueExp("k" + std::to_string(widths[col]));
    using enum BinaryOperation;
    // Resolve the first operand from the second projected slot and reuse it
    // after the other keys, including the three-column FOR case.
    Expression sum = k;
    if (keys >= 2) sum = BinaryExpressionExp(sum, kAdd, ColumnValueExp("k1"));
    if (keys >= 3) sum = BinaryExpressionExp(sum, kAdd, ColumnValueExp("k0"));
    if (keys == 4) {
      // A raw numeric column and three different FOR widths.
      const auto* id = store->ResolveBlockColumn(0, 4, &transient);
      ASSERT_NE(id, nullptr);
      ASSERT_TRUE(id->HasRawIntCells());
      sum = BinaryExpressionExp(ColumnValueExp("id"), kAdd, sum);
    }
    const auto predicate =
        dates
            ? BinaryExpressionExp(k, kLessThan,
                                  keys == 1
                                      ? ConstantValueExp(Value::DateFromDays(0))
                                      : ColumnValueExp("k1"))
            : BinaryExpressionExp(
                  BinaryExpressionExp(sum, kAdd, k), kGreaterThan,
                  ConstantValueExp(floating ? Value(100011.125)
                                            : Value(keys == 1 ? 10 : 100010)));
    std::vector<Expression> clauses{predicate};
    auto filter = relational_detail::CompileScanFilter(
        clauses, projected, nullptr, /*compile_residual=*/false);
    PipelineContext ctx(&reader, QueryMemoryGrant{});
    // Match a planner-installed date peek in addition to the worker's
    // own copy. Mixed blocks cannot satisfy this by min/max alone.
    std::vector<IntegerPeekCompare> peeks;
    if (dates && keys == 1) peeks.push_back({col, kLessThan, 0});
    ParallelTableScanSource scan(&table, projected, slots, std::move(peeks));
    scan.SetRowFilter(std::move(clauses), std::move(filter), {});

    std::vector<std::pair<RowPosition, Row>> expected, actual;
    auto it = table.BeginFullScan(reader.txn_);
    for (; it.IsValid(); ++it) {
      const Row row = *it;
      ASSIGN_OR_ASSERT_FAIL(Value, keep, predicate->TryEvaluate(row, schema));
      if (!keep.IsNull() && keep.Truthy()) {
        std::vector<Value> projected_values;
        for (auto slot : slots) projected_values.push_back(row[slot]);
        expected.emplace_back(it.Position(), Row(std::move(projected_values)));
      }
    }
    ASSERT_SUCCESS(it.GetStatus());
    ASSERT_FALSE(expected.empty());

    ASSERT_SUCCESS(scan.Open(&ctx));
    DataChunk batch;
    for (;;) {
      ASSIGN_OR_ASSERT_FAIL(bool, more, TestNextChunk(scan, &ctx, &batch, 37));
      if (!more) break;
      ASSERT_LE(batch.Size(), 37U);
      for (size_t r = 0; r < batch.Size(); ++r)
        actual.emplace_back(batch.PositionAt(r), batch.RowAt(r));
    }

    EXPECT_EQ(actual, expected);
    const bool use_jit = keys <= kMaxJitCols && StageEvalEnabled() &&
                         JitInt64Kernels::Available();
    const bool dictionary = std::string_view(scheme) == "narrowdict" ||
                            std::string_view(scheme) == "DICT" ||
                            std::string_view(scheme) == "OPDICT";
    const bool runs = std::string_view(scheme) == "RLE";
    EXPECT_EQ(ctx.lamb_for_jit_batches.load() > 0,
              use_jit && !dictionary && !runs);
    EXPECT_EQ(ctx.lamb_rle_jit_batches.load() > 0, use_jit && runs);
    EXPECT_EQ(ctx.lamb_dict_jit_batches.load() > 0, use_jit && dictionary);

    if (keys != 4) continue;
    ASSERT_SUCCESS(scan.Reset(&ctx));
    ASSIGN_OR_ASSERT_FAIL(bool, first, TestNextChunk(scan, &ctx, &batch, 7));
    ASSERT_TRUE(first);
    ASSERT_FALSE(batch.Empty());
    ASSERT_GT(expected.size(), batch.Size());
    size_t seen = batch.Size();
    auto writer = db->BeginContext();
    const Row replacement({Value(6), Value(5), Value(-9000), Value(0),
                           floating ? Value(-1.) : Value(-1)});
    ASSERT_SUCCESS(table.Update(writer.txn_, expected.back().first, replacement)
                       .GetStatus());
    ASSERT_SUCCESS(writer.PreCommit());

    // Both eager and lazy read-only scans pinned the immutable snapshot at
    // open; a later write by another transaction commits after reader's
    // snapshot and must not abort or alter the remaining rows.
    for (;;) {
      ASSIGN_OR_ASSERT_FAIL(bool, more, TestNextChunk(scan, &ctx, &batch, 37));
      if (!more) break;
      for (size_t r = 0; r < batch.Size(); ++r) {
        ASSERT_LT(seen, expected.size());
        ASSERT_EQ(batch.PositionAt(r), expected[seen].first);
        ASSERT_EQ(batch.RowAt(r), expected[seen].second);
        ++seen;
      }
    }
    EXPECT_EQ(seen, expected.size());
  }
  ASSERT_SUCCESS(reader.Abort());
}

TEST(PipelineP3aTest, FlatDoubleAndPackedIntegersShareSelection) {
  for (bool lazy : {false, true})
    CheckProjectedPackedScan("for", lazy, false, true);
}

TEST(PipelineP3aTest, MixedPackedScanBoundsSpecializationsAndReusesLayouts) {
  ScopedEnvVar threshold("TINYLAMB_JIT_THRESHOLD_ROWS", "4");
  ScopedEnvVar encoding("TINYLAMB_FORCE_SCHEME", "PaxNativeNumeric");
  ScopedEnvVar mapping("TINYLAMB_TLCS_MMAP_LIMIT_BYTES", "16777216");
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create("mixed_packed_" + RandomString()));
  const ScopeExit cleanup([&] { db->DeleteAll(); });
  const Schema schema(
      "t", {Column("d", ValueType::kDate), Column("x", ValueType::kInt64),
            Column("r", ValueType::kInt64), Column("s", ValueType::kInt64)});
  using enum BinaryOperation;
  auto sum =
      BinaryExpressionExp(ColumnValueExp("x"), kAdd, ColumnValueExp("r"));
  sum = BinaryExpressionExp(sum, kAdd, ColumnValueExp("s"));
  const auto predicate = BinaryExpressionExp(
      BinaryExpressionExp(ColumnValueExp("d"), kLessThan,
                          ConstantValueExp(Value::DateFromDays(2048))),
      kAnd, BinaryExpressionExp(sum, kGreaterThan, ConstantValueExp(Value(0))));
  // Two RLE streams with different run boundaries, one dictionary and
  // five date widths. The final region repeats the first width.
  constexpr int64_t group = PaxChunk::kRowGroupSize;
  constexpr int64_t regions = 6;
  std::vector<Row> expected;
  {
    auto writer = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, table, db->CreateTable(writer, schema));
    for (int64_t i = 0; i < regions * group; ++i) {
      const auto d = ((i * 351) % group - group / 2) * (1LL << (i / group % 5));
      const Row row({i % 257 ? Value::DateFromDays(d) : Value(),
                     Value((i % 8) * 100000000), Value((i / 183 % 3) * 1000000),
                     Value((i / 191 % 4) * 1000)});
      ASSERT_SUCCESS(table.Insert(writer.txn_, row).GetStatus());
      ASSIGN_OR_ASSERT_FAIL(Value, keep, predicate->TryEvaluate(row, schema));
      if (!keep.IsNull() && keep.Truthy()) expected.push_back(row);
    }
    ASSERT_SUCCESS(writer.PreCommit());
  }
  {
    auto compact = db->BeginContext();
    ASSERT_SUCCESS(db->CompactTableToTlcs(compact, "t"));
    ASSERT_SUCCESS(compact.PreCommit());
  }
  auto reader = db->BeginReadOnlyContext();
  ASSIGN_OR_ASSERT_FAIL(Table, table, db->GetTable(reader, "t"));
  const auto store =
      GetOrBuildLSTableStore(reader.txn_, table, true, nullptr, false);
  ASSERT_NE(store, nullptr);
  ASSERT_EQ(store->blocks.size(), 1U);
  const auto& physical = store->blocks.front().columns;
  for (uint32_t g = 0; g < regions; ++g) {
    auto view = [&](slot_t col) {
      return FindPaxPackedView(physical[col].pax_native_bytes, g * group);
    };
    const auto d = view(0), x = view(1), r = view(2), s = view(3);
    ASSERT_TRUE(d && x && r && s);
    EXPECT_EQ(d->bits, 10 + g % 5);
    ASSERT_FALSE(x->dictionary.empty());
    ASSERT_FALSE(r->runs.empty());
    ASSERT_FALSE(s->runs.empty());
  }
  auto filter =
      relational_detail::CompileScanFilter({predicate}, schema, nullptr, false);
  PipelineContext ctx(&reader, QueryMemoryGrant{});
  ParallelTableScanSource scan(&table, schema);
  scan.SetRowFilter({predicate}, std::move(filter), {});

  ASSERT_SUCCESS(scan.Open(&ctx));
  size_t seen = 0;
  DataChunk batch;
  for (;;) {
    ASSIGN_OR_ASSERT_FAIL(bool, more, TestNextChunk(scan, &ctx, &batch, group));
    if (!more) break;
    for (size_t row = 0; row < batch.Size(); ++row) {
      ASSERT_LT(seen, expected.size());
      ASSERT_EQ(batch.RowAt(row), expected[seen++]);
    }
  }

  EXPECT_EQ(seen, expected.size());
  // The fifth layout exceeds ScanPredicate's 4-slot packed-layout table, so it
  // bypasses BindPacked (keeping lamb_dict_jit_batches == 5) and now runs via
  // SelectStageRows's JitEncodedStage over emitted kForBp + kRle tiles.
  const size_t packed =
      StageEvalEnabled() && JitInt64Kernels::Available() ? regions - 1 : 0;
  const size_t all_regions =
      StageEvalEnabled() && JitInt64Kernels::Available() ? regions : 0;
  EXPECT_EQ(ctx.lamb_for_jit_batches.load(), all_regions);
  EXPECT_EQ(ctx.lamb_rle_jit_batches.load(), all_regions);
  EXPECT_EQ(ctx.lamb_dict_jit_batches.load(), packed);
  ASSERT_SUCCESS(reader.Abort());
}

TEST(PipelineP3aTest, BindEncodedGuardsSafeAndFallsBackOnOutOfRange) {
  if (!JitInt64Kernels::Available()) {
    GTEST_SKIP() << "LLVM JIT disabled";
  }
  const ScopedEnvVar sync_jit("TINYLAMB_JIT_SYNC", "1");
  const ScopedEnvVar thresh("TINYLAMB_JIT_THRESHOLD_ROWS", "4");
  const ScopedEnvVar max_threads("TINYLAMB_MAX_THREADS", "1");
  const ScopedEnvVar force_tier("TINYLAMB_JIT_TIER", "a");

  const Schema sc("t", {Column("a", ValueType::kInt64)});
  const Expression pred_expr = BinaryExpressionExp(
      BinaryExpressionExp(ColumnValueExp("a"), BinaryOperation::kAdd,
                          ConstantValueExp(Value(int64_t{137}))),
      BinaryOperation::kGreaterThan, ConstantValueExp(Value(int64_t{177})));
  LambLiteralFrame lits;
  const auto fstage = LambFilterStage::Match(pred_expr, sc, &lits);
  ASSERT_TRUE(fstage.has_value());
  ASSERT_NE(fstage->predicate, nullptr);
  const LambScalar& prog = fstage->predicate->program;

  StageProgram::EncodedReadSpec rep_spec;
  rep_spec.kind = StageProgram::EncodedReadKind::kFlat;
  rep_spec.is_f64 = false;
  rep_spec.has_nulls = false;
  const std::array<StageProgram::EncodedReadSpec, 1> rep_specs{rep_spec};

  ZoneMap safe_zm;
  safe_zm.AddNulls(1);
  safe_zm.AddIntRange(0, int64_t{1} << 30, 1);
  const std::array<Guard<const ZoneMap*>, 1> safe_g{
      Guard<const ZoneMap*>(&safe_zm)};
  const size_t nframe =
      std::min<size_t>(lits.words.size(), prog.num_frame_slots);
  const StageInputGuards safe_guards{
      .zone_maps = safe_g,
      .frame_literals = std::span(lits.words).first(nframe)};

  // Use a unique literal (137, 177) so pre-scan guarded lookup is cold.
  ASSERT_FALSE(
      JitEncodedStage::Lookup(prog, rep_specs, /*is_filter=*/true, &safe_guards)
          .has_value());

  constexpr int64_t kRows = PaxChunk::kRowGroupSize;
  auto make_rle_block_db = [&](const std::string& prefix, bool include_oob,
                               std::unique_ptr<Database>* db_out) {
    ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                          Database::Create(prefix + RandomString()));
    auto writer = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->CreateTable(writer, sc));
    for (int64_t i = 0; i < kRows; ++i) {
      int64_t v = (i < kRows / 2) ? 50 : 100;
      if (include_oob && i == kRows - 1) {
        v = std::numeric_limits<int64_t>::max();
      }
      ASSERT_SUCCESS(tbl.Insert(writer.txn_, Row({Value(v)})).GetStatus());
    }
    ASSERT_SUCCESS(writer.PreCommit());
    auto compact = db->BeginContext();
    ASSERT_SUCCESS(db->CompactTableToTlcs(compact, "t"));
    ASSERT_SUCCESS(compact.PreCommit());
    *db_out = std::move(db);
  };

  std::unique_ptr<Database> db0;
  std::unique_ptr<Database> db1;
  const ScopeExit cleanup([&] {
    if (db1) db1->DeleteAll();
    if (db0) db0->DeleteAll();
  });
  ASSERT_NO_FATAL_FAILURE(
      make_rle_block_db("bind_enc_safe_", /*include_oob=*/false, &db0));
  ASSERT_NO_FATAL_FAILURE(
      make_rle_block_db("bind_enc_oob_", /*include_oob=*/true, &db1));

  auto r0 = db0->BeginReadOnlyContext();
  auto r1 = db1->BeginReadOnlyContext();
  ASSIGN_OR_ASSERT_FAIL(Table, t0, db0->GetTable(r0, "t"));
  ASSIGN_OR_ASSERT_FAIL(Table, t1, db1->GetTable(r1, "t"));
  const auto s0 = GetOrBuildLSTableStore(r0.txn_, t0, true, nullptr, false);
  const auto s1 = GetOrBuildLSTableStore(r1.txn_, t1, true, nullptr, false);
  ASSERT_NE(s0, nullptr);
  ASSERT_NE(s1, nullptr);
  ASSERT_EQ(s0->blocks.size(), 1U);
  ASSERT_EQ(s1->blocks.size(), 1U);
  const auto v0 =
      FindPaxPackedView(s0->blocks[0].columns[0].pax_native_bytes, 0);
  const auto v1 =
      FindPaxPackedView(s1->blocks[0].columns[0].pax_native_bytes, 0);
  ASSERT_TRUE(v0.has_value() && v1.has_value());
  ASSERT_FALSE(v0->runs.empty());
  ASSERT_FALSE(v1->runs.empty());

  auto filter =
      relational_detail::CompileScanFilter({pred_expr}, sc, nullptr, false);

  // (a) Safe single-block scan compiles and caches a guarded encoded kernel.
  {
    PipelineContext ctx(&r0, QueryMemoryGrant{}, 1);
    ParallelTableScanSource scan(&t0, sc);
    scan.SetRowFilter({pred_expr}, std::move(filter), {});
    ASSERT_SUCCESS(scan.Open(&ctx));
    DataChunk batch;
    size_t matched = 0;
    for (;;) {
      ASSIGN_OR_ASSERT_FAIL(bool, more,
                            TestNextChunk(scan, &ctx, &batch, kRows));
      if (!more) break;
      matched += batch.Size();
    }
    EXPECT_EQ(matched, static_cast<size_t>(kRows));
    EXPECT_GT(ctx.lamb_encoded_jit_batches.load(), 0U);
    EXPECT_TRUE(JitEncodedStage::Lookup(prog, rep_specs, /*is_filter=*/true,
                                        &safe_guards)
                    .has_value());
  }

  // (b) Combined 2-block scan (safe Block 0 followed by out-of-range Block 1
  //     with identical RLE EncodedReadSpec) must NOT reuse Block 0's guarded
  //     kernel on Block 1 and must report the INT64_MAX + 137 overflow.
  auto combined = std::make_shared<LSTableStore>();
  combined->layout_generation.store(t0.LayoutGeneration());
  combined->first_pid = s0->first_pid;
  combined->total_rows = s0->total_rows + s1->total_rows;
  combined->blocks = {s0->blocks[0], s1->blocks[0]};
  combined->page_ids = {s0->blocks[0].page_id, s1->blocks[0].page_id + 1};
  combined->column_owners = s0->column_owners;
  combined->column_owners.insert(combined->column_owners.end(),
                                 s1->column_owners.begin(),
                                 s1->column_owners.end());
  t0.SetLSTableStore(combined);

  auto filter2 =
      relational_detail::CompileScanFilter({pred_expr}, sc, nullptr, false);
  PipelineContext ctx2(&r0, QueryMemoryGrant{}, 1);
  ParallelTableScanSource scan2(&t0, sc);
  scan2.SetRowFilter({pred_expr}, std::move(filter2), {});
  ASSERT_SUCCESS(scan2.Open(&ctx2));
  DataChunk batch2;
  Status scan_status = Status::kSuccess;
  for (;;) {
    auto more = TestNextChunk(scan2, &ctx2, &batch2, kRows);
    if (!more.HasValue()) {
      scan_status = more.GetStatus();
      break;
    }
    if (!more.Value()) break;
  }
  EXPECT_FALSE(scan_status.ok());

  t0.SetLSTableStore(s0);
  ASSERT_SUCCESS(r1.Abort());
  ASSERT_SUCCESS(r0.Abort());
}

TEST(PipelineP3aTest, DateSelectionMatchesAstAcrossPackedBlocks) {
  CheckProjectedPackedScan("for", false, true);
  CheckProjectedPackedScan("BITWEAVE", true, true);
}

TEST(PipelineP3aTest, WorkerScanEvaluatesArithmeticOnProjectedForColumns) {
  CheckProjectedPackedScan("for");
}

TEST(PipelineP3aTest, LazyScanCombinesFlatAndForKeysAcrossBlocks) {
  CheckProjectedPackedScan("for", true);
}

TEST(PipelineP3aTest, WorkerScanSelectsFromPaxSubregions) {
  for (auto scheme : {"FORBP", "BITWEAVE", "PLAIN", "RLE"}) {
    CheckProjectedPackedScan(scheme);
  }
}

TEST(PipelineP3aTest, WorkerScanSelectsFromPackedNumericDictionaries) {
  for (auto scheme : {"narrowdict", "DICT", "OPDICT"}) {
    CheckProjectedPackedScan(scheme);
  }
}

TEST(PipelineP3aTest, LazyPaxSelectionPreservesPositionsAcrossBlocks) {
  CheckProjectedPackedScan("BITWEAVE", true);
}

void CheckRunMultiplicity(bool rle) {
  SCOPED_TRACE(rle);
  ScopedEnvVar scheme("TINYLAMB_FORCE_SCHEME", rle ? "RLE" : "FOR");
  ScopedEnvVar mmap("TINYLAMB_TLCS_MMAP_LIMIT_BYTES", "16777216");
  ScopedEnvVar parallel("TINYLAMB_DISABLE_PARALLEL_SCAN", nullptr);
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create("run_scan_" + RandomString()));
  const ScopeExit cleanup([&] { db->DeleteAll(); });
  const Schema schema("runs", {Column("x", ValueType::kInt64)});
  // Cross a TLCS block and the parallel slice boundary. The leading
  // partial sums exceed INT64 before cancellation. PAX can store a NULL
  // in the same payload run as zero.
  const int64_t n = rle ? 32791 : 257;
  auto value = [rle](int64_t i) {
    if (rle && i < 1024) return Value(i < 512 ? INT64_MAX : -INT64_MAX);
    if (i % 113 < 3) return Value();
    return Value(rle ? (i / 191 % 3) - 1 : int64_t{7});
  };
  int64_t non_null = 0, sum = 0;
  {
    auto writer = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, table, db->CreateTable(writer, schema));
    for (int64_t i = 0; i < n; ++i) {
      const auto v = value(i);
      ASSERT_SUCCESS(table.Insert(writer.txn_, Row({v})).GetStatus());
      if (!v.IsNull()) {
        ++non_null;
        if (!rle || i >= 1024) sum += v.AsInt64();
      }
    }
    ASSERT_SUCCESS(writer.PreCommit());
  }
  {
    auto compact = db->BeginContext();
    ASSERT_SUCCESS(db->CompactTableToTlcs(compact, "runs"));
    ASSERT_SUCCESS(compact.PreCommit());
  }
  auto reader = db->BeginReadOnlyContext();
  ASSIGN_OR_ASSERT_FAIL(Table, table, db->GetTable(reader, "runs"));
  reader.txn_.SweepCommittedVersionChains();
  PipelineContext ctx(&reader, QueryMemoryGrant{});
  ParallelTableScanSource scan(&table, schema);
  ASSERT_SUCCESS(scan.Open(&ctx));
  ASSIGN_OR_ASSERT_FAIL(bool, with_positions, scan.PrepareMultiplicity(&ctx));
  EXPECT_FALSE(with_positions);
  PipelineWeights weights;
  weights.size = 1;
  DataChunk batch;
  ASSIGN_OR_ASSERT_FAIL(
      bool, first,
      TestPullChunk(scan, &ctx, std::nullopt, &batch, 37, &weights));
  ASSERT_TRUE(first);
  EXPECT_EQ(weights.size, 0U);
  ASSERT_EQ(batch.Size(), 37U);
  ASSERT_SUCCESS(scan.Reset(&ctx));
  scan.SetCapturePositions(false);
  ASSERT_SUCCESS(scan.Open(&ctx));
  ASSIGN_OR_ASSERT_FAIL(bool, allowed, scan.PrepareMultiplicity(&ctx));
  ASSERT_TRUE(allowed);
  {
    Transaction::ScopedThreadStatementDeadline expired(1);
    weights.size = 1;
    auto cancelled =
        TestPullChunk(scan, &ctx, std::nullopt, &batch, 37, &weights);
    EXPECT_EQ(cancelled.GetStatus().GetCode(), StatusCode::kQueryCanceled);
    EXPECT_EQ(weights.size, 0U);
    EXPECT_TRUE(batch.Empty());
  }
  int64_t consumed = 0;
  bool folded = false;
  for (;;) {
    ASSIGN_OR_ASSERT_FAIL(
        bool, more,
        TestPullChunk(scan, &ctx, std::nullopt, &batch, 37, &weights));
    if (!more) break;
    if (weights.size) ASSERT_EQ(weights.size, batch.Size());
    size_t logical = 0;
    for (size_t r = 0; r < batch.Size(); ++r) {
      const uint32_t count = weights.size ? weights.values[r] : 1;
      ASSERT_GT(count, 0U);
      folded |= count > 1;
      logical += count;
      ASSERT_LE(logical, 37U);
      const auto row = batch.RowAt(r);
      for (uint32_t j = 0; j < count; ++j) {
        ASSERT_LT(consumed, n);
        const auto want = value(consumed++);
        ASSERT_EQ(row[0].IsNull(), want.IsNull());
        if (!want.IsNull()) ASSERT_EQ(row[0], want);
      }
    }
  }
  EXPECT_EQ(consumed, n);
  EXPECT_TRUE(folded);
  EXPECT_EQ(weights.size, 0U);
  ASSERT_SUCCESS(scan.Reset(&ctx));

  const auto stats = TableStatistics(schema).ScaleToRows(kParallelScanMinRows);
  const auto source = std::make_shared<FullScanPlan>(table, stats);
  using enum AggregationType;
  auto agg = std::make_shared<HashAggregatePlan>(
      source,
      std::vector<NamedExpression>{
          {"sum", AggregateExpressionExp(kSum, ColumnValueExp("x"))},
          {"count", AggregateExpressionExp(kCount, ColumnValueExp("x"))},
          {"rows", AggregateExpressionExp(kCount, ColumnValueExp("*"))},
          {"lo", AggregateExpressionExp(kMin, ColumnValueExp("x"))},
          {"hi", AggregateExpressionExp(kMax, ColumnValueExp("x"))}});
  auto& memory = ProcessMemoryBudget::Global();
  const bool previous = memory.AlwaysSpillEnabled();
  const ScopeExit restore([&] { memory.SetTestAlwaysSpill(previous); });
  for (bool spill : {false, true}) {
    for (size_t dop : {1U, 3U}) {
      SCOPED_TRACE(spill);
      SCOPED_TRACE(dop);
      memory.SetTestAlwaysSpill(spill);
      PipelineLoweringOptions opts;
      opts.capture_explain = true;
      opts.requested_dop = dop;
      ASSIGN_OR_ASSERT_FAIL(
          Executor, exec, PipelineLowering::LowerToExecutor(agg, reader, opts));
      const auto result = DrainExecutor(exec.get());

      ASSERT_SUCCESS(exec->GetStatus());
      ASSERT_EQ(result.size(), 1U);
      EXPECT_EQ(result[0], Row({Value(sum), Value(non_null), Value(n),
                                Value(rle ? -INT64_MAX : int64_t{7}),
                                Value(rle ? INT64_MAX : int64_t{7})}));
      std::ostringstream dump;
      exec->Dump(dump, 0);
      if (!spill) {
        EXPECT_NE(
            dump.str().find("represented_rows=" + std::to_string(n) + "]"),
            std::string::npos)
            << dump.str();
      }
    }
  }
  ASSERT_SUCCESS(reader.Abort());
}

TEST(PipelineP3aTest, PackedRleFeedsWeightedReductionAndSpill) {
  CheckRunMultiplicity(true);
}

TEST(PipelineP3aTest, ConstantForFeedsWeightedReductionAndSpill) {
  CheckRunMultiplicity(false);
}

void CheckRunColumns(bool rle) {
  ScopedEnvVar scheme("TINYLAMB_FORCE_SCHEME", rle ? "RLE" : "FOR");
  ScopedEnvVar mmap("TINYLAMB_TLCS_MMAP_LIMIT_BYTES", "16777216");
  ScopedEnvVar parallel("TINYLAMB_DISABLE_PARALLEL_SCAN", nullptr);
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create("run_columns_" + RandomString()));
  const ScopeExit cleanup([&] { db->DeleteAll(); });
  const Schema schema("runs", {Column("x", ValueType::kInt64),
                               Column("unused", ValueType::kInt64),
                               Column("y", ValueType::kInt64)});
  // NULLs split zero-valued payload runs independently. In FOR mode the
  // constant first column alone cannot justify folding the second column.
  auto x = [rle](int64_t i) {
    if (!rle) return Value(7);
    return i % 113 < 3 ? Value() : Value((i / 191 % 3) - 1);
  };
  auto y = [rle](int64_t i) {
    if (!rle) return Value(i);
    return i % 89 < 5 ? Value() : Value((i / 73 % 7) - 3);
  };
  constexpr int64_t n = 4123;
  int64_t sx = 0, sy = 0, cy = 0;
  {
    auto writer = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, table, db->CreateTable(writer, schema));
    for (int64_t i = 0; i < n; ++i) {
      const Row row({x(i), Value(9), y(i)});
      ASSERT_SUCCESS(table.Insert(writer.txn_, row).GetStatus());
      if (!row[0].IsNull()) sx += row[0].AsInt64();
      if (!row[2].IsNull()) {
        sy += row[2].AsInt64();
        ++cy;
      }
    }
    ASSERT_SUCCESS(writer.PreCommit());
  }
  {
    auto compact = db->BeginContext();
    ASSERT_SUCCESS(db->CompactTableToTlcs(compact, "runs"));
    ASSERT_SUCCESS(compact.PreCommit());
  }
  auto reader = db->BeginReadOnlyContext();
  ASSIGN_OR_ASSERT_FAIL(Table, table, db->GetTable(reader, "runs"));
  reader.txn_.SweepCommittedVersionChains();
  PipelineContext ctx(&reader, QueryMemoryGrant{});
  ParallelTableScanSource scan(
      &table, Schema("runs", {schema.GetColumn(0), schema.GetColumn(2)}),
      std::vector<slot_t>{0, 2});
  scan.SetCapturePositions(false);
  ASSERT_SUCCESS(scan.Open(&ctx));

  PipelineWeights weights;
  DataChunk batch;
  int64_t consumed = 0;
  bool folded = false;
  for (;;) {
    ASSIGN_OR_ASSERT_FAIL(
        bool, more,
        TestPullChunk(scan, &ctx, std::nullopt, &batch, 137, &weights));
    if (!more) break;
    if (weights.size) {
      ASSERT_EQ(weights.size, batch.Size());
    }
    const auto first = consumed;
    for (size_t r = 0; r < batch.Size(); ++r) {
      const auto row = batch.RowAt(r);
      const uint32_t count = weights.size ? weights.values[r] : 1;
      ASSERT_GT(count, 0U);
      folded |= count > 1;
      for (uint32_t j = 0; j < count; ++j, ++consumed)
        ASSERT_EQ(row, Row({x(consumed), y(consumed)}));
    }
    ASSERT_LE(consumed - first, 137);
  }
  EXPECT_EQ(consumed, n);
  EXPECT_EQ(folded, rle);
  ASSERT_SUCCESS(scan.Reset(&ctx));

  const auto stats = TableStatistics(schema).ScaleToRows(kParallelScanMinRows);
  const auto source = std::make_shared<FullScanPlan>(table, stats);
  using enum AggregationType;
  auto agg = std::make_shared<HashAggregatePlan>(
      source,
      std::vector<NamedExpression>{
          {"sx", AggregateExpressionExp(kSum, ColumnValueExp("x"))},
          {"sy", AggregateExpressionExp(kSum, ColumnValueExp("y"))},
          {"cy", AggregateExpressionExp(kCount, ColumnValueExp("y"))},
          {"rows", AggregateExpressionExp(kCount, ColumnValueExp("*"))}});
  auto& memory = ProcessMemoryBudget::Global();
  const bool previous = memory.AlwaysSpillEnabled();
  const ScopeExit restore([&] { memory.SetTestAlwaysSpill(previous); });
  for (bool spill : {false, true}) {
    memory.SetTestAlwaysSpill(spill);
    PipelineLoweringOptions opts;
    opts.capture_explain = true;
    opts.requested_dop = 3;
    ASSIGN_OR_ASSERT_FAIL(Executor, exec,
                          PipelineLowering::LowerToExecutor(agg, reader, opts));
    const auto result = DrainExecutor(exec.get());

    ASSERT_SUCCESS(exec->GetStatus());
    ASSERT_EQ(result.size(), 1U);
    EXPECT_EQ(result[0], Row({Value(sx), Value(sy), Value(cy), Value(n)}));
    if (!spill) {
      std::ostringstream dump;
      exec->Dump(dump, 0);
      EXPECT_EQ(dump.str().find(" represented_rows=") != std::string::npos, rle)
          << dump.str();
    }
  }
  ASSERT_SUCCESS(reader.Abort());
}

TEST(PipelineP3aTest, StaggeredRunColumnsFeedWeightedReductionAndSpill) {
  CheckRunColumns(true);
}

TEST(PipelineP3aTest, NonconstantForColumnRequiresPlainReduction) {
  CheckRunColumns(false);
}

TEST(PipelineP3aTest, ParallelTlcsRangesSurviveResetAndPartialLastMorsel) {
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create("tlcs_ranges_" + RandomString()));
  const ScopeExit cleanup([&] { db->DeleteAll(); });
  const Schema schema("ranges", {Column("k", ValueType::kInt64),
                                 Column("s", ValueType::kVarChar)});
  constexpr size_t n = 65537;
  {
    auto writer = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, table, db->CreateTable(writer, schema));
    for (size_t i = 0; i < n; ++i) {
      ASSERT_SUCCESS(
          table
              .Insert(writer.txn_, Row({Value(static_cast<int64_t>(i)),
                                        Value(std::string(80, 'x'))}))
              .GetStatus());
    }
    ASSERT_SUCCESS(writer.PreCommit());
  }
  {
    auto compact = db->BeginContext();
    ASSERT_SUCCESS(db->CompactTableToTlcs(compact, "ranges"));
    ASSERT_SUCCESS(compact.PreCommit());
  }
  auto reader = db->BeginReadOnlyContext();
  ASSIGN_OR_ASSERT_FAIL(Table, table, db->GetTable(reader, "ranges"));
  auto file = table.GetBackingTlcsStore();
  ASSERT_NE(file, nullptr);
  ASSERT_GT(file->BlockCount(), 2U);
  reader.txn_.SweepCommittedVersionChains();
  table.SetLSTableStore(nullptr);
  table.SetProjectedLSTableStore(nullptr);
  (void)table.EvictIdleColumnarHeadroom(SIZE_MAX);
  (void)file->EvictDecodedCacheForTest(SIZE_MAX);
  ASSERT_EQ(file->ResidentStore(), nullptr);
  table.NoteLSTableCapacityRejected(table.LayoutGeneration());
  PipelineContext ctx(&reader, QueryMemoryGrant{}, 4);
  ParallelTableScanSource scan(&table, schema, std::nullopt, {}, 2);

  for (size_t workers : {4U, 1U}) {
    ASSERT_EQ(scan.MaxParallelWorkers(&ctx), (file->BlockCount() + 1) / 2);
    ASSERT_SUCCESS(scan.OpenParallel(&ctx, workers));
    std::ostringstream report;
    scan.DumpExplain(report, 0);
    ASSERT_NE(report.str().find("ranges=tlcs"), std::string::npos)
        << report.str();
    std::vector<int> seen(n);
    for (size_t w = 0; w < workers; ++w) {
      DataChunk batch;
      for (;;) {
        ASSIGN_OR_ASSERT_FAIL(bool, more,
                              TestNextChunkParallel(scan, &ctx, w, &batch, 37));
        if (!more) break;
        for (size_t r = 0; r < batch.Size(); ++r) {
          auto key = static_cast<size_t>(batch.RowAt(r)[0].AsInt64());
          ASSERT_LT(key, n);
          ++seen[key];
        }
      }
    }
    EXPECT_EQ(std::ranges::count(seen, 1), n);
    ASSERT_SUCCESS(scan.Reset(&ctx));
  }
  ASSERT_SUCCESS(reader.Abort());
}

TEST(PipelineP3aTest,
     PartialColumnarScanContinuesPinnedSnapshotAfterForeignWrite) {
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create("p3a_scan_chain_" + RandomString()));
  const ScopeExit cleanup([&] { db->DeleteAll(); });
  const Schema schema("facts", {Column("k", ValueType::kInt64)});
  const Schema other_schema("flags", {Column("flag", ValueType::kInt64)});
  auto seed = db->BeginContext();
  ASSIGN_OR_ASSERT_FAIL(Table, facts, db->CreateTable(seed, schema));
  ASSIGN_OR_ASSERT_FAIL(Table, flags, db->CreateTable(seed, other_schema));
  ASSIGN_OR_ASSERT_FAIL(RowPosition, flag,
                        flags.Insert(seed.txn_, Row({Value(0)})));
  std::vector<RowPosition> positions;
  for (int64_t i = 0; i < 4096; ++i) {
    ASSIGN_OR_ASSERT_FAIL(RowPosition, pos,
                          facts.Insert(seed.txn_, Row({Value(i)})));
    positions.push_back(pos);
  }
  ASSERT_SUCCESS(seed.PreCommit());
  auto reader = db->BeginReadOnlyContext();
  const auto store = BuildLSTableStore(reader.txn_, facts);
  ASSERT_TRUE(store);
  ASSERT_GT(store->blocks.size(), 1U);
  ASSERT_GT(store->blocks.front().row_count, 7U);
  const relational_detail::ColumnarSnapshotGuard snapshot{
      facts.LayoutGeneration(), facts.FirstPageId()};
  ASSERT_TRUE(snapshot.AllVisible(facts, reader.txn_));
  PipelineContext ctx(&reader, QueryMemoryGrant{}, 1);
  ParallelTableScanSource scan(&facts, schema), blocked(&facts, schema);
  DataChunk batch;
  for (auto* source : {&blocked, &scan}) {
    ASSERT_SUCCESS(source->OpenParallel(&ctx, 1));
    ASSIGN_OR_ASSERT_FAIL(bool, more,
                          TestNextChunkParallel(*source, &ctx, 0, &batch, 7));
    ASSERT_TRUE(more);
    ASSERT_EQ(batch.Size(), 7U);
  }
  auto writer = db->BeginContext();
  ASSERT_SUCCESS(flags.Update(writer.txn_, flag, Row({Value(1)})).GetStatus());
  ASSERT_FALSE(snapshot.AllVisible(facts, reader.txn_));
  ASSERT_TRUE(reader.txn_.HasPageVersionChains(flag.page_id));
  ASSERT_FALSE(reader.txn_.HasPageVersionChains(facts.FirstPageId()));

  size_t seen = 0;
  for (;;) {
    for (size_t r = 0; r < batch.Size(); ++r) {
      ASSERT_LT(seen, positions.size());
      EXPECT_EQ(batch.PositionAt(r), positions[seen]);
      EXPECT_EQ(batch.RowAt(r)[0], Value(static_cast<int64_t>(seen)));
      ++seen;
    }
    ASSIGN_OR_ASSERT_FAIL(bool, more,
                          TestNextChunkParallel(scan, &ctx, 0, &batch, 37));
    if (!more) break;
    ASSERT_FALSE(batch.Empty());
  }

  EXPECT_EQ(seen, positions.size());
  ASSERT_SUCCESS(scan.Reset(&ctx));
  // A foreign write-intent on the very same block cannot mutate the pinned,
  // immutable eager LSTableStore or commit before reader's snapshot, so the
  // partially consumed read-only worker continues to the end of its snapshot.
  ASSERT_TRUE(writer.txn_.AddWriteSet(positions.front()));
  ASSERT_TRUE(snapshot.MatchesLayout(facts));
  ASSERT_TRUE(reader.txn_.HasPageVersionChains(facts.FirstPageId()));
  size_t blocked_seen = 7;
  for (;;) {
    ASSIGN_OR_ASSERT_FAIL(bool, more,
                          TestNextChunkParallel(blocked, &ctx, 0, &batch, 37));
    if (!more) break;
    ASSERT_FALSE(batch.Empty());
    for (size_t r = 0; r < batch.Size(); ++r) {
      ASSERT_LT(blocked_seen, positions.size());
      EXPECT_EQ(batch.PositionAt(r), positions[blocked_seen]);
      EXPECT_EQ(batch.RowAt(r)[0], Value(static_cast<int64_t>(blocked_seen)));
      ++blocked_seen;
    }
  }
  EXPECT_EQ(blocked_seen, positions.size());
  ASSERT_SUCCESS(blocked.Reset(&ctx));
  ASSERT_SUCCESS(writer.Abort());
  ASSERT_SUCCESS(reader.Abort());
}

TEST(PipelineP3aTest, ParallelTableScanSourceLsTableFastPathAndMvccFallback) {
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create("p3a_ptss_lstable_" + RandomString()));
  const ScopeExit cleanup([&] { db->DeleteAll(); });
  const Schema schema(
      "t", {Column("k", ValueType::kInt64), Column("d", ValueType::kDate),
            Column("f", ValueType::kDouble), Column("s", ValueType::kVarChar)});
  Table tbl;
  std::optional<RowPosition> first_pos;
  {
    TransactionContext wctx = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, created, db->CreateTable(wctx, schema));
    tbl = std::move(created);
    for (int64_t i = 0; i < 600; ++i) {
      const bool is_null = (i % 7 == 0);
      Row r({Value(i), is_null ? Value() : Value::DateFromDays(1000 + i),
             is_null ? Value() : Value(static_cast<double>(i) * 0.5),
             is_null ? Value() : Value("s_" + std::to_string(i))});
      ASSIGN_OR_ASSERT_FAIL(RowPosition, pos, tbl.Insert(wctx.txn_, r));
      if (!first_pos.has_value()) {
        first_pos = pos;
      }
    }
    ASSERT_EQ(wctx.PreCommit(), Status::kSuccess);
  }

  TransactionContext ro = db->BeginReadOnlyContext();
  TableStatistics ts(schema);
  ASSERT_EQ(ts.Update(ro.txn_, tbl), Status::kSuccess);
  auto scan = std::make_shared<FullScanPlan>(tbl, ts);
  Expression pred = BinaryExpressionExp(ColumnValueExp("k"),
                                        BinaryOperation::kGreaterThanEquals,
                                        ConstantValueExp(Value(int64_t{100})));
  auto sel = std::make_shared<SelectionPlan>(scan, pred, ts);
  PipelineLoweringOptions opts;
  opts.capture_explain = true;
  opts.requested_dop = 4;
  ASSIGN_OR_ASSERT_FAIL(PipelineGraph, graph,
                        PipelineLowering::Lower(sel, ro, opts));
  std::ostringstream explain_oss;
  PipelineExecutor exec(&ro, std::move(graph));
  exec.Dump(explain_oss, 0);
  const std::vector<Row> rows = DrainExecutor(&exec);

  ASSERT_EQ(exec.GetStatus(), Status::kSuccess);
  EXPECT_NE(explain_oss.str().find("FullScan: t"), std::string::npos)
      << explain_oss.str();
  EXPECT_NE(explain_oss.str().find("Selection: ("), std::string::npos)
      << explain_oss.str();
  ASSERT_EQ(rows.size(), 500U);
  int64_t sum_k = 0;
  size_t null_cnt = 0;
  for (const Row& r : rows) {
    sum_k += r[0].AsInt64();
    if (r[1].IsNull()) {
      ++null_cnt;
      EXPECT_TRUE(r[2].IsNull());
      EXPECT_TRUE(r[3].IsNull());
    }
  }
  EXPECT_EQ(sum_k, (100 + 599) * 500 / 2);
  EXPECT_GT(null_cnt, 0U);
  EXPECT_EQ(ro.Abort(), Status::kSuccess);

  TransactionContext ro2 = db->BeginReadOnlyContext();
  const relational_detail::ColumnarSnapshotGuard snapshot{
      tbl.LayoutGeneration(), tbl.FirstPageId()};
  ASSERT_TRUE(snapshot.AllVisible(tbl, ro2.txn_));
  auto stale = snapshot;
  ++stale.generation;
  EXPECT_FALSE(stale.AllVisible(tbl, ro2.txn_));
  stale = snapshot;
  ++stale.first_pid;
  EXPECT_FALSE(stale.AllVisible(tbl, ro2.txn_));

  ParallelTableScanSource direct_src(&tbl, schema);
  PipelineContext pctx2(&ro2, QueryMemoryGrant(), 1);
  ASSERT_EQ(direct_src.OpenParallel(&pctx2, 1), Status::kSuccess);
  DataChunk batch;
  size_t scanned = 0;
  ASSIGN_OR_ASSERT_FAIL(
      bool, got_first,
      TestNextChunkParallel(direct_src, &pctx2, 0, &batch, kDefaultVectorSize));
  ASSERT_TRUE(got_first);
  scanned += batch.Size();

  ASSERT_TRUE(first_pos.has_value());
  if (!first_pos.has_value()) {
    return;
  }
  TransactionContext mut_ctx = db->BeginContext();
  ASSERT_EQ(tbl.Update(mut_ctx.txn_, *first_pos,
                       Row({Value(int64_t{999}), Value::DateFromDays(1),
                            Value(1.5), Value("updated")}))
                .GetStatus(),
            Status::kSuccess);
  EXPECT_FALSE(snapshot.AllVisible(tbl, mut_ctx.txn_));
  ASSERT_EQ(mut_ctx.PreCommit(), Status::kSuccess);
  EXPECT_FALSE(snapshot.AllVisible(tbl, ro2.txn_));

  while (true) {
    ASSIGN_OR_ASSERT_FAIL(bool, has_more,
                          TestNextChunkParallel(direct_src, &pctx2, 0, &batch,
                                                kDefaultVectorSize));
    if (!has_more) {
      break;
    }
    scanned += batch.Size();
  }

  EXPECT_EQ(scanned, 600U);
  EXPECT_EQ(ro2.Abort(), Status::kSuccess);
}

TEST(PipelineP3aTest, VectorSourcesReleaseGrantAndStorageOnLastWorkerEof) {
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create("p3a_vec_release_" + RandomString()));
  const ScopeExit cleanup([&] { db->DeleteAll(); });
  TransactionContext ro = db->BeginReadOnlyContext();
  const Schema schema("s", {Column("a", ValueType::kInt64)});

  ASSIGN_OR_ASSERT_FAIL(QueryMemoryGrant, chunk_grant,
                        QueryMemoryCoordinator::Global().AcquireGrant(
                            size_t{256} << 10, size_t{64} << 10));
  auto c_guard = std::make_optional(chunk_grant.TrackActiveConsumer());
  QueryMemoryGrant::LocalBatchCache c_cache(&chunk_grant, size_t{16} << 10);
  ASSERT_TRUE(c_cache.Reserve(size_t{16} << 10));
  std::vector<DataChunk> chunks;
  for (int c = 0; c < 3; ++c) {
    DataChunk dc(schema, 4);
    for (int i = 0; i < 4; ++i) {
      dc.Append(Row({Value(int64_t{(c * 4) + i})}));
    }
    chunks.push_back(std::move(dc));
  }
  TileVectorSource chunk_src(MakeTestTiles(chunks), "Chunks",
                             std::move(c_guard), std::move(c_cache));
  PipelineContext c_pctx(&ro, QueryMemoryGrant(), 2);
  ASSERT_EQ(chunk_src.OpenParallel(&c_pctx, 2), Status::kSuccess);
  DataChunk out;
  while (true) {
    ASSIGN_OR_ASSERT_FAIL(
        bool, ok, TestNextChunkParallel(chunk_src, &c_pctx, 0, &out, 4));
    if (!ok) {
      break;
    }
  }
  const size_t active_before_last = chunk_grant.ActiveConsumerCount();
  while (true) {
    ASSIGN_OR_ASSERT_FAIL(
        bool, ok, TestNextChunkParallel(chunk_src, &c_pctx, 1, &out, 4));
    if (!ok) {
      break;
    }
  }

  EXPECT_EQ(active_before_last, 1U);
  EXPECT_EQ(chunk_grant.ActiveConsumerCount(), 0U);
  EXPECT_EQ(chunk_grant.UsedBytes(), 0U);

  ASSIGN_OR_ASSERT_FAIL(QueryMemoryGrant, row_grant,
                        QueryMemoryCoordinator::Global().AcquireGrant(
                            size_t{256} << 10, size_t{64} << 10));
  auto r_guard = std::make_optional(row_grant.TrackActiveConsumer());
  QueryMemoryGrant::LocalBatchCache r_cache(&row_grant, size_t{16} << 10);
  ASSERT_TRUE(r_cache.Reserve(size_t{16} << 10));
  std::vector<Row> rows;
  rows.reserve(8);
  for (int i = 0; i < 8; ++i) {
    rows.emplace_back(std::vector<Value>{Value(int64_t{i})});
  }
  RowVectorSource row_src(std::move(rows), "Rows", std::move(r_guard),
                          std::move(r_cache));
  PipelineContext r_pctx(&ro, QueryMemoryGrant(), 2);
  ASSERT_EQ(row_src.OpenParallel(&r_pctx, 2), Status::kSuccess);
  while (true) {
    ASSIGN_OR_ASSERT_FAIL(bool, ok,
                          TestNextChunkParallel(row_src, &r_pctx, 0, &out, 4));
    if (!ok) {
      break;
    }
  }
  const size_t row_active_before_last = row_grant.ActiveConsumerCount();
  while (true) {
    ASSIGN_OR_ASSERT_FAIL(bool, ok,
                          TestNextChunkParallel(row_src, &r_pctx, 1, &out, 4));
    if (!ok) {
      break;
    }
  }

  EXPECT_EQ(row_active_before_last, 1U);
  EXPECT_EQ(row_grant.ActiveConsumerCount(), 0U);
  EXPECT_EQ(row_grant.UsedBytes(), 0U);
  EXPECT_EQ(ro.Abort(), Status::kSuccess);
}

TEST(PipelineP3aTest,
     TryFuseFilterStageAggregateSkipsTrailingRenameOpAndFormatsExplain) {
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create("p3a_rename_fuse_" + RandomString()));
  const ScopeExit cleanup([&] { db->DeleteAll(); });
  TransactionContext ro = db->BeginReadOnlyContext();
  const Schema base_schema(
      "t", {Column("hi_key", ValueType::kInt64), Column("c", ValueType::kInt64),
            Column("s1", ValueType::kInt64)});
  std::vector<Row> rows;
  rows.reserve(100);
  for (int64_t i = 0; i < 100; ++i) {
    rows.emplace_back(
        std::vector<Value>{Value(i), Value((i % 10) + 1), Value(i * 2)});
  }
  auto vals = std::make_shared<ValuesPlan>(base_schema, std::move(rows));
  auto proj = std::make_shared<ProjectionPlan>(
      vals, std::vector<NamedExpression>{{"hi_key", ColumnValueExp("hi_key")},
                                         {"c", ColumnValueExp("c")},
                                         {"s1", ColumnValueExp("s1")}});
  auto rename = std::make_shared<RelationRenamePlan>(proj, "g", "t");
  AggregatePayload payload;
  payload.aggregates = {
      {"cnt",
       AggregateExpressionExp(AggregationType::kCount, ColumnValueExp("*"))},
      {"sum_s1",
       AggregateExpressionExp(AggregationType::kSum, ColumnValueExp("s1"))},
      {"max_c",
       AggregateExpressionExp(AggregationType::kMax, ColumnValueExp("c"))}};
  auto agg = std::make_shared<AggregationPlan>(rename, std::move(payload),
                                               AggregationStrategy::kHash);
  PipelineLoweringOptions opts;
  opts.capture_explain = true;

  ASSIGN_OR_ASSERT_FAIL(PipelineGraph, graph,
                        PipelineLowering::Lower(agg, ro, opts));
  ASSERT_EQ(graph.stages.size(), 2U);
  EXPECT_FALSE(graph.stages[0].operators.empty());
  EXPECT_NE(dynamic_cast<OocGroupAggSink*>(graph.stages[0].sink.get()),
            nullptr);
  std::ostringstream oss;
  PipelineExecutor exec(&ro, std::move(graph));
  exec.Dump(oss, 0);
  const std::vector<Row> out = DrainExecutor(&exec);

  EXPECT_EQ(oss.str().find("-scalar"), std::string::npos) << oss.str();
  EXPECT_NE(oss.str().find("Aggregate strategy=scalar"), std::string::npos)
      << oss.str();
  ASSERT_EQ(exec.GetStatus(), Status::kSuccess);
  ASSERT_EQ(out.size(), 1U);
  EXPECT_EQ(out[0][0].AsInt64(), 100);
  EXPECT_EQ(out[0][1].AsInt64(), 9900);
  EXPECT_EQ(out[0][2].AsInt64(), 10);
  EXPECT_EQ(ro.Abort(), Status::kSuccess);
}

TEST(PipelineP3aTest, CompactGroupAggHandlesDoubleKeysNanNegZeroAndNull) {
  const Schema in_schema(
      "t", {Column("d", ValueType::kDouble), Column("s", ValueType::kVarChar),
            Column("v", ValueType::kInt64)});
  const Schema out_schema(
      "g", {Column("d", ValueType::kDouble), Column("s", ValueType::kVarChar),
            Column("sum_v", ValueType::kInt64)});
  const double qnan = std::numeric_limits<double>::quiet_NaN();
  std::vector<Row> rows{
      Row({Value(0.0), Value("a"), Value(int64_t{10})}),
      Row({Value(-0.0), Value("a"), Value(int64_t{20})}),
      Row({Value(qnan), Value("b"), Value(int64_t{3})}),
      Row({Value(-qnan), Value("b"), Value(int64_t{7})}),
      Row({Value(), Value("c"), Value(int64_t{5})}),
      Row({Value(), Value("c"), Value(int64_t{6})}),
      Row({Value(1.5), Value("d"), Value(int64_t{100})}),
  };
  DataChunk chunk;
  chunk.Initialize(in_schema);
  for (const Row& r : rows) {
    chunk.Append(r);
  }

  std::vector<Expression> group_keys{ColumnValueExp("d"), ColumnValueExp("s")};
  Expression sum_expr =
      AggregateExpressionExp(AggregationType::kSum, ColumnValueExp("v"));
  std::vector<const AggregateExpression*> aggs{
      &sum_expr->AsAggregateExpression()};

  OocGroupAggSink sink(in_schema, group_keys, aggs, out_schema);
  PipelineContext pctx(nullptr, QueryMemoryGrant(), 1);
  ASSERT_EQ(sink.Init(&pctx, 1), Status::kSuccess);
  ASSERT_EQ(TestConsumeChunk(sink, &pctx, 0, chunk), Status::kSuccess);
  ASSERT_EQ(sink.Combine(&pctx), Status::kSuccess);
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<PipelineSource>, out_src,
                        sink.Finalize(&pctx));
  ASSERT_EQ(out_src->Open(&pctx), Status::kSuccess);

  std::vector<Row> result;
  DataChunk out_chunk;
  while (true) {
    ASSIGN_OR_ASSERT_FAIL(bool, has_more,
                          TestNextChunk(*out_src, &pctx, &out_chunk, 64));
    if (!has_more) {
      break;
    }
    for (size_t i = 0; i < out_chunk.Size(); ++i) {
      result.push_back(out_chunk.RowAt(i));
    }
    out_chunk.Reset();
  }

  ASSERT_EQ(result.size(), 4U);
  bool saw_zero = false, saw_nan = false, saw_null = false, saw_pos = false;
  for (const Row& r : result) {
    if (r[0].IsNull()) {
      saw_null = true;
      EXPECT_EQ(r[1], Value("c"));
      EXPECT_EQ(r[2], Value(int64_t{11}));
    } else if (std::isnan(r[0].value.double_value)) {
      saw_nan = true;
      EXPECT_EQ(r[1], Value("b"));
      EXPECT_EQ(r[2], Value(int64_t{10}));
    } else if (r[0].value.double_value == 0.0) {
      saw_zero = true;
      EXPECT_FALSE(std::signbit(r[0].value.double_value));
      EXPECT_EQ(r[1], Value("a"));
      EXPECT_EQ(r[2], Value(int64_t{30}));
    } else {
      saw_pos = true;
      EXPECT_DOUBLE_EQ(r[0].value.double_value, 1.5);
      EXPECT_EQ(r[1], Value("d"));
      EXPECT_EQ(r[2], Value(int64_t{100}));
    }
  }
  EXPECT_TRUE(saw_zero && saw_nan && saw_null && saw_pos);
}

TEST(PipelineP3aTest, CompactGroupAggAdaptiveDenseSpanAndSaltedHashDemotion) {
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create("p3a_k2_dense_" + RandomString()));
  const ScopeExit cleanup([&] { db->DeleteAll(); });
  auto ro = db->BeginReadOnlyContext();

  const Schema in_schema(
      "t", {Column("k", ValueType::kInt64), Column("v", ValueType::kInt64)});
  const Schema out_schema(
      "g", {Column("k", ValueType::kInt64), Column("sum_v", ValueType::kInt64),
            Column("cnt", ValueType::kInt64)});
  const auto sum_expr =
      AggregateExpressionExp(AggregationType::kSum, ColumnValueExp("v"));
  const auto cnt_expr =
      AggregateExpressionExp(AggregationType::kCount, ColumnValueExp("*"));

  {
    OpBudgetOverrideGuard guard(12ULL << 10);
    ASSIGN_OR_ASSERT_FAIL(QueryMemoryGrant, grant,
                          QueryMemoryCoordinator::Global().AcquireGrant(
                              12ULL << 10, 12ULL << 10));
    std::unordered_map<int64_t, std::pair<int64_t, int64_t>> expected;
    int64_t expected_null_sum = 0;
    int64_t expected_null_cnt = 0;
    std::vector<Row> result;
    {
      PipelineContext pctx(&ro, std::move(grant), 1);
      {
        auto sink = std::make_shared<OocGroupAggSink>(
            in_schema, std::vector<Expression>{ColumnValueExp("k")},
            std::vector<Expression>{sum_expr, cnt_expr}, out_schema, "K2Dense");
        ASSERT_EQ(sink->Init(&pctx, 1), Status::kSuccess);

        DataChunk dense_chunk(in_schema, 128);
        for (int64_t i = 0; i < 64; ++i) {
          const int64_t k = 100 + i;
          dense_chunk.Append(Row({Value(k), Value(i + 1)}));
          expected[k].first += i + 1;
          expected[k].second += 1;
        }
        ASSERT_EQ(TestConsumeChunk(*sink, &pctx, 0, dense_chunk),
                  Status::kSuccess);

        DataChunk demote_chunk(in_schema, 256);
        demote_chunk.Append(Row({Value(int64_t{500000}), Value(int64_t{42})}));
        expected[500000].first += 42;
        expected[500000].second += 1;
        demote_chunk.Append(Row({Value(), Value(int64_t{9})}));
        expected_null_sum += 9;
        expected_null_cnt += 1;
        for (int64_t i = 0; i < 160; ++i) {
          const int64_t k = 100 + (i % 96);
          const int64_t v = i * 3 + 1;
          demote_chunk.Append(Row({Value(k), Value(v)}));
          expected[k].first += v;
          expected[k].second += 1;
        }
        ASSERT_EQ(TestConsumeChunk(*sink, &pctx, 0, demote_chunk),
                  Status::kSuccess);
        ASSERT_EQ(sink->Combine(&pctx), Status::kSuccess);
        ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<PipelineSource>, out_src,
                              sink->Finalize(&pctx));
        ASSERT_EQ(out_src->Open(&pctx), Status::kSuccess);
        DataChunk out_chunk;
        while (true) {
          ASSIGN_OR_ASSERT_FAIL(bool, more,
                                TestNextChunk(*out_src, &pctx, &out_chunk, 64));
          if (!more) break;
          for (size_t r = 0; r < out_chunk.Size(); ++r) {
            result.push_back(out_chunk.RowAt(r));
          }
          out_chunk.Reset();
        }
      }

      EXPECT_EQ(pctx.grant.UsedBytes(), 0U);
    }
    ASSERT_EQ(result.size(), expected.size() + 1U);
    bool seen_null = false;
    for (const Row& r : result) {
      if (r[0].IsNull()) {
        seen_null = true;
        EXPECT_EQ(r[1].AsInt64(), expected_null_sum);
        EXPECT_EQ(r[2].AsInt64(), expected_null_cnt);
      } else {
        const auto it = expected.find(r[0].AsInt64());
        ASSERT_NE(it, expected.end());
        EXPECT_EQ(r[1].AsInt64(), it->second.first);
        EXPECT_EQ(r[2].AsInt64(), it->second.second);
      }
    }
    EXPECT_TRUE(seen_null);
  }

  // Multi-key VarChar path exercises C++ 16-bit bucket_salts probing + rehash.
  const Schema str_in_schema(
      "ts", {Column("s", ValueType::kVarChar), Column("v", ValueType::kInt64)});
  const Schema str_out_schema("gs", {Column("s", ValueType::kVarChar),
                                     Column("sum_v", ValueType::kInt64)});
  std::unordered_map<std::string, int64_t> expected_str;
  auto sink = std::make_shared<OocGroupAggSink>(
      str_in_schema, std::vector<Expression>{ColumnValueExp("s")},
      std::vector<Expression>{sum_expr}, str_out_schema, "K2SaltedStr");
  PipelineContext pctx(&ro, QueryMemoryGrant(), 1);
  ASSERT_EQ(sink->Init(&pctx, 1), Status::kSuccess);
  DataChunk str_chunk(str_in_schema, 512);
  for (int i = 0; i < 400; ++i) {
    const std::string key =
        (i % 2 == 0 ? "short_" : "long_arena_key_") + std::to_string(i % 120);
    const int64_t val = i + 1;
    str_chunk.Append(Row({Value(std::string(key)), Value(val)}));
    expected_str[key] += val;
  }
  ASSERT_EQ(TestConsumeChunk(*sink, &pctx, 0, str_chunk), Status::kSuccess);
  ASSERT_EQ(sink->Combine(&pctx), Status::kSuccess);
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<PipelineSource>, str_out,
                        sink->Finalize(&pctx));
  ASSERT_EQ(str_out->Open(&pctx), Status::kSuccess);
  DataChunk out_chunk;
  std::vector<Row> str_rows;
  while (true) {
    ASSIGN_OR_ASSERT_FAIL(bool, more,
                          TestNextChunk(*str_out, &pctx, &out_chunk, 64));
    if (!more) break;
    for (size_t r = 0; r < out_chunk.Size(); ++r) {
      str_rows.push_back(out_chunk.RowAt(r));
    }
    out_chunk.Reset();
  }

  ASSERT_EQ(str_rows.size(), expected_str.size());
  for (const Row& r : str_rows) {
    const auto it = expected_str.find(std::string(r[0].AsStringView()));
    ASSERT_NE(it, expected_str.end());
    EXPECT_EQ(r[1].AsInt64(), it->second);
  }
}

TEST(PipelineP3aTest, CompactGroupAggSharesExprStatesAndNonNullCount) {
  const Schema in_schema(
      "t", {Column("k", ValueType::kInt64).WithNotNull(true),
            Column("a", ValueType::kInt64), Column("b", ValueType::kInt64),
            Column("d1", ValueType::kDouble), Column("d2", ValueType::kDouble),
            Column("opt_x", ValueType::kInt64)});
  const Schema out_schema(
      "o",
      {Column("k", ValueType::kInt64), Column("cnt_nn", ValueType::kInt64),
       Column("cnt_star", ValueType::kInt64),
       Column("cnt_opt", ValueType::kInt64), Column("sum_i", ValueType::kInt64),
       Column("avg_i", ValueType::kDouble), Column("sum_d", ValueType::kDouble),
       Column("avg_d", ValueType::kDouble)});

  const auto int_expr = BinaryExpressionExp(
      ColumnValueExp("a"), BinaryOperation::kAdd, ColumnValueExp("b"));
  const auto dbl_expr = BinaryExpressionExp(
      ColumnValueExp("d1"), BinaryOperation::kAdd, ColumnValueExp("d2"));
  const std::vector<Expression> aggs{
      AggregateExpressionExp(AggregationType::kCount, ColumnValueExp("k")),
      AggregateExpressionExp(AggregationType::kCount, ColumnValueExp("*")),
      AggregateExpressionExp(AggregationType::kCount, ColumnValueExp("opt_x")),
      AggregateExpressionExp(AggregationType::kSum, int_expr),
      AggregateExpressionExp(AggregationType::kAvg, int_expr),
      AggregateExpressionExp(AggregationType::kSum, dbl_expr),
      AggregateExpressionExp(AggregationType::kAvg, dbl_expr),
  };

  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create("p3a_k3_share_" + RandomString()));
  const ScopeExit cleanup([&] { db->DeleteAll(); });
  auto ro = db->BeginReadOnlyContext();

  auto run_case = [&](bool force_spill) {
    OocGroupAggSink sink(in_schema,
                         std::vector<Expression>{ColumnValueExp("k")}, aggs,
                         out_schema, "K3Share");
    PipelineContext pctx(&ro, QueryMemoryGrant(), 1);
    ASSERT_EQ(sink.Init(&pctx, 1), Status::kSuccess);

    DataChunk c1(in_schema, 8);
    c1.Append(Row({Value(int64_t{1}), Value(INT64_MAX - 1), Value(int64_t{1}),
                   Value(1e16), Value(0.0), Value(int64_t{10})}));
    c1.Append(Row({Value(int64_t{1}), Value(int64_t{1}), Value(int64_t{0}),
                   Value(1.0), Value(0.0), Value()}));
    ASSERT_EQ(TestConsumeChunk(sink, &pctx, 0, c1), Status::kSuccess);
    if (force_spill) {
      ASSERT_EQ(sink.OnSpillRequested(&pctx), Status::kSuccess);
    }

    DataChunk c2(in_schema, 8);
    c2.Append(Row({Value(int64_t{1}), Value(int64_t{-1}), Value(int64_t{0}),
                   Value(-1e16), Value(0.0), Value(int64_t{20})}));
    ASSERT_EQ(TestConsumeChunk(sink, &pctx, 0, c2), Status::kSuccess);
    ASSERT_EQ(sink.Combine(&pctx), Status::kSuccess);
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<PipelineSource>, out_src,
                          sink.Finalize(&pctx));

    std::ostringstream explain;
    sink.DumpExplain(explain, 0);
    EXPECT_NE(explain.str().find("[states=4/7]"), std::string::npos)
        << explain.str();

    ASSERT_EQ(out_src->Open(&pctx), Status::kSuccess);
    DataChunk out_chunk;
    ASSIGN_OR_ASSERT_FAIL(bool, got,
                          TestNextChunk(*out_src, &pctx, &out_chunk, 16));
    ASSERT_TRUE(got);
    ASSERT_EQ(out_chunk.Size(), 1U);
    const Row r = out_chunk.RowAt(0);
    EXPECT_EQ(r[0].AsInt64(), 1);
    EXPECT_EQ(r[1].AsInt64(), 3);
    EXPECT_EQ(r[2].AsInt64(), 3);
    EXPECT_EQ(r[3].AsInt64(), 2);
    EXPECT_EQ(r[4].AsInt64(), INT64_MAX);
    EXPECT_DOUBLE_EQ(r[5].AsDouble(), static_cast<double>(INT64_MAX) / 3.0);
    EXPECT_DOUBLE_EQ(r[6].AsDouble(), 1.0);
    EXPECT_DOUBLE_EQ(r[7].AsDouble(), 1.0 / 3.0);
  };

  run_case(/*force_spill=*/false);
  run_case(/*force_spill=*/true);

  const Schema ov_out(
      "ov", {Column("k", ValueType::kInt64), Column("sum_i", ValueType::kInt64),
             Column("avg_i", ValueType::kDouble)});
  OocGroupAggSink ov_sink(
      in_schema, std::vector<Expression>{ColumnValueExp("k")},
      std::vector<Expression>{
          AggregateExpressionExp(AggregationType::kSum, int_expr),
          AggregateExpressionExp(AggregationType::kAvg, int_expr)},
      ov_out, "K3Overflow");
  PipelineContext pctx(&ro, QueryMemoryGrant(), 1);
  ASSERT_EQ(ov_sink.Init(&pctx, 1), Status::kSuccess);
  DataChunk ov_chunk(in_schema, 4);
  ov_chunk.Append(Row({Value(int64_t{1}), Value(INT64_MAX), Value(int64_t{0}),
                       Value(0.0), Value(0.0), Value(int64_t{1})}));
  ov_chunk.Append(Row({Value(int64_t{1}), Value(int64_t{5}), Value(int64_t{0}),
                       Value(0.0), Value(0.0), Value(int64_t{2})}));
  ASSERT_EQ(TestConsumeChunk(ov_sink, &pctx, 0, ov_chunk), Status::kSuccess);
  ASSERT_EQ(ov_sink.Combine(&pctx), Status::kSuccess);
  auto ov_res = ov_sink.Finalize(&pctx);
  if (ov_res.HasValue()) {
    ASSERT_EQ(ov_res.Value()->Open(&pctx), Status::kSuccess);
    DataChunk tmp;
    EXPECT_EQ(
        TestNextChunk(*ov_res.Value(), &pctx, &tmp, 16).GetStatus().GetCode(),
        StatusCode::kIsInfinity);
  } else {
    EXPECT_EQ(ov_res.GetStatus().GetCode(), StatusCode::kIsInfinity);
  }
}

TEST(PipelineP3aTest, CompactGroupAggHitMissSplitDuplicatesSpillAndErrorOrder) {
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create("p3a_l11_hitmiss_" + RandomString()));
  const ScopeExit cleanup([&] { db->DeleteAll(); });
  auto ro = db->BeginReadOnlyContext();

  const Schema in_schema(
      "t", {Column("k", ValueType::kInt64), Column("v", ValueType::kInt64)});
  const Schema out_schema(
      "g", {Column("k", ValueType::kInt64), Column("sum_v", ValueType::kInt64),
            Column("cnt", ValueType::kInt64)});
  const std::vector<Expression> aggs{
      AggregateExpressionExp(AggregationType::kSum, ColumnValueExp("v")),
      AggregateExpressionExp(AggregationType::kCount, ColumnValueExp("*")),
  };

  // 1. All-hit tile + mixed hit/miss tile with duplicate new keys and
  //    repeated physical rows in a selection vector.
  {
    std::unordered_map<int64_t, std::pair<int64_t, int64_t>> expected;
    OocGroupAggSink sink(in_schema,
                         std::vector<Expression>{ColumnValueExp("k")}, aggs,
                         out_schema, "L11DupSel");
    PipelineContext pctx(&ro, QueryMemoryGrant(), 1);
    ASSERT_SUCCESS(sink.Init(&pctx, 1));

    DataChunk seed(in_schema, 16);
    for (int64_t k = 0; k < 10; ++k) {
      seed.Append(Row({Value(k), Value(k + 1)}));
      expected[k].first += k + 1;
      expected[k].second += 1;
    }
    ASSERT_SUCCESS(TestConsumeChunk(sink, &pctx, 0, seed));

    DataChunk all_hit(in_schema, 32);
    for (int64_t i = 0; i < 20; ++i) {
      const int64_t k = i % 10;
      const int64_t v = i + 10;
      all_hit.Append(Row({Value(k), Value(v)}));
      expected[k].first += v;
      expected[k].second += 1;
    }
    ASSERT_SUCCESS(TestConsumeChunk(sink, &pctx, 0, all_hit));

    DataChunk mixed(in_schema, 16);
    mixed.Append(Row({Value(int64_t{1}), Value(int64_t{100})}));
    mixed.Append(Row({Value(int64_t{100}), Value(int64_t{5})}));
    mixed.Append(Row({Value(int64_t{2}), Value(int64_t{200})}));
    mixed.Append(Row({Value(int64_t{100}), Value(int64_t{7})}));
    mixed.Append(Row({Value(int64_t{101}), Value(int64_t{11})}));
    mixed.Append(Row({Value(int64_t{102}), Value(int64_t{13})}));
    const std::vector<uint32_t> sel{0, 1, 2, 3, 5, 5, 4, 5};
    mixed.SetSelection(sel);
    for (const uint32_t pr : sel) {
      const Row row = mixed.RowAt(pr);  // physical access via index below
      (void)row;
    }
    const std::array<std::pair<int64_t, int64_t>, 6> phys_kv{
        {{1, 100}, {100, 5}, {2, 200}, {100, 7}, {101, 11}, {102, 13}}};
    for (const uint32_t pr : sel) {
      expected[phys_kv[pr].first].first += phys_kv[pr].second;
      expected[phys_kv[pr].first].second += 1;
    }
    ASSERT_SUCCESS(TestConsumeChunk(sink, &pctx, 0, mixed));
    ASSERT_SUCCESS(sink.Combine(&pctx));
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<PipelineSource>, out_src,
                          sink.Finalize(&pctx));
    ASSERT_SUCCESS(out_src->Open(&pctx));
    DataChunk out_chunk;
    std::vector<Row> rows;
    while (true) {
      ASSIGN_OR_ASSERT_FAIL(bool, more,
                            TestNextChunk(*out_src, &pctx, &out_chunk, 64));
      if (!more) break;
      for (size_t r = 0; r < out_chunk.Size(); ++r) {
        rows.push_back(out_chunk.RowAt(r));
      }
      out_chunk.Reset();
    }

    ASSERT_EQ(rows.size(), expected.size());
    for (const Row& r : rows) {
      const auto it = expected.find(r[0].AsInt64());
      ASSERT_NE(it, expected.end());
      EXPECT_EQ(r[1].AsInt64(), it->second.first);
      EXPECT_EQ(r[2].AsInt64(), it->second.second);
    }
  }

  // 2. Mid-tile spill_prefix restarts under tight budget + grant.
  {
    OpBudgetOverrideGuard guard(8ULL << 10);
    ASSIGN_OR_ASSERT_FAIL(QueryMemoryGrant, grant,
                          QueryMemoryCoordinator::Global().AcquireGrant(
                              16ULL << 10, 16ULL << 10));
    std::unordered_map<int64_t, std::pair<int64_t, int64_t>> expected;
    std::vector<Row> rows;
    PipelineContext pctx(&ro, std::move(grant), 1);
    {
      auto sink = std::make_shared<OocGroupAggSink>(
          in_schema, std::vector<Expression>{ColumnValueExp("k")}, aggs,
          out_schema, "L11SpillRestart");
      ASSERT_SUCCESS(sink->Init(&pctx, 1));

      DataChunk tile(in_schema, 512);
      for (int64_t i = 0; i < 512; ++i) {
        const int64_t k = (i % 3 == 0) ? (i % 12) : (1000 + i);
        const int64_t v = i + 1;
        tile.Append(Row({Value(k), Value(v)}));
        expected[k].first += v;
        expected[k].second += 1;
      }
      ASSERT_SUCCESS(TestConsumeChunk(*sink, &pctx, 0, tile));
      ASSERT_SUCCESS(sink->Combine(&pctx));
      ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<PipelineSource>, out_src,
                            sink->Finalize(&pctx));
      ASSERT_SUCCESS(out_src->Open(&pctx));
      DataChunk out_chunk;
      while (true) {
        ASSIGN_OR_ASSERT_FAIL(bool, more,
                              TestNextChunk(*out_src, &pctx, &out_chunk, 64));
        if (!more) break;
        for (size_t r = 0; r < out_chunk.Size(); ++r) {
          rows.push_back(out_chunk.RowAt(r));
        }
        out_chunk.Reset();
      }
    }

    EXPECT_EQ(pctx.grant.UsedBytes(), 0U);
    ASSERT_EQ(rows.size(), expected.size());
    for (const Row& r : rows) {
      const auto it = expected.find(r[0].AsInt64());
      ASSERT_NE(it, expected.end());
      EXPECT_EQ(r[1].AsInt64(), it->second.first);
      EXPECT_EQ(r[2].AsInt64(), it->second.second);
    }
  }

  // 3. Error preservation across mixed hit/miss tile (SUM INT64 overflow).
  {
    OocGroupAggSink sink(in_schema,
                         std::vector<Expression>{ColumnValueExp("k")}, aggs,
                         out_schema, "L11ErrOrder");
    PipelineContext pctx(&ro, QueryMemoryGrant(), 1);
    ASSERT_SUCCESS(sink.Init(&pctx, 1));
    DataChunk seed(in_schema, 4);
    seed.Append(Row({Value(int64_t{1}), Value(INT64_MAX - 1)}));
    ASSERT_SUCCESS(TestConsumeChunk(sink, &pctx, 0, seed));

    DataChunk mixed_err(in_schema, 8);
    mixed_err.Append(Row({Value(int64_t{500}), Value(INT64_MAX)}));
    mixed_err.Append(Row({Value(int64_t{500}), Value(int64_t{10})}));
    mixed_err.Append(Row({Value(int64_t{1}), Value(int64_t{10})}));
    const Status st = TestConsumeChunk(sink, &pctx, 0, mixed_err);
    if (st.ok()) {
      ASSERT_SUCCESS(sink.Combine(&pctx));
      auto fin = sink.Finalize(&pctx);
      if (fin.HasValue()) {
        ASSERT_SUCCESS(fin.Value()->Open(&pctx));
        DataChunk tmp;
        EXPECT_EQ(
            TestNextChunk(*fin.Value(), &pctx, &tmp, 16).GetStatus().GetCode(),
            StatusCode::kIsInfinity);
      } else {
        EXPECT_EQ(fin.GetStatus().GetCode(), StatusCode::kIsInfinity);
      }
    } else {
      EXPECT_EQ(st.GetCode(), StatusCode::kIsInfinity);
    }
  }
}

TEST(PipelineP3aTest,
     CompactGroupAggAdaptiveHitMissBackoffAndPackedBucketEntry) {
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create("p3a_c1_adaptive_" + RandomString()));
  const ScopeExit cleanup([&] { db->DeleteAll(); });
  auto ro = db->BeginReadOnlyContext();

  const Schema in_schema(
      "t", {Column("k", ValueType::kInt64), Column("v", ValueType::kInt64)});
  const Schema out_schema(
      "g", {Column("k", ValueType::kInt64), Column("sum_v", ValueType::kInt64),
            Column("cnt", ValueType::kInt64)});
  const std::vector<Expression> aggs{
      AggregateExpressionExp(AggregationType::kSum, ColumnValueExp("v")),
      AggregateExpressionExp(AggregationType::kCount, ColumnValueExp("*")),
  };

  auto run_stream = [&](bool tight_budget, bool with_selection) {
    std::optional<OpBudgetOverrideGuard> guard;
    if (tight_budget) {
      guard.emplace(8ULL << 10);
    }
    ASSIGN_OR_ASSERT_FAIL(QueryMemoryGrant, grant,
                          QueryMemoryCoordinator::Global().AcquireGrant(
                              tight_budget ? (16ULL << 10) : (16ULL << 20),
                              tight_budget ? (16ULL << 10) : (16ULL << 20)));
    std::unordered_map<int64_t, std::pair<int64_t, int64_t>> expected;
    std::vector<Row> rows;
    PipelineContext pctx(&ro, std::move(grant), 1);
    {
      auto sink = std::make_shared<OocGroupAggSink>(
          in_schema, std::vector<Expression>{ColumnValueExp("k")}, aggs,
          out_schema, tight_budget ? "C1AdaptiveSpill" : "C1AdaptiveMem");
      ASSERT_SUCCESS(sink->Init(&pctx, 1));

      // 20 tiles: tiles 0..17 have >25% unique keys (triggers single-pass
      // backoff after tile 0 and re-samples at tile 17); tiles 18..19 repeat
      // existing keys (hits + duplicate selection entries).
      for (int64_t t = 0; t < 20; ++t) {
        const size_t n = 128;
        DataChunk chunk(in_schema, n);
        std::vector<uint32_t> sel;
        for (size_t i = 0; i < n; ++i) {
          const int64_t k = (t < 18) ? ((t * 1000) + static_cast<int64_t>(i))
                                     : static_cast<int64_t>(i % 16);
          const int64_t v = (t * 7) + static_cast<int64_t>(i) + 1;
          chunk.Append(Row({Value(k), Value(v)}));
          if (with_selection) {
            sel.push_back(static_cast<uint32_t>(i));
            if (i % 17 == 0) {
              sel.push_back(static_cast<uint32_t>(i));
            }
          } else {
            expected[k].first += v;
            expected[k].second += 1;
          }
        }
        if (with_selection) {
          chunk.SetSelection(sel);
          for (const uint32_t pr : sel) {
            const int64_t k = (t < 18) ? ((t * 1000) + static_cast<int64_t>(pr))
                                       : static_cast<int64_t>(pr % 16);
            const int64_t v = (t * 7) + static_cast<int64_t>(pr) + 1;
            expected[k].first += v;
            expected[k].second += 1;
          }
        }
        ASSERT_SUCCESS(TestConsumeChunk(*sink, &pctx, 0, chunk));
      }
      ASSERT_SUCCESS(sink->Combine(&pctx));
      ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<PipelineSource>, out_src,
                            sink->Finalize(&pctx));
      ASSERT_SUCCESS(out_src->Open(&pctx));
      DataChunk out_chunk;
      while (true) {
        ASSIGN_OR_ASSERT_FAIL(bool, more,
                              TestNextChunk(*out_src, &pctx, &out_chunk, 64));
        if (!more) break;
        for (size_t r = 0; r < out_chunk.Size(); ++r) {
          rows.push_back(out_chunk.RowAt(r));
        }
        out_chunk.Reset();
      }
    }

    EXPECT_EQ(pctx.grant.UsedBytes(), 0U);
    ASSERT_EQ(rows.size(), expected.size());
    for (const Row& r : rows) {
      const auto it = expected.find(r[0].AsInt64());
      ASSERT_NE(it, expected.end());
      EXPECT_EQ(r[1].AsInt64(), it->second.first);
      EXPECT_EQ(r[2].AsInt64(), it->second.second);
    }
  };

  run_stream(/*tight_budget=*/false, /*with_selection=*/false);
  run_stream(/*tight_budget=*/false, /*with_selection=*/true);
  run_stream(/*tight_budget=*/true, /*with_selection=*/true);
}

TEST(PipelineP3aTest, CompactGroupAggAdaptivePreAggBypassAndResample) {
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create("p3a_r12_bypass_" + RandomString()));
  const ScopeExit cleanup([&] { db->DeleteAll(); });
  auto ro = db->BeginReadOnlyContext();

  // 1. High-NDV partitioned stream enters R12 bypass (flushing existing HT
  //    partial states cleanly), then switches to repeated hot keys across
  //    periodic re-sampling interval (16 tiles) to re-enable pre-agg.
  {
    const Schema in_schema(
        "t", {Column("k", ValueType::kInt64), Column("v", ValueType::kInt64),
              Column("d", ValueType::kDouble)});
    const Schema out_schema(
        "g", {Column("k", ValueType::kInt64), Column("cnt", ValueType::kInt64),
              Column("sum_v", ValueType::kInt64),
              Column("min_d", ValueType::kDouble),
              Column("avg_d", ValueType::kDouble)});
    const std::vector<Expression> aggs{
        AggregateExpressionExp(AggregationType::kCount, ColumnValueExp("*")),
        AggregateExpressionExp(AggregationType::kSum, ColumnValueExp("v")),
        AggregateExpressionExp(AggregationType::kMin, ColumnValueExp("d")),
        AggregateExpressionExp(AggregationType::kAvg, ColumnValueExp("d")),
    };
    OpBudgetOverrideGuard guard(8ULL << 10);
    ASSIGN_OR_ASSERT_FAIL(QueryMemoryGrant, grant,
                          QueryMemoryCoordinator::Global().AcquireGrant(
                              256ULL << 10, 256ULL << 10));
    std::unordered_map<int64_t,
                       std::tuple<int64_t, int64_t, int64_t, double, double>>
        expected;
    int64_t null_cnt = 0;
    int64_t null_sum = 0;
    std::vector<Row> rows;
    PipelineContext pctx(&ro, std::move(grant), 1);
    {
      auto sink = std::make_shared<OocGroupAggSink>(
          in_schema, std::vector<Expression>{ColumnValueExp("k")}, aggs,
          out_schema, "R12BypassPhaseChange");
      ASSERT_SUCCESS(sink->Init(&pctx, 1));

      for (int64_t t = 0; t < 24; ++t) {
        const size_t n = 128;
        DataChunk chunk(in_schema, n);
        for (size_t i = 0; i < n; ++i) {
          const bool null_key = (t == 5 && i == 3) || (t == 20 && i == 7);
          const int64_t k = (t < 10) ? ((t * 1000) + static_cast<int64_t>(i))
                                     : static_cast<int64_t>(i % 4);
          const int64_t v = (t * 13) + static_cast<int64_t>(i) + 1;
          const bool null_d = (i % 19 == 0);
          const double d =
              null_d ? 0.0 : static_cast<double>((i % 11) + (t % 3));
          chunk.Append(Row({null_key ? Value() : Value(k), Value(v),
                            null_d ? Value() : Value(d)}));
          if (null_key) {
            null_cnt += 1;
            null_sum += v;
          } else {
            auto& acc = expected[k];
            std::get<0>(acc) += 1;
            std::get<1>(acc) += v;
            if (!null_d) {
              const int64_t d_cnt = std::get<2>(acc);
              std::get<3>(acc) =
                  (d_cnt == 0) ? d : std::min(std::get<3>(acc), d);
              std::get<4>(acc) += d;
              std::get<2>(acc) = d_cnt + 1;
            }
          }
        }
        ASSERT_SUCCESS(TestConsumeChunk(*sink, &pctx, 0, chunk));
      }
      ASSERT_SUCCESS(sink->Combine(&pctx));
      ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<PipelineSource>, out_src,
                            sink->Finalize(&pctx));
      ASSERT_SUCCESS(out_src->Open(&pctx));
      DataChunk out_chunk;
      while (true) {
        ASSIGN_OR_ASSERT_FAIL(bool, more,
                              TestNextChunk(*out_src, &pctx, &out_chunk, 64));
        if (!more) break;
        for (size_t r = 0; r < out_chunk.Size(); ++r) {
          rows.push_back(out_chunk.RowAt(r));
        }
        out_chunk.Reset();
      }
    }

    EXPECT_EQ(pctx.grant.UsedBytes(), 0U);
    ASSERT_EQ(rows.size(), expected.size() + 1U);
    bool seen_null = false;
    for (const Row& r : rows) {
      if (r[0].IsNull()) {
        seen_null = true;
        EXPECT_EQ(r[1].AsInt64(), null_cnt);
        EXPECT_EQ(r[2].AsInt64(), null_sum);
      } else {
        const auto it = expected.find(r[0].AsInt64());
        ASSERT_NE(it, expected.end());
        EXPECT_EQ(r[1].AsInt64(), std::get<0>(it->second));
        EXPECT_EQ(r[2].AsInt64(), std::get<1>(it->second));
        const int64_t d_cnt = std::get<2>(it->second);
        if (d_cnt == 0) {
          EXPECT_TRUE(r[3].IsNull());
          EXPECT_TRUE(r[4].IsNull());
        } else {
          EXPECT_DOUBLE_EQ(r[3].AsDouble(), std::get<3>(it->second));
          EXPECT_NEAR(r[4].AsDouble(),
                      std::get<4>(it->second) / static_cast<double>(d_cnt),
                      1e-9);
        }
      }
    }
    EXPECT_TRUE(seen_null);
  }

  // 2. VarChar (inline + arena) + DOUBLE (-0.0 / NaN) + SUM(INT64) overflow
  //    preserved across bypass flush and Finalize.
  {
    const Schema in_schema("ts", {Column("s", ValueType::kVarChar),
                                  Column("d", ValueType::kDouble),
                                  Column("v", ValueType::kInt64)});
    const Schema out_schema("gs", {Column("s", ValueType::kVarChar),
                                   Column("d", ValueType::kDouble),
                                   Column("sum_v", ValueType::kInt64),
                                   Column("max_d", ValueType::kDouble)});
    const std::vector<Expression> aggs{
        AggregateExpressionExp(AggregationType::kSum, ColumnValueExp("v")),
        AggregateExpressionExp(AggregationType::kMax, ColumnValueExp("d")),
    };
    OpBudgetOverrideGuard guard(8ULL << 10);
    ASSIGN_OR_ASSERT_FAIL(QueryMemoryGrant, grant,
                          QueryMemoryCoordinator::Global().AcquireGrant(
                              256ULL << 10, 256ULL << 10));
    std::map<std::pair<std::string, int64_t>, std::pair<int64_t, double>>
        expected;
    PipelineContext pctx(&ro, std::move(grant), 1);
    std::vector<Row> rows;
    {
      auto sink = std::make_shared<OocGroupAggSink>(
          in_schema,
          std::vector<Expression>{ColumnValueExp("s"), ColumnValueExp("d")},
          aggs, out_schema, "R12VarCharDouble");
      ASSERT_SUCCESS(sink->Init(&pctx, 1));
      for (int64_t t = 0; t < 4; ++t) {
        DataChunk chunk(in_schema, 128);
        for (int64_t i = 0; i < 128; ++i) {
          const std::string s =
              (i % 2 == 0 ? "k_" : "arena_key_") + std::to_string(t * 1000 + i);
          const double d = (i % 7 == 0)
                               ? std::numeric_limits<double>::quiet_NaN()
                               : ((i % 5 == 0) ? -0.0 : 0.0);
          const int64_t v = t * 10 + i + 1;
          chunk.Append(Row({Value(std::string(s)), Value(d), Value(v)}));
          const int64_t dkey = std::isnan(d) ? 1 : 0;
          auto& e = expected[{s, dkey}];
          e.first += v;
          e.second = d;
        }
        ASSERT_SUCCESS(TestConsumeChunk(*sink, &pctx, 0, chunk));
      }
      ASSERT_SUCCESS(sink->Combine(&pctx));
      ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<PipelineSource>, out_src,
                            sink->Finalize(&pctx));
      ASSERT_SUCCESS(out_src->Open(&pctx));
      DataChunk out_chunk;
      while (true) {
        ASSIGN_OR_ASSERT_FAIL(bool, more,
                              TestNextChunk(*out_src, &pctx, &out_chunk, 64));
        if (!more) break;
        for (size_t r = 0; r < out_chunk.Size(); ++r) {
          rows.push_back(out_chunk.RowAt(r));
        }
        out_chunk.Reset();
      }
    }
    EXPECT_EQ(pctx.grant.UsedBytes(), 0U);
    ASSERT_EQ(rows.size(), expected.size());
    for (const Row& r : rows) {
      const std::string s(r[0].AsStringView());
      const int64_t dkey = std::isnan(r[1].AsDouble()) ? 1 : 0;
      const auto it = expected.find({s, dkey});
      ASSERT_NE(it, expected.end());
      EXPECT_EQ(r[2].AsInt64(), it->second.first);
      if (dkey == 1) {
        EXPECT_TRUE(std::isnan(r[3].AsDouble()));
      } else {
        EXPECT_DOUBLE_EQ(r[3].AsDouble(), 0.0);
      }
    }
  }

  // 3. Overflow across bypass boundary still surfaces kIsInfinity.
  {
    const Schema in_schema(
        "te", {Column("k", ValueType::kInt64), Column("v", ValueType::kInt64)});
    const Schema out_schema("ge", {Column("k", ValueType::kInt64),
                                   Column("sum_v", ValueType::kInt64)});
    const std::vector<Expression> aggs{
        AggregateExpressionExp(AggregationType::kSum, ColumnValueExp("v")),
    };
    OpBudgetOverrideGuard guard(8ULL << 10);
    ASSIGN_OR_ASSERT_FAIL(QueryMemoryGrant, grant,
                          QueryMemoryCoordinator::Global().AcquireGrant(
                              256ULL << 10, 256ULL << 10));
    PipelineContext pctx(&ro, std::move(grant), 1);
    auto sink = std::make_shared<OocGroupAggSink>(
        in_schema, std::vector<Expression>{ColumnValueExp("k")}, aggs,
        out_schema, "R12Overflow");
    ASSERT_SUCCESS(sink->Init(&pctx, 1));
    DataChunk c1(in_schema, 128);
    for (int64_t i = 0; i < 128; ++i) {
      c1.Append(Row({Value(i), Value(i == 0 ? INT64_MAX : int64_t{1})}));
    }
    ASSERT_SUCCESS(TestConsumeChunk(*sink, &pctx, 0, c1));
    DataChunk c2(in_schema, 128);
    for (int64_t i = 0; i < 128; ++i) {
      c2.Append(
          Row({Value(i == 0 ? int64_t{0} : 1000 + i), Value(int64_t{10})}));
    }
    Status st = TestConsumeChunk(*sink, &pctx, 0, c2);
    if (st.ok()) {
      st = sink->Combine(&pctx);
    }
    if (st.ok()) {
      auto fin = sink->Finalize(&pctx);
      if (fin.HasValue()) {
        st = fin.Value()->Open(&pctx);
        DataChunk tmp;
        while (st.ok()) {
          auto more = TestNextChunk(*fin.Value(), &pctx, &tmp, 64);
          if (!more.HasValue()) {
            st = more.GetStatus();
            break;
          }
          if (!more.Value()) break;
          tmp.Reset();
        }
      } else {
        st = fin.GetStatus();
      }
    }
    EXPECT_EQ(st.GetCode(), StatusCode::kIsInfinity);
  }
}

TEST(PipelineP3aTest,
     CompactGroupAggR7dLimitStopUpdatesExistingAndRefusesErrors) {
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create("p3a_r7d_limit_" + RandomString()));
  const ScopeExit cleanup([&] { db->DeleteAll(); });
  auto ro = db->BeginReadOnlyContext();

  auto collect_rows = [&](OocGroupAggSink* sink, PipelineContext* pctx,
                          std::vector<Row>* out) -> Status {
    RETURN_IF_FAIL(sink->Combine(pctx));
    ASSIGN_OR_RETURN(std::shared_ptr<PipelineSource>, src,
                     sink->Finalize(pctx));
    RETURN_IF_FAIL(src->Open(pctx));
    DataChunk batch;
    while (true) {
      ASSIGN_OR_RETURN(bool, more, TestNextChunk(*src, pctx, &batch, 64));
      if (!more) break;
      for (size_t r = 0; r < batch.Size(); ++r) {
        out->push_back(batch.RowAt(r));
      }
      batch.Reset();
    }
    return Status::kSuccess;
  };

  // 1. Safe GROUP BY ... LIMIT 3 (COUNT(*)/MIN/MAX): stops admitting new keys
  //    after {0, 1, 2} while continuing to update all 3 admitted groups across
  //    chunks and selection duplicates.
  {
    const Schema in_schema(
        "t", {Column("k", ValueType::kInt64), Column("v", ValueType::kInt64)});
    const Schema out_schema(
        "g", {Column("k", ValueType::kInt64), Column("cnt", ValueType::kInt64),
              Column("min_v", ValueType::kInt64),
              Column("max_v", ValueType::kInt64)});
    const std::vector<Expression> aggs{
        AggregateExpressionExp(AggregationType::kCount, ColumnValueExp("*")),
        AggregateExpressionExp(AggregationType::kMin, ColumnValueExp("v")),
        AggregateExpressionExp(AggregationType::kMax, ColumnValueExp("v")),
    };
    OocGroupAggSink sink(in_schema,
                         std::vector<Expression>{ColumnValueExp("k")}, aggs,
                         out_schema, "R7dLimit3");
    sink.SetOutputLimit(3);
    PipelineContext pctx(&ro, QueryMemoryGrant(), 1);
    ASSERT_SUCCESS(sink.Init(&pctx, 1));

    DataChunk c1(in_schema, 16);
    for (int64_t k = 0; k < 10; ++k) {
      c1.Append(Row({Value(k), Value(100 + k)}));
    }
    ASSERT_SUCCESS(TestConsumeChunk(sink, &pctx, 0, c1));

    DataChunk c2(in_schema, 16);
    c2.Append(Row({Value(int64_t{500000}), Value(int64_t{1})}));
    c2.Append(Row({Value(int64_t{1}), Value(int64_t{5})}));
    c2.Append(Row({Value(int64_t{99}), Value(int64_t{999})}));
    c2.Append(Row({Value(int64_t{0}), Value(int64_t{250})}));
    c2.Append(Row({Value(), Value(int64_t{7})}));
    c2.Append(Row({Value(int64_t{2}), Value(int64_t{300})}));
    const std::vector<uint32_t> sel{0, 1, 1, 2, 3, 4, 5, 5};
    c2.SetSelection(sel);
    ASSERT_SUCCESS(TestConsumeChunk(sink, &pctx, 0, c2));

    std::vector<Row> rows;
    ASSERT_SUCCESS(collect_rows(&sink, &pctx, &rows));

    ASSERT_EQ(rows.size(), 3U);
    std::unordered_map<int64_t, std::tuple<int64_t, int64_t, int64_t>> got;
    for (const Row& r : rows) {
      ASSERT_FALSE(r[0].IsNull());
      got[r[0].AsInt64()] = {r[1].AsInt64(), r[2].AsInt64(), r[3].AsInt64()};
    }
    EXPECT_EQ(got[0], std::make_tuple(int64_t{2}, int64_t{100}, int64_t{250}));
    EXPECT_EQ(got[1], std::make_tuple(int64_t{3}, int64_t{5}, int64_t{101}));
    EXPECT_EQ(got[2], std::make_tuple(int64_t{3}, int64_t{102}, int64_t{300}));
  }

  // 2. LIMIT 0 with error-free aggregates emits 0 groups.
  {
    const Schema in_schema("t0", {Column("k", ValueType::kInt64)});
    const Schema out_schema("g0", {Column("k", ValueType::kInt64),
                                   Column("cnt", ValueType::kInt64)});
    OocGroupAggSink sink(in_schema,
                         std::vector<Expression>{ColumnValueExp("k")},
                         std::vector<Expression>{AggregateExpressionExp(
                             AggregationType::kCount, ColumnValueExp("*"))},
                         out_schema, "R7dLimit0");
    sink.SetOutputLimit(0);
    PipelineContext pctx(&ro, QueryMemoryGrant(), 1);
    ASSERT_SUCCESS(sink.Init(&pctx, 1));
    DataChunk chunk(in_schema, 8);
    chunk.Append(Row({Value(int64_t{1})}));
    chunk.Append(Row({Value(int64_t{2})}));
    ASSERT_SUCCESS(TestConsumeChunk(sink, &pctx, 0, chunk));

    std::vector<Row> rows;
    ASSERT_SUCCESS(collect_rows(&sink, &pctx, &rows));

    EXPECT_TRUE(rows.empty());
  }

  // 3. Refuses R7d when SUM(INT64) overflow occurs on a discarded group.
  {
    const Schema in_schema(
        "ti", {Column("k", ValueType::kInt64), Column("v", ValueType::kInt64)});
    const Schema out_schema("gi", {Column("k", ValueType::kInt64),
                                   Column("sum_v", ValueType::kInt64)});
    OocGroupAggSink sink(in_schema,
                         std::vector<Expression>{ColumnValueExp("k")},
                         std::vector<Expression>{AggregateExpressionExp(
                             AggregationType::kSum, ColumnValueExp("v"))},
                         out_schema, "R7dRefuseSumI64");
    sink.SetOutputLimit(1);
    PipelineContext pctx(&ro, QueryMemoryGrant(), 1);
    ASSERT_SUCCESS(sink.Init(&pctx, 1));
    DataChunk chunk(in_schema, 4);
    chunk.Append(Row({Value(int64_t{0}), Value(int64_t{1})}));
    chunk.Append(Row({Value(int64_t{1}), Value(INT64_MAX)}));
    chunk.Append(Row({Value(int64_t{1}), Value(int64_t{10})}));
    Status st = TestConsumeChunk(sink, &pctx, 0, chunk);
    std::vector<Row> rows;
    if (st.ok()) {
      st = collect_rows(&sink, &pctx, &rows);
    }

    EXPECT_EQ(st.GetCode(), StatusCode::kIsInfinity);
  }

  // 4. Refuses R7d when SUM(DOUBLE) overflows to Inf on a discarded group.
  {
    const Schema in_schema("td", {Column("k", ValueType::kInt64),
                                  Column("d", ValueType::kDouble)});
    const Schema out_schema("gd", {Column("k", ValueType::kInt64),
                                   Column("sum_d", ValueType::kDouble)});
    OocGroupAggSink sink(in_schema,
                         std::vector<Expression>{ColumnValueExp("k")},
                         std::vector<Expression>{AggregateExpressionExp(
                             AggregationType::kSum, ColumnValueExp("d"))},
                         out_schema, "R7dRefuseSumF64");
    sink.SetOutputLimit(1);
    PipelineContext pctx(&ro, QueryMemoryGrant(), 1);
    ASSERT_SUCCESS(sink.Init(&pctx, 1));
    DataChunk chunk(in_schema, 4);
    chunk.Append(Row({Value(int64_t{0}), Value(1.0)}));
    chunk.Append(Row({Value(int64_t{1}), Value(1e308)}));
    chunk.Append(Row({Value(int64_t{1}), Value(1e308)}));
    Status st = TestConsumeChunk(sink, &pctx, 0, chunk);
    std::vector<Row> rows;
    if (st.ok()) {
      st = collect_rows(&sink, &pctx, &rows);
    }

    EXPECT_EQ(st.GetCode(), StatusCode::kIsInfinity);
  }

  // 5. Refuses R7d when HAVING is present or when multi-worker is enabled.
  {
    const Schema in_schema("th", {Column("k", ValueType::kInt64)});
    const Schema out_schema("gh", {Column("k", ValueType::kInt64),
                                   Column("cnt", ValueType::kInt64)});
    OocGroupAggSink sink(in_schema,
                         std::vector<Expression>{ColumnValueExp("k")},
                         std::vector<Expression>{AggregateExpressionExp(
                             AggregationType::kCount, ColumnValueExp("*"))},
                         out_schema, "R7dRefuseHaving");
    sink.SetHavingPredicate(BinaryExpressionExp(
        ColumnValueExp("cnt"), BinaryOperation::kGreaterThanEquals,
        ConstantValueExp(Value(int64_t{3}))));
    sink.SetOutputLimit(2);
    PipelineContext pctx(&ro, QueryMemoryGrant(), 1);
    ASSERT_SUCCESS(sink.Init(&pctx, 1));
    DataChunk chunk(in_schema, 16);
    chunk.Append(Row({Value(int64_t{0})}));
    chunk.Append(Row({Value(int64_t{1})}));
    for (int i = 0; i < 4; ++i) {
      chunk.Append(Row({Value(int64_t{2})}));
      chunk.Append(Row({Value(int64_t{3})}));
    }
    ASSERT_SUCCESS(TestConsumeChunk(sink, &pctx, 0, chunk));

    std::vector<Row> rows;
    ASSERT_SUCCESS(collect_rows(&sink, &pctx, &rows));

    ASSERT_EQ(rows.size(), 2U);
    for (const Row& r : rows) {
      EXPECT_EQ(r[1].AsInt64(), 4);
      EXPECT_TRUE(r[0].AsInt64() == 2 || r[0].AsInt64() == 3);
    }
  }
  {
    const Schema in_schema("tm", {Column("k", ValueType::kInt64)});
    const Schema out_schema("gm", {Column("k", ValueType::kInt64),
                                   Column("cnt", ValueType::kInt64)});
    OocGroupAggSink sink(in_schema,
                         std::vector<Expression>{ColumnValueExp("k")},
                         std::vector<Expression>{AggregateExpressionExp(
                             AggregationType::kCount, ColumnValueExp("*"))},
                         out_schema, "R7dRefuseMultiWorker");
    sink.SetOutputLimit(2);
    PipelineContext pctx(&ro, QueryMemoryGrant(), 2);
    ASSERT_SUCCESS(sink.Init(&pctx, 2));
    DataChunk w0(in_schema, 8);
    w0.Append(Row({Value(int64_t{0})}));
    w0.Append(Row({Value(int64_t{1})}));
    w0.Append(Row({Value(int64_t{2})}));
    w0.Append(Row({Value(int64_t{3})}));
    DataChunk w1(in_schema, 8);
    w1.Append(Row({Value(int64_t{3})}));
    w1.Append(Row({Value(int64_t{2})}));
    w1.Append(Row({Value(int64_t{0})}));
    w1.Append(Row({Value(int64_t{1})}));
    ASSERT_SUCCESS(TestConsumeChunk(sink, &pctx, 0, w0));
    ASSERT_SUCCESS(TestConsumeChunk(sink, &pctx, 1, w1));

    std::vector<Row> rows;
    ASSERT_SUCCESS(collect_rows(&sink, &pctx, &rows));

    ASSERT_EQ(rows.size(), 2U);
    for (const Row& r : rows) {
      EXPECT_EQ(r[1].AsInt64(), 2);
    }
  }
}

TEST(PipelineP3aTest, R4bCacheHitSkipsWarmupAndRespectsSizeMaxDisable) {
  if (!StageEvalEnabled() || !JitInt64Kernels::Available()) GTEST_SKIP();
  using enum BinaryOperation;
  const std::string kDisable = std::to_string(SIZE_MAX);
  const ScopedEnvVar sync_jit("TINYLAMB_JIT_SYNC", "1");
  const Schema schema("t", {Column("x", ValueType::kInt64)});
  const auto x = ColumnValueExp("t.x");
  DataChunk input(schema, 64);
  for (int64_t i = 0; i < 5; ++i) input.Append(Row({Value(i)}));
  for (int64_t i = 0; i < 59; ++i) input.Append(Row({Value(int64_t{0})}));

  // 1. LookupSelection (FilterOp and SelectStageRows).
  {
    const auto sq = BinaryExpressionExp(x, kMultiply, x);
    const auto pred = BinaryExpressionExp(
        BinaryExpressionExp(BinaryExpressionExp(sq, kAdd, sq), kSubtract, x),
        kGreaterThan, ConstantValueExp(Value(int64_t{10})));
    LambLiteralFrame literals;
    const auto fstage = LambFilterStage::Match(pred, schema, &literals);
    ASSERT_TRUE(fstage && fstage->predicate);
    ASSERT_FALSE(JitInt64Kernels::LookupSelection(fstage->predicate->program));

    auto run_filter = [&](const char* limit) {
      ScopedEnvVar env("TINYLAMB_JIT_THRESHOLD_ROWS", limit);
      FilterOp op(pred, schema, fstage);
      PipelineContext ctx(nullptr, QueryMemoryGrant{});
      DataChunk out;
      bool exhausted = false;
      EXPECT_SUCCESS(TestProcessChunk(op, &ctx, input, &out, &exhausted));
      EXPECT_EQ(out.Size(), 2U);
      if (out.Size() == 2U) {
        EXPECT_EQ(out.RowAt(0), Row({Value(int64_t{3})}));
        EXPECT_EQ(out.RowAt(1), Row({Value(int64_t{4})}));
      }
      return ctx.lamb_select_jit_batches.load();
    };

    EXPECT_EQ(run_filter("100000"), 0U);
    EXPECT_FALSE(JitInt64Kernels::LookupSelection(fstage->predicate->program));
    EXPECT_EQ(run_filter("1"), 1U);
    EXPECT_EQ(run_filter("100000"), 1U);
    EXPECT_EQ(run_filter(kDisable.c_str()), 0U);
    {
      ScopedEnvVar no_stage("TINYLAMB_DISABLE_STAGE_JIT", "1");
      EXPECT_EQ(run_filter("100000"), 0U);
    }

    // Direct SelectStageRows with threshold == SIZE_MAX also skips lookup.
    LambProjectionStage::Bound bound{*fstage->predicate, std::move(literals),
                                     std::nullopt};
    LambSelectionKernel binding;
    PipelineContext ctx(nullptr, QueryMemoryGrant{});
    std::vector<uint32_t> rows;
    ASSIGN_OR_ASSERT_FAIL(bool, used_jit,
                          TestSelectStageRows(&ctx, input, schema, bound,
                                              binding, SIZE_MAX, rows));
    EXPECT_FALSE(used_jit);
    EXPECT_EQ(ctx.lamb_select_jit_batches.load(), 0U);
    EXPECT_EQ(rows, (std::vector<uint32_t>{3, 4}));
  }

  // 2. LookupStage(span) (fused ProjectOp::TryRunFusedStage).
  {
    const auto base =
        BinaryExpressionExp(BinaryExpressionExp(x, kMultiply, x), kSubtract, x);
    const auto pred = BinaryExpressionExp(
        BinaryExpressionExp(base, kAdd, BinaryExpressionExp(x, kAdd, x)),
        kGreaterThan, ConstantValueExp(Value(int64_t{10})));
    const auto proj_expr = BinaryExpressionExp(
        BinaryExpressionExp(base, kAdd, ConstantValueExp(Value(int64_t{7}))),
        kSubtract, ConstantValueExp(Value(int64_t{0})));
    const auto fstage = LambFilterStage::Match(pred, schema);
    const auto pitem = LambProjectionStage::Match(0, proj_expr, schema);
    ASSERT_TRUE(fstage && fstage->predicate && pitem);
    constexpr LambOrigin kOrigin{7, 3};
    auto pstage = std::make_shared<LambProjectionStage>();
    pstage->items = {*pitem};
    pstage->stage_program = pstage->BuildStageProgram(&*fstage->predicate);
    const std::vector<NamedExpression> cols{{"y", proj_expr}};

    auto run_fused = [&](const char* limit, size_t batches) {
      ScopedEnvVar env("TINYLAMB_JIT_THRESHOLD_ROWS", limit);
      FilterOp filter(pred, schema, fstage, FilterOp::Estimate{kOrigin, 5, 2});
      ProjectOp project(cols, schema, pstage);
      PipelineContext ctx(nullptr, QueryMemoryGrant{});
      for (size_t b = 0; b < batches; ++b) {
        TileArena arena(nullptr, TileArenaBilling::kExternallyAccounted);
        TileView in_tile;
        const Status in_st = TileViewFromDataChunk(input, arena, &in_tile);
        EXPECT_SUCCESS(in_st);
        if (!in_st.ok()) continue;
        TileView out_tile;
        auto ran =
            project.TryRunFusedStage(&ctx, in_tile, filter, arena, &out_tile);
        EXPECT_SUCCESS(ran.GetStatus());
        if (ran.HasValue() && ran.Value()) {
          DataChunk out;
          const Status out_st =
              MaterializeTileToDataChunk(out_tile, &out, nullptr);
          EXPECT_SUCCESS(out_st);
          if (!out_st.ok()) continue;
          EXPECT_EQ(out.Size(), 2U);
          if (out.Size() == 2U) {
            EXPECT_EQ(out.RowAt(0), Row({Value(int64_t{13})}));
            EXPECT_EQ(out.RowAt(1), Row({Value(int64_t{19})}));
          }
        }
      }
      EXPECT_EQ(filter.FusedJitBatches(), ctx.lamb_fused_jit_batches.load());
      return ctx.lamb_fused_jit_batches.load();
    };

    EXPECT_EQ(run_fused("100000", 2), 0U);
    EXPECT_EQ(run_fused("1", 1), 1U);
    EXPECT_EQ(run_fused("100000", 2), 2U);
    EXPECT_EQ(run_fused(kDisable.c_str(), 2), 0U);
    {
      ScopedEnvVar no_stage("TINYLAMB_DISABLE_STAGE_JIT", "1");
      EXPECT_EQ(run_fused("100000", 2), 0U);
    }
  }

  // 3. LookupPackedSelection (ParallelTableScanSource::ScanPredicate).
  {
    ScopedEnvVar encoding("TINYLAMB_FORCE_SCHEME", "for");
    ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                          Database::Create("r4b_packed_" + RandomString()));
    const ScopeExit cleanup([&] { db->DeleteAll(); });
    const Schema scan_schema("t", {Column("k", ValueType::kInt64)});
    {
      auto w = db->BeginContext();
      ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->CreateTable(w, scan_schema));
      for (int64_t i = 0; i < 257; ++i) {
        ASSERT_SUCCESS(tbl.Insert(w.txn_, Row({Value(i % 100)})).GetStatus());
      }
      ASSERT_SUCCESS(w.PreCommit());
    }
    {
      auto compact = db->BeginContext();
      ASSERT_SUCCESS(db->CompactTableToTlcs(compact, "t"));
      ASSERT_SUCCESS(compact.PreCommit());
    }
    auto ro = db->BeginReadOnlyContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->GetTable(ro, "t"));
    const auto k = ColumnValueExp("k");
    const auto pred = BinaryExpressionExp(
        BinaryExpressionExp(
            BinaryExpressionExp(
                BinaryExpressionExp(BinaryExpressionExp(k, kAdd, k), kMultiply,
                                    k),
                kSubtract, k),
            kAdd, ConstantValueExp(Value(int64_t{1}))),
        kGreaterThan, ConstantValueExp(Value(int64_t{50})));
    size_t expected_count = 0;
    for (int64_t i = 0; i < 257; ++i) {
      const int64_t v = i % 100;
      if (2 * v * v - v + 1 > 50) ++expected_count;
    }

    auto run_scan = [&](const char* limit) -> std::pair<uint64_t, uint64_t> {
      ScopedEnvVar env("TINYLAMB_JIT_THRESHOLD_ROWS", limit);
      std::vector<Expression> clauses{pred};
      auto compiled = relational_detail::CompileScanFilter(
          clauses, scan_schema, nullptr, /*compile_residual=*/false);
      ParallelTableScanSource scan(&tbl, scan_schema, std::nullopt);
      scan.SetRowFilter(std::move(clauses), std::move(compiled), {});
      PipelineContext ctx(&ro, QueryMemoryGrant{});
      EXPECT_SUCCESS(scan.Open(&ctx));
      size_t seen = 0;
      DataChunk batch;
      for (;;) {
        auto more = TestNextChunk(scan, &ctx, &batch, 64);
        EXPECT_SUCCESS(more.GetStatus());
        if (!more.HasValue() || !more.Value()) break;
        seen += batch.Size();
      }
      EXPECT_EQ(seen, expected_count);
      return {ctx.lamb_for_jit_batches.load(),
              ctx.lamb_select_jit_batches.load()};
    };

    const auto cold = run_scan("100000");
    EXPECT_EQ(cold.first, 0U);
    EXPECT_EQ(cold.second, 0U);
    const auto warm = run_scan("1");
    EXPECT_GT(warm.first, 0U);
    const auto hit = run_scan("100000");
    EXPECT_GT(hit.first, 0U);
    const auto disabled = run_scan(kDisable.c_str());
    EXPECT_EQ(disabled.first, 0U);
    EXPECT_EQ(disabled.second, 0U);
    {
      ScopedEnvVar no_stage("TINYLAMB_DISABLE_STAGE_JIT", "1");
      const auto stage_off = run_scan("100000");
      EXPECT_EQ(stage_off.first, 0U);
      EXPECT_EQ(stage_off.second, 0U);
    }
    ASSERT_SUCCESS(ro.Abort());
  }
}

TEST(PipelineP3aTest,
     ParallelScanDisjunctiveBranchesMatchAstOnRowAndCompacted) {
  using BO = BinaryOperation;
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create("disj_scan_" + RandomString()));
  const ScopeExit cleanup([&] { db->DeleteAll(); });
  Column ci_col("ci", ValueType::kVarChar);
  ci_col.SetCollation(2);
  const Schema schema(
      "t",
      {Column("id", ValueType::kInt64), Column("sz", ValueType::kInt64),
       Column("alt", ValueType::kInt64), Column("price", ValueType::kDouble),
       Column("brand", ValueType::kVarChar),
       Column("container", ValueType::kVarChar),
       Column("tag", ValueType::kVarChar),
       Column("always_null", ValueType::kInt64), ci_col});
  const double qnan = std::numeric_limits<double>::quiet_NaN();
  const double inf = std::numeric_limits<double>::infinity();
  std::vector<Row> rows;
  rows.reserve(300);
  {
    auto w = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->CreateTable(w, schema));
    const std::array<const char*, 4> brands = {"B1", "B2", "B3", "X0"};
    const std::array<const char*, 5> conts = {"C1", "C2", "C3", "C4", "C5"};
    for (int64_t i = 0; i < 300; ++i) {
      Value sz = (i % 19 == 0) ? Value() : Value(int64_t{i % 15});
      Value alt = (i % 23 == 0) ? Value() : Value(int64_t{(i * 3) % 15});
      Value price;
      switch (i % 11) {
        case 0:
          price = Value();
          break;
        case 1:
          price = Value(qnan);
          break;
        case 2:
          price = Value(-0.0);
          break;
        case 3:
          price = Value(0.0);
          break;
        case 4:
          price = Value(inf);
          break;
        case 5:
          price = Value(-inf);
          break;
        case 6:
          price = Value(10.0);
          break;
        case 7:
          price = Value(100.0);
          break;
        case 8:
          price = Value(150.5);
          break;
        case 9:
          price = Value(200.0);
          break;
        default:
          price = Value(50.0);
          break;
      }
      Value brand =
          (i % 17 == 0)
              ? Value()
              : Value(std::string(brands[static_cast<size_t>(i % 4)]));
      Value cont = (i % 13 == 0)
                       ? Value()
                       : Value(std::string(conts[static_cast<size_t>(i % 5)]));
      std::string tag_str = (i == 7)    ? "2026-01-01T00:00:00"
                            : (i == 12) ? " leading"
                                        : ("uniq_tag_" + std::to_string(i));
      Value ci =
          Value(std::string(i % 7 == 0 ? "ALPHA" : "beta")).WithCollation(2);
      Row r({Value(i), sz, alt, price, brand, cont, Value(std::move(tag_str)),
             Value(), ci});
      ASSERT_SUCCESS(tbl.Insert(w.txn_, r).GetStatus());
      rows.push_back(std::move(r));
    }
    ASSERT_SUCCESS(w.PreCommit());
  }

  auto cmp = [](const char* c, BO op, Value v) {
    return BinaryExpressionExp(ColumnValueExp(c), op,
                               ConstantValueExp(std::move(v)));
  };
  auto band = [](Expression a, Expression b) {
    return BinaryExpressionExp(std::move(a), BO::kAnd, std::move(b));
  };
  auto bor = [](Expression a, Expression b) {
    return BinaryExpressionExp(std::move(a), BO::kOr, std::move(b));
  };
  auto in_str = [](const char* c, std::initializer_list<const char*> vals,
                   bool with_null = false) {
    std::vector<Expression> list;
    for (const char* s : vals) {
      list.push_back(ConstantValueExp(Value(std::string(s))));
    }
    if (with_null) list.push_back(ConstantValueExp(Value()));
    return InExpressionExp(ColumnValueExp(c), std::move(list));
  };

  struct Case {
    const char* name;
    std::vector<Expression> clauses;
    bool expect_no_select_jit;
    bool with_peek_and_rf;
  };
  const std::vector<Case> cases = {
      {"dict_and_in_or",
       {cmp("sz", BO::kGreaterThanEquals, Value(int64_t{1})),
        UnaryExpressionExp(ColumnValueExp("id"), UnaryOperation::kIsNotNull),
        bor(band(band(cmp("brand", BO::kEquals, Value(std::string("B1"))),
                      in_str("container", {"C1", "C2"})),
                 cmp("sz", BO::kLessThanEquals, Value(int64_t{5}))),
            band(band(cmp("brand", BO::kEquals, Value(std::string("B2"))),
                      in_str("container", {"C3", "C4"})),
                 cmp("sz", BO::kLessThanEquals, Value(int64_t{10}))))},
       true,
       false},
      {"dict_and_in_or_with_peek_and_rf",
       {bor(band(cmp("brand", BO::kEquals, Value(std::string("B1"))),
                 in_str("container", {"C1", "C2", "C3"})),
            band(cmp("brand", BO::kEquals, Value(std::string("B2"))),
                 cmp("sz", BO::kLessThanEquals, Value(int64_t{8}))))},
       true,
       true},
      {"double_int_lit_nan_negzero",
       {bor(band(cmp("price", BO::kGreaterThanEquals, Value(int64_t{0})),
                 cmp("price", BO::kLessThanEquals, Value(int64_t{10}))),
            band(cmp("price", BO::kGreaterThanEquals, Value(int64_t{100})),
                 cmp("price", BO::kLessThan, Value(int64_t{200}))))},
       true,
       false},
      {"double_neq_nan_or_int",
       {bor(cmp("price", BO::kNotEquals, Value(int64_t{0})),
            cmp("sz", BO::kEquals, Value(int64_t{3})))},
       true,
       false},
      {"all_null_branch_col_vs_col_like_not_in_null",
       {bor(bor(cmp("always_null", BO::kEquals, Value(int64_t{1})),
                UnaryExpressionExp(ColumnValueExp("always_null"),
                                   UnaryOperation::kIsNotNull)),
            bor(band(BinaryExpressionExp(ColumnValueExp("sz"), BO::kLessThan,
                                         ColumnValueExp("alt")),
                     cmp("brand", BO::kLike, Value(std::string("B%")))),
                UnaryExpressionExp(in_str("container", {"C1"}, true),
                                   UnaryOperation::kNot)))},
       true,
       false},
      {"non_plain_string_fallback",
       {bor(cmp("tag", BO::kEquals, Value(std::string("2026-01-01T00:00:00"))),
            cmp("tag", BO::kEquals, Value(std::string(" leading"))))},
       false,
       false},
      {"collated_ci_fallback",
       {bor(cmp("ci", BO::kEquals, Value(std::string("alpha"))),
            cmp("sz", BO::kEquals, Value(int64_t{2})))},
       false,
       false},
  };

  std::vector<int64_t> rf_keys;
  for (int64_t i = 0; i < 300; i += 3) rf_keys.push_back(i);
  const auto rf = RuntimeFilterBuilder::FromKeys(rf_keys);
  ASSERT_NE(rf, nullptr);

  auto verify_all = [&](bool compacted) {
    auto ro = db->BeginReadOnlyContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->GetTable(ro, "t"));
    ScopedEnvVar jit_env("TINYLAMB_JIT_THRESHOLD_ROWS", "1");
    for (const Case& tc : cases) {
      std::vector<int64_t> expected;
      for (const Row& r : rows) {
        const int64_t id = r[0].value.int_value;
        if (tc.with_peek_and_rf && (id < 10 || id % 3 != 0)) continue;
        bool ok = true;
        for (const Expression& e : tc.clauses) {
          const auto v = e->TryEvaluate(r, schema);
          ASSERT_TRUE(v.HasValue()) << tc.name;
          if (v.Value().IsNull() || !v.Value().Truthy()) {
            ok = false;
            break;
          }
        }
        if (ok) expected.push_back(id);
      }

      auto compiled =
          relational_detail::CompileScanFilter(tc.clauses, schema, nullptr);
      auto programs = relational_detail::CompileWorkerFilter(compiled, schema);
      std::vector<IntegerPeekCompare> peeks;
      if (tc.with_peek_and_rf) {
        peeks.push_back(
            IntegerPeekCompare{0, BO::kGreaterThanEquals, int64_t{10}});
      }
      ParallelTableScanSource scan(&tbl, schema, std::nullopt,
                                   std::move(peeks));
      scan.SetRowFilter(tc.clauses, std::move(compiled), std::move(programs));
      if (tc.with_peek_and_rf) {
        ASSERT_TRUE(scan.AttachRuntimeFilter(rf, 0, ValueType::kInt64));
      }
      PipelineContext ctx(&ro, QueryMemoryGrant{});
      ASSERT_SUCCESS(scan.Open(&ctx)) << tc.name;
      std::vector<int64_t> got;
      DataChunk batch;
      for (;;) {
        auto more = TestNextChunk(scan, &ctx, &batch, 128);
        ASSERT_SUCCESS(more.GetStatus()) << tc.name;
        if (!more.Value()) break;
        for (size_t i = 0; i < batch.Size(); ++i) {
          got.push_back(batch.RowAt(i)[0].value.int_value);
        }
      }
      std::ranges::sort(got);
      EXPECT_EQ(got, expected) << tc.name << " compacted=" << compacted;
      if (compacted && tc.expect_no_select_jit) {
        EXPECT_EQ(ctx.lamb_select_jit_batches.load(), 0U) << tc.name;
      }
    }
    ASSERT_SUCCESS(ro.Abort());
  };

  verify_all(/*compacted=*/false);
  {
    auto compact = db->BeginContext();
    ASSERT_SUCCESS(db->CompactTableToTlcs(compact, "t"));
    ASSERT_SUCCESS(compact.PreCommit());
  }
  verify_all(/*compacted=*/true);
}

TEST(PipelineP3aTest,
     ParallelScanPrefiltersNonThrowingResidualWithoutMaskingErrors) {
  using BO = BinaryOperation;
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create("prefilt_scan_" + RandomString()));
  const ScopeExit cleanup([&] { db->DeleteAll(); });
  const Schema schema(
      "t", {Column("id", ValueType::kInt64), Column("a", ValueType::kInt64),
            Column("b", ValueType::kInt64), Column("s", ValueType::kVarChar)});
  {
    auto w = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->CreateTable(w, schema));
    for (int64_t i = 0; i < 64; ++i) {
      const int64_t a = (i == 10 || i == 20 || i == 30) ? 1 : 0;
      const int64_t b = (i == 1 || i == 30) ? 0 : 2;
      std::string s = (i == 10 || i == 20) ? "xAy" : "zzz";
      ASSERT_SUCCESS(tbl.Insert(w.txn_, Row({Value(i), Value(a), Value(b),
                                             Value(std::move(s))}))
                         .GetStatus());
    }
    ASSERT_SUCCESS(w.PreCommit());
  }
  {
    auto compact = db->BeginContext();
    ASSERT_SUCCESS(db->CompactTableToTlcs(compact, "t"));
    ASSERT_SUCCESS(compact.PreCommit());
  }

  auto ro = db->BeginReadOnlyContext();
  ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->GetTable(ro, "t"));
  const auto a_eq_1 = BinaryExpressionExp(ColumnValueExp("a"), BO::kEquals,
                                          ConstantValueExp(Value(int64_t{1})));
  const auto like_under =
      BinaryExpressionExp(ColumnValueExp("s"), BO::kLike,
                          ConstantValueExp(Value(std::string("x_y"))));
  const auto div_eq_5 = BinaryExpressionExp(
      BinaryExpressionExp(ConstantValueExp(Value(int64_t{10})), BO::kDivide,
                          ColumnValueExp("b")),
      BO::kEquals, ConstantValueExp(Value(int64_t{5})));

  // Non-throwing residual (unescaped '_' LIKE) with RF + uncovered base peek.
  {
    const auto rf = RuntimeFilterBuilder::FromKeys({20});
    ASSERT_NE(rf, nullptr);
    std::vector<Expression> clauses{a_eq_1, like_under};
    auto compiled =
        relational_detail::CompileScanFilter(clauses, schema, nullptr);
    ASSERT_FALSE(compiled.residual.empty());
    auto programs = relational_detail::CompileWorkerFilter(compiled, schema);
    ParallelTableScanSource scan(
        &tbl, schema, std::nullopt,
        {IntegerPeekCompare{0, BO::kGreaterThanEquals, int64_t{5}}});
    scan.SetRowFilter(std::move(clauses), std::move(compiled),
                      std::move(programs));
    ASSERT_TRUE(scan.AttachRuntimeFilter(rf, 0, ValueType::kInt64));
    PipelineContext ctx(&ro, QueryMemoryGrant{});
    ASSERT_SUCCESS(scan.Open(&ctx));
    std::vector<int64_t> got;
    DataChunk batch;
    for (;;) {
      auto more = TestNextChunk(scan, &ctx, &batch, 64);
      ASSERT_SUCCESS(more.GetStatus());
      if (!more.Value()) break;
      for (size_t i = 0; i < batch.Size(); ++i) {
        got.push_back(batch.RowAt(i)[0].value.int_value);
      }
    }
    EXPECT_EQ(got, (std::vector<int64_t>{20}));
    EXPECT_GT(rf->RejectedRows(), 0U);
  }

  // Earlier FALSE simple conjunct (a = 1) suppresses 10 / 0 on id=1, while
  // id < 25 excludes id=30 (a=1, b=0).
  {
    const auto id_lt_25 =
        BinaryExpressionExp(ColumnValueExp("id"), BO::kLessThan,
                            ConstantValueExp(Value(int64_t{25})));
    std::vector<Expression> clauses{a_eq_1, id_lt_25, div_eq_5};
    auto compiled =
        relational_detail::CompileScanFilter(clauses, schema, nullptr);
    auto programs = relational_detail::CompileWorkerFilter(compiled, schema);
    ParallelTableScanSource scan(&tbl, schema, std::nullopt);
    scan.SetRowFilter(std::move(clauses), std::move(compiled),
                      std::move(programs));
    PipelineContext ctx(&ro, QueryMemoryGrant{});
    ASSERT_SUCCESS(scan.Open(&ctx));
    std::vector<int64_t> got;
    DataChunk batch;
    for (;;) {
      auto more = TestNextChunk(scan, &ctx, &batch, 64);
      ASSERT_SUCCESS(more.GetStatus());
      if (!more.Value()) break;
      for (size_t i = 0; i < batch.Size(); ++i) {
        got.push_back(batch.RowAt(i)[0].value.int_value);
      }
    }
    EXPECT_EQ(got, (std::vector<int64_t>{10, 20}));
  }

  // Potentially-throwing residual (10 / b = 5) on id=30 (a=1, b=0) must NOT be
  // masked by a runtime filter that rejects id=30 (id=10 is in the same block
  // so block-level pruning does not drop the block).
  {
    const auto rf = RuntimeFilterBuilder::FromKeys({10});
    ASSERT_NE(rf, nullptr);
    std::vector<Expression> clauses{a_eq_1, div_eq_5};
    auto compiled =
        relational_detail::CompileScanFilter(clauses, schema, nullptr);
    auto programs = relational_detail::CompileWorkerFilter(compiled, schema);
    ParallelTableScanSource scan(&tbl, schema, std::nullopt);
    scan.SetRowFilter(std::move(clauses), std::move(compiled),
                      std::move(programs));
    ASSERT_TRUE(scan.AttachRuntimeFilter(rf, 0, ValueType::kInt64));
    PipelineContext ctx(&ro, QueryMemoryGrant{});
    ASSERT_SUCCESS(scan.Open(&ctx));
    DataChunk batch;
    Status st = Status::kSuccess;
    for (;;) {
      auto more = TestNextChunk(scan, &ctx, &batch, 64);
      if (!more.HasValue()) {
        st = more.GetStatus();
        break;
      }
      if (!more.Value()) break;
    }
    EXPECT_FALSE(st.ok());
  }
  ASSERT_SUCCESS(ro.Abort());
}

uint64_t DoubleBits(double v) noexcept { return std::bit_cast<uint64_t>(v); }

std::unique_ptr<OocGroupAggSink> MakeUngroupedDoubleSink(
    const Schema& in_schema, std::vector<Expression> aggs,
    const Schema& out_schema, bool compact_runs,
    std::vector<std::optional<size_t>> input_slots = {}) {
  auto sink = std::make_unique<OocGroupAggSink>(
      in_schema, std::vector<Expression>{}, aggs, out_schema, "K5bAgg");
  if (compact_runs) {
    auto bindings = std::make_shared<StateBindings>();
    for (size_t i = 0; i < aggs.size(); ++i) {
      const std::optional<size_t> slot =
          i < input_slots.size() ? input_slots[i] : std::optional<size_t>(0);
      bindings->Define(&aggs[i]->AsAggregateExpression(), in_schema, slot);
    }
    bindings->Seal();
    sink->BindReduction(HighRows{0},
                        HighMultiplicity{0, HighMultiplicity::Use::kRuns},
                        std::move(bindings));
  }
  return sink;
}

StatusOr<Row> FinishSingleAggRow(OocGroupAggSink* sink, PipelineContext* ctx) {
  RETURN_IF_FAIL(sink->Combine(ctx));
  ASSIGN_OR_RETURN(std::shared_ptr<PipelineSource>, source,
                   sink->Finalize(ctx));
  RETURN_IF_FAIL(source->Open(ctx));
  DataChunk out;
  ASSIGN_OR_RETURN(bool, got,
                   TestNextChunk(*source, ctx, &out, kDefaultVectorSize));
  if (!got || out.Size() != 1U) {
    return Status::kCorrupt;
  }
  return out.RowAt(0);
}

DataChunk MakeDoubleChunk(const Schema& schema,
                          std::span<const std::optional<double>> vals) {
  DataChunk chunk(schema, vals.size());
  for (const auto& v : vals) {
    chunk.Append(Row({v.has_value() ? Value(*v) : Value()}));
  }
  return chunk;
}

TEST(PipelineP3aTest, UngroupedDoubleAggK5bLengthsAndBoundariesBitExact) {
  const Schema in_schema("t", {Column("x", ValueType::kDouble)});
  const Schema out_schema("out", {Column("s", ValueType::kDouble),
                                  Column("a", ValueType::kDouble)});
  const Expression sum_e = AggregateExpressionExp(
      AggregationType::kSum, ColumnValueExp(ColumnName("t", "x")));
  const Expression avg_e = AggregateExpressionExp(
      AggregationType::kAvg, ColumnValueExp(ColumnName("t", "x")));
  const std::vector<double> boundary_pool{
      std::nextafter(std::ldexp(1.0, -30), 0.0),
      std::ldexp(1.0, -30),
      std::nextafter(std::ldexp(1.0, -30), 1.0),
      -std::nextafter(std::ldexp(1.0, -30), 0.0),
      -std::ldexp(1.0, -30),
      std::nextafter(std::ldexp(1.0, 2), 0.0),
      std::ldexp(1.0, 2),
      std::nextafter(std::ldexp(1.0, 2), 10.0),
      std::nextafter(std::ldexp(1.0, 34), 0.0),
      std::ldexp(1.0, 34),
      std::nextafter(std::ldexp(1.0, 34), 1e12),
      -std::nextafter(std::ldexp(1.0, 34), 0.0),
      -std::ldexp(1.0, 34),
      1.0e-9,
      1.7e10,
      0.1,
      -0.3,
  };

  for (const bool compact_runs : {false, true}) {
    for (const size_t len :
         {size_t{0}, size_t{1}, size_t{63}, size_t{64}, size_t{65},
          size_t{1023}, size_t{1024}, size_t{1025}, size_t{2049}}) {
      SCOPED_TRACE(::testing::Message()
                   << "compact=" << compact_runs << " len=" << len);
      std::vector<std::optional<double>> vals;
      vals.reserve(len);
      ExactF64Sum ref;
      for (size_t i = 0; i < len; ++i) {
        const double v = (i < boundary_pool.size() && len <= 65)
                             ? boundary_pool[i]
                             : boundary_pool[i % boundary_pool.size()];
        vals.push_back(v);
        ref.Add(v);
      }
      const DataChunk chunk = MakeDoubleChunk(in_schema, vals);
      PipelineContext ctx(nullptr, QueryMemoryGrant{});
      auto sink = MakeUngroupedDoubleSink(in_schema, {sum_e, avg_e}, out_schema,
                                          compact_runs, {size_t{0}, size_t{0}});
      ASSERT_SUCCESS(sink->Init(&ctx, 1));
      if (len > 0) {
        ASSERT_SUCCESS(TestConsumeChunk(*sink, &ctx, 0, chunk));
      }
      ASSIGN_OR_ASSERT_FAIL(Row, row, FinishSingleAggRow(sink.get(), &ctx));

      if (len == 0) {
        EXPECT_TRUE(row[0].IsNull());
        EXPECT_TRUE(row[1].IsNull());
      } else {
        EXPECT_EQ(DoubleBits(row[0].AsDouble()), DoubleBits(ref.Round()));
        EXPECT_EQ(DoubleBits(row[1].AsDouble()),
                  DoubleBits(ref.Round() / static_cast<double>(len)));
      }
    }
  }
}

TEST(PipelineP3aTest,
     UngroupedDoubleAggK5bSignedZerosCancellationSpecialsAndSteadyOutOfWindow) {
  const Schema in_schema("t", {Column("x", ValueType::kDouble)});
  const Schema out_schema("out", {Column("s", ValueType::kDouble),
                                  Column("a", ValueType::kDouble)});
  const Expression sum_e = AggregateExpressionExp(
      AggregationType::kSum, ColumnValueExp(ColumnName("t", "x")));
  const Expression avg_e = AggregateExpressionExp(
      AggregationType::kAvg, ColumnValueExp(ColumnName("t", "x")));
  const double dmin = std::numeric_limits<double>::denorm_min();
  const double max_sub = std::nextafter(std::ldexp(1.0, -1022), 0.0);
  const double dmax = std::numeric_limits<double>::max();
  const double inf = std::numeric_limits<double>::infinity();
  const double qnan = std::numeric_limits<double>::quiet_NaN();

  const std::vector<std::pair<std::string, std::vector<double>>> cases{
      {"all_neg_zero", {-0.0, -0.0, -0.0}},
      {"mixed_zero", {-0.0, 0.0, -0.0}},
      {"exact_cancel", {1.0, -1.0}},
      {"exact_cancel_with_neg_zero", {-0.0, 2.5, -2.5, -0.0}},
      {"subnormals", {dmin, max_sub, -dmin, -max_sub}},
      {"dmax_cancel", {dmax, 1.25, -dmax}},
      {"pos_inf", {1.0, inf, -1.0}},
      {"neg_inf", {1.0, -inf, 2.0}},
      {"inf_cancel_nan", {inf, -inf}},
      {"qnan", {1.0, qnan, 2.0}},
      {"neg_qnan", {-qnan, 0.0}},
      {"tiny_then_huge_cancel", {1.0e-20, 1.0e20, -1.0e20}},
  };

  for (const bool compact_runs : {false, true}) {
    for (const auto& [name, data] : cases) {
      SCOPED_TRACE(::testing::Message() << name << " compact=" << compact_runs);
      std::vector<std::optional<double>> vals(data.begin(), data.end());
      ExactF64Sum ref;
      for (double v : data) ref.Add(v);
      PipelineContext ctx(nullptr, QueryMemoryGrant{});
      auto sink = MakeUngroupedDoubleSink(in_schema, {sum_e, avg_e}, out_schema,
                                          compact_runs, {size_t{0}, size_t{0}});
      ASSERT_SUCCESS(sink->Init(&ctx, 1));
      ASSERT_SUCCESS(
          TestConsumeChunk(*sink, &ctx, 0, MakeDoubleChunk(in_schema, vals)));
      ASSIGN_OR_ASSERT_FAIL(Row, row, FinishSingleAggRow(sink.get(), &ctx));

      if (std::isnan(ref.Round())) {
        EXPECT_TRUE(std::isnan(row[0].AsDouble()));
        EXPECT_TRUE(std::isnan(row[1].AsDouble()));
      } else {
        EXPECT_EQ(DoubleBits(row[0].AsDouble()), DoubleBits(ref.Round()));
        EXPECT_EQ(DoubleBits(row[1].AsDouble()),
                  DoubleBits(ref.Round() / static_cast<double>(data.size())));
      }
    }

    // Finite SUM overflow returns kIsInfinity.
    {
      const std::vector<std::optional<double>> vals{dmax, dmax};
      PipelineContext ctx(nullptr, QueryMemoryGrant{});
      auto sink = MakeUngroupedDoubleSink(in_schema, {sum_e, avg_e}, out_schema,
                                          compact_runs, {size_t{0}, size_t{0}});
      ASSERT_SUCCESS(sink->Init(&ctx, 1));
      ASSERT_SUCCESS(
          TestConsumeChunk(*sink, &ctx, 0, MakeDoubleChunk(in_schema, vals)));
      const StatusOr<Row> res = FinishSingleAggRow(sink.get(), &ctx);
      ASSERT_FALSE(res.HasValue());
      EXPECT_EQ(res.GetStatus().GetCode(), StatusCode::kIsInfinity);
    }

    // Steady out-of-window 1e20 across multiple 1024-row chunks (both from
    // empty and after Wide promotion from 1.0) plus mixed single chunk > 1024.
    {
      PipelineContext ctx(nullptr, QueryMemoryGrant{});
      auto sink = MakeUngroupedDoubleSink(in_schema, {sum_e, avg_e}, out_schema,
                                          compact_runs, {size_t{0}, size_t{0}});
      ASSERT_SUCCESS(sink->Init(&ctx, 1));
      ExactF64Sum ref;
      const std::vector<std::optional<double>> huge_chunk(1024, 1.0e20);
      const DataChunk dc = MakeDoubleChunk(in_schema, huge_chunk);
      for (int c = 0; c < 4; ++c) {
        ASSERT_SUCCESS(TestConsumeChunk(*sink, &ctx, 0, dc));
        for (size_t i = 0; i < 1024; ++i) ref.Add(1.0e20);
      }
      const std::vector<std::optional<double>> tail_seed{1.0};
      ASSERT_SUCCESS(TestConsumeChunk(*sink, &ctx, 0,
                                      MakeDoubleChunk(in_schema, tail_seed)));
      ref.Add(1.0);
      const std::vector<std::optional<double>> neg_huge(1024, -1.0e20);
      const DataChunk ndc = MakeDoubleChunk(in_schema, neg_huge);
      for (int c = 0; c < 4; ++c) {
        ASSERT_SUCCESS(TestConsumeChunk(*sink, &ctx, 0, ndc));
        for (size_t i = 0; i < 1024; ++i) ref.Add(-1.0e20);
      }
      ASSIGN_OR_ASSERT_FAIL(Row, row, FinishSingleAggRow(sink.get(), &ctx));
      EXPECT_EQ(DoubleBits(row[0].AsDouble()), DoubleBits(1.0));
      EXPECT_EQ(DoubleBits(row[0].AsDouble()), DoubleBits(ref.Round()));
      EXPECT_EQ(DoubleBits(row[1].AsDouble()),
                DoubleBits(1.0 / static_cast<double>(8193)));
    }

    // Single chunk of 2500 steady 1e20 rows triggers intra-chunk w0 adaptation.
    {
      const std::vector<std::optional<double>> vals(2500, 1.0e20);
      ExactF64Sum ref;
      for (size_t i = 0; i < 2500; ++i) ref.Add(1.0e20);
      PipelineContext ctx(nullptr, QueryMemoryGrant{});
      auto sink = MakeUngroupedDoubleSink(in_schema, {sum_e, avg_e}, out_schema,
                                          compact_runs, {size_t{0}, size_t{0}});
      ASSERT_SUCCESS(sink->Init(&ctx, 1));
      ASSERT_SUCCESS(
          TestConsumeChunk(*sink, &ctx, 0, MakeDoubleChunk(in_schema, vals)));
      ASSIGN_OR_ASSERT_FAIL(Row, row, FinishSingleAggRow(sink.get(), &ctx));
      EXPECT_EQ(DoubleBits(row[0].AsDouble()), DoubleBits(ref.Round()));
    }
  }

  // Mixed aggregates in compact ng == 0 (COUNT(*), SUM(DOUBLE), SUM(INT64)).
  {
    const Schema mix_in(
        "t", {Column("x", ValueType::kDouble), Column("i", ValueType::kInt64)});
    const Schema mix_out("out", {Column("c", ValueType::kInt64),
                                 Column("sx", ValueType::kDouble),
                                 Column("si", ValueType::kInt64)});
    const Expression cnt_e =
        AggregateExpressionExp(AggregationType::kCount, ColumnValueExp("*"));
    const Expression si_e = AggregateExpressionExp(
        AggregationType::kSum, ColumnValueExp(ColumnName("t", "i")));
    DataChunk dc(mix_in, 4);
    dc.Append(Row({Value(1.5), Value(int64_t{10})}));
    dc.Append(Row({Value(), Value(int64_t{20})}));
    dc.Append(Row({Value(-0.5), Value()}));
    dc.Append(Row({Value(2.0), Value(int64_t{5})}));

    PipelineContext ctx(nullptr, QueryMemoryGrant{});
    auto sink = MakeUngroupedDoubleSink(mix_in, {cnt_e, sum_e, si_e}, mix_out,
                                        /*compact_runs=*/true,
                                        {std::nullopt, size_t{0}, size_t{1}});
    ASSERT_SUCCESS(sink->Init(&ctx, 1));
    ASSERT_SUCCESS(TestConsumeChunk(*sink, &ctx, 0, dc));
    ASSIGN_OR_ASSERT_FAIL(Row, row, FinishSingleAggRow(sink.get(), &ctx));
    EXPECT_EQ(row[0].AsInt64(), 4);
    EXPECT_EQ(DoubleBits(row[1].AsDouble()), DoubleBits(3.0));
    EXPECT_EQ(row[2].AsInt64(), 35);
  }
}

TEST(PipelineP3aTest, UngroupedDoubleAggK5bPending1023AndWideOomLeavesIntact) {
  const Schema in_schema("t", {Column("x", ValueType::kDouble)});
  const Schema out_schema("out", {Column("s", ValueType::kDouble),
                                  Column("a", ValueType::kDouble)});
  const Expression sum_e = AggregateExpressionExp(
      AggregationType::kSum, ColumnValueExp(ColumnName("t", "x")));
  const Expression avg_e = AggregateExpressionExp(
      AggregationType::kAvg, ColumnValueExp(ColumnName("t", "x")));
  const double dmin = std::numeric_limits<double>::denorm_min();
  const double max_hi = std::nextafter(std::ldexp(1.0, 34), 0.0);

  for (const bool compact_runs : {false, true}) {
    SCOPED_TRACE(::testing::Message() << "compact=" << compact_runs);

    // 1. pending_ == 1023 before a full 1024-row max-magnitude in-window tile.
    {
      std::vector<std::optional<double>> seed(1023, 1.0);
      seed.back() = dmin;
      const std::vector<std::optional<double>> pos_tile(1024, max_hi);
      const std::vector<std::optional<double>> neg_tile(1024, -max_hi);
      ExactF64Sum ref;
      for (const auto& v : seed) ref.Add(*v);
      for (size_t i = 0; i < 1024; ++i) ref.Add(max_hi);
      for (size_t i = 0; i < 1024; ++i) ref.Add(-max_hi);

      PipelineContext ctx(nullptr, QueryMemoryGrant{});
      auto sink = MakeUngroupedDoubleSink(in_schema, {sum_e, avg_e}, out_schema,
                                          compact_runs, {size_t{0}, size_t{0}});
      ASSERT_SUCCESS(sink->Init(&ctx, 1));
      ASSERT_SUCCESS(
          TestConsumeChunk(*sink, &ctx, 0, MakeDoubleChunk(in_schema, seed)));
      ASSERT_SUCCESS(TestConsumeChunk(*sink, &ctx, 0,
                                      MakeDoubleChunk(in_schema, pos_tile)));
      ASSERT_SUCCESS(TestConsumeChunk(*sink, &ctx, 0,
                                      MakeDoubleChunk(in_schema, neg_tile)));
      ASSIGN_OR_ASSERT_FAIL(Row, row, FinishSingleAggRow(sink.get(), &ctx));
      EXPECT_EQ(DoubleBits(row[0].AsDouble()), DoubleBits(ref.Round()));
      EXPECT_EQ(DoubleBits(row[1].AsDouble()),
                DoubleBits(ref.Round() / static_cast<double>(3071)));
    }

    // 2. Wide grant denial on TryAddWindow3 (in-window tile after 1023
    // denorm_min rows) and retry / non-retry state integrity.
    for (const bool retry : {false, true}) {
      SCOPED_TRACE(::testing::Message() << "retry=" << retry);
      double want_sum = 0.0;
      double want_avg = 0.0;
      {
        ExactF64Sum ref;
        for (size_t i = 0; i < 1023; ++i) ref.Add(dmin);
        ref.Add(-0.0);
        ref.Add(0.0);
        size_t expected_count = 1025;
        if (retry) {
          ref.Add(1.5);
          ref.Add(-0.25);
          expected_count += 2;
        }
        want_sum = ref.Round();
        want_avg = want_sum / static_cast<double>(expected_count);
      }

      auto& budget = ProcessMemoryBudget::Global();
      QueryMemoryCoordinator coordinator(&budget);
      ASSIGN_OR_ASSERT_FAIL(QueryMemoryGrant, grant,
                            coordinator.AcquireGrant(size_t{1} << 20));
      PipelineContext ctx(nullptr, std::move(grant));
      OocQueryScope scope(&ctx.ooc_metrics, &ctx.grant);

      auto sink = MakeUngroupedDoubleSink(in_schema, {sum_e, avg_e}, out_schema,
                                          compact_runs, {size_t{0}, size_t{0}});
      ASSERT_SUCCESS(sink->Init(&ctx, 1));
      const std::vector<std::optional<double>> seed(1023, dmin);
      ASSERT_SUCCESS(
          TestConsumeChunk(*sink, &ctx, 0, MakeDoubleChunk(in_schema, seed)));

      {
        QueryMemoryGrant::LocalBatchCache blocker(&ctx.grant, 0);
        const size_t avail = ctx.grant.GrantedBytes() - ctx.grant.UsedBytes();
        ASSERT_TRUE(blocker.Reserve(avail));
        const std::vector<std::optional<double>> tile{1.5, -0.25};
        EXPECT_EQ(
            TestConsumeChunk(*sink, &ctx, 0, MakeDoubleChunk(in_schema, tile)),
            Status::kMemoryLimitExceeded);

        // An all-zero tile skips Cover and still succeeds under exhausted
        // grant.
        const std::vector<std::optional<double>> zeros{-0.0, 0.0};
        ASSERT_SUCCESS(TestConsumeChunk(*sink, &ctx, 0,
                                        MakeDoubleChunk(in_schema, zeros)));
        blocker.ReleaseAll();
      }

      if (retry) {
        const std::vector<std::optional<double>> tile{1.5, -0.25};
        ASSERT_SUCCESS(
            TestConsumeChunk(*sink, &ctx, 0, MakeDoubleChunk(in_schema, tile)));
      }
      ASSIGN_OR_ASSERT_FAIL(Row, row, FinishSingleAggRow(sink.get(), &ctx));
      EXPECT_EQ(DoubleBits(row[0].AsDouble()), DoubleBits(want_sum));
      EXPECT_EQ(DoubleBits(row[1].AsDouble()), DoubleBits(want_avg));
      sink.reset();
      EXPECT_EQ(ctx.grant.UsedBytes(), 0U);
    }

    // 3. Mid-tile OOW TryAddBits OOM rollback: seed 1.0, feed [2.0, 1e20]
    // under exhausted grant -> must stay 1.0 (not 3.0).
    {
      auto& budget = ProcessMemoryBudget::Global();
      QueryMemoryCoordinator coordinator(&budget);
      ASSIGN_OR_ASSERT_FAIL(QueryMemoryGrant, grant,
                            coordinator.AcquireGrant(size_t{1} << 20));
      PipelineContext ctx(nullptr, std::move(grant));
      OocQueryScope scope(&ctx.ooc_metrics, &ctx.grant);

      auto sink = MakeUngroupedDoubleSink(in_schema, {sum_e, avg_e}, out_schema,
                                          compact_runs, {size_t{0}, size_t{0}});
      ASSERT_SUCCESS(sink->Init(&ctx, 1));
      const std::vector<std::optional<double>> seed{1.0};
      ASSERT_SUCCESS(
          TestConsumeChunk(*sink, &ctx, 0, MakeDoubleChunk(in_schema, seed)));

      {
        QueryMemoryGrant::LocalBatchCache blocker(&ctx.grant, 0);
        ASSERT_TRUE(
            blocker.Reserve(ctx.grant.GrantedBytes() - ctx.grant.UsedBytes()));
        const std::vector<std::optional<double>> oow_tile{2.0, 1.0e20};
        EXPECT_EQ(TestConsumeChunk(*sink, &ctx, 0,
                                   MakeDoubleChunk(in_schema, oow_tile)),
                  Status::kMemoryLimitExceeded);
        blocker.ReleaseAll();
      }

      ASSIGN_OR_ASSERT_FAIL(Row, row, FinishSingleAggRow(sink.get(), &ctx));
      EXPECT_EQ(DoubleBits(row[0].AsDouble()), DoubleBits(1.0));
      EXPECT_EQ(DoubleBits(row[1].AsDouble()), DoubleBits(1.0));
      sink.reset();
      EXPECT_EQ(ctx.grant.UsedBytes(), 0U);
    }
  }
}

TEST(PipelineP3aTest, UngroupedDoubleAggK5bNullsSelectionFilterAndWeights) {
  const Schema in_schema("t", {Column("x", ValueType::kDouble)});
  const Schema out_schema("out", {Column("s", ValueType::kDouble),
                                  Column("a", ValueType::kDouble)});
  const Expression sum_e = AggregateExpressionExp(
      AggregationType::kSum, ColumnValueExp(ColumnName("t", "x")));
  const Expression avg_e = AggregateExpressionExp(
      AggregationType::kAvg, ColumnValueExp(ColumnName("t", "x")));

  // 1. Nullable > 1024 chunk spanning full 64-row valid words, sparse words,
  // and trailing partial word, plus all-NULL chunk.
  std::vector<std::optional<double>> nullable(1300);
  ExactF64Sum null_ref;
  size_t null_valid = 0;
  for (size_t i = 0; i < nullable.size(); ++i) {
    if (i == 0 || (i >= 128 && i < 192 && i % 7 == 0) || i == 1299) {
      nullable[i] = std::nullopt;
    } else {
      const double v = (i % 2 == 0) ? (0.1 * static_cast<double>(i))
                                    : (-0.05 * static_cast<double>(i));
      nullable[i] = v;
      null_ref.Add(v);
      ++null_valid;
    }
  }
  const std::vector<std::optional<double>> all_null(64, std::nullopt);

  for (const bool compact_runs : {false, true}) {
    PipelineContext ctx(nullptr, QueryMemoryGrant{});
    auto sink = MakeUngroupedDoubleSink(in_schema, {sum_e, avg_e}, out_schema,
                                        compact_runs, {size_t{0}, size_t{0}});
    ASSERT_SUCCESS(sink->Init(&ctx, 1));
    ASSERT_SUCCESS(
        TestConsumeChunk(*sink, &ctx, 0, MakeDoubleChunk(in_schema, all_null)));
    ASSERT_SUCCESS(
        TestConsumeChunk(*sink, &ctx, 0, MakeDoubleChunk(in_schema, nullable)));
    ASSIGN_OR_ASSERT_FAIL(Row, row, FinishSingleAggRow(sink.get(), &ctx));
    EXPECT_EQ(DoubleBits(row[0].AsDouble()), DoubleBits(null_ref.Round()));
    EXPECT_EQ(DoubleBits(row[1].AsDouble()),
              DoubleBits(null_ref.Round() / static_cast<double>(null_valid)));
  }

  // 2. Selection vector (duplicates, reversed, NULL lanes, empty selection).
  DataChunk sel_chunk =
      MakeDoubleChunk(in_schema, std::array<std::optional<double>, 5>{
                                     1.0e16, std::nullopt, 0.1, -1.0e16,
                                     std::numeric_limits<double>::quiet_NaN()});
  const std::array<uint32_t, 5> sel{3, 1, 2, 0, 2};
  sel_chunk.SetSelection(sel);
  ExactF64Sum sel_ref;
  sel_ref.Add(-1.0e16);
  sel_ref.Add(0.1);
  sel_ref.Add(1.0e16);
  sel_ref.Add(0.1);
  for (const bool compact_runs : {false, true}) {
    PipelineContext ctx(nullptr, QueryMemoryGrant{});
    auto sink = MakeUngroupedDoubleSink(in_schema, {sum_e, avg_e}, out_schema,
                                        compact_runs, {size_t{0}, size_t{0}});
    ASSERT_SUCCESS(sink->Init(&ctx, 1));
    ASSERT_SUCCESS(TestConsumeChunk(*sink, &ctx, 0, sel_chunk));
    ASSIGN_OR_ASSERT_FAIL(Row, row, FinishSingleAggRow(sink.get(), &ctx));
    EXPECT_EQ(DoubleBits(row[0].AsDouble()), DoubleBits(sel_ref.Round()));
    EXPECT_EQ(DoubleBits(row[1].AsDouble()), DoubleBits(sel_ref.Round() / 4.0));
  }

  // 3. Weighted TryConsumeWeighted (weight != 1): SUM(DOUBLE) demotes cleanly;
  // AVG(DOUBLE) repeats exact additions and seamlessly transitions kKindDouble
  // -> kKindExact on a subsequent unweighted Consume.
  {
    DataChunk wc =
        MakeDoubleChunk(in_schema, std::array<std::optional<double>, 4>{
                                       1.0e16, 0.1, std::nullopt, -1.0e16});
    const std::array<uint32_t, 4> weights{3, 7, 5, 3};
    PipelineContext ctx(nullptr, QueryMemoryGrant{});
    const Schema sum_out("out", {Column("s", ValueType::kDouble)});
    auto sum_sink = MakeUngroupedDoubleSink(in_schema, {sum_e}, sum_out,
                                            /*compact_runs=*/true, {size_t{0}});
    ASSERT_SUCCESS(sum_sink->Init(&ctx, 1));
    ASSIGN_OR_ASSERT_FAIL(
        bool, sum_accepted,
        TestTryConsumeWeightedChunk(*sum_sink, &ctx, 0, wc, weights));
    EXPECT_FALSE(sum_accepted);
    for (size_t i = 0; i < 4; ++i) {
      for (uint32_t w = 0; w < weights[i]; ++w) {
        ASSERT_SUCCESS(TestConsumeChunk(
            *sum_sink, &ctx, 0,
            MakeDoubleChunk(in_schema,
                            std::array<std::optional<double>, 1>{
                                wc.ColumnAt(0).IsNull(i)
                                    ? std::nullopt
                                    : std::optional<double>(
                                          wc.ColumnAt(0).DoubleData()[i])})));
      }
    }
    ExactF64Sum wref;
    for (uint32_t w = 0; w < 3; ++w) wref.Add(1.0e16);
    for (uint32_t w = 0; w < 7; ++w) wref.Add(0.1);
    for (uint32_t w = 0; w < 3; ++w) wref.Add(-1.0e16);
    ASSIGN_OR_ASSERT_FAIL(Row, srow, FinishSingleAggRow(sum_sink.get(), &ctx));
    EXPECT_EQ(DoubleBits(srow[0].AsDouble()), DoubleBits(wref.Round()));

    const Schema avg_out("out", {Column("a", ValueType::kDouble)});
    auto avg_sink = MakeUngroupedDoubleSink(in_schema, {avg_e}, avg_out,
                                            /*compact_runs=*/true, {size_t{0}});
    ASSERT_SUCCESS(avg_sink->Init(&ctx, 1));
    ASSIGN_OR_ASSERT_FAIL(
        bool, avg_accepted,
        TestTryConsumeWeightedChunk(*avg_sink, &ctx, 0, wc, weights));
    ASSERT_TRUE(avg_accepted);
    const std::vector<std::optional<double>> extra{0.2, -0.1};
    ASSERT_SUCCESS(TestConsumeChunk(*avg_sink, &ctx, 0,
                                    MakeDoubleChunk(in_schema, extra)));
    wref.Add(0.2);
    wref.Add(-0.1);
    ASSIGN_OR_ASSERT_FAIL(Row, arow, FinishSingleAggRow(avg_sink.get(), &ctx));
    EXPECT_EQ(DoubleBits(arow[0].AsDouble()), DoubleBits(wref.Round() / 15.0));

    // Also exercise kKindDouble -> kKindExact promotion when a weighted AVG
    // stayed inline (1.5 * 2 = 3.0) before an unweighted K5b Consume.
    auto avg_lazy_sink = MakeUngroupedDoubleSink(
        in_schema, {avg_e}, avg_out, /*compact_runs=*/true, {size_t{0}});
    ASSERT_SUCCESS(avg_lazy_sink->Init(&ctx, 1));
    const DataChunk single =
        MakeDoubleChunk(in_schema, std::array<std::optional<double>, 1>{1.5});
    const std::array<uint32_t, 1> w2{2};
    ASSIGN_OR_ASSERT_FAIL(
        bool, lazy_acc,
        TestTryConsumeWeightedChunk(*avg_lazy_sink, &ctx, 0, single, w2));
    ASSERT_TRUE(lazy_acc);
    ASSERT_SUCCESS(TestConsumeChunk(
        *avg_lazy_sink, &ctx, 0,
        MakeDoubleChunk(
            in_schema, std::array<std::optional<double>, 2>{1.0e20, -1.0e20})));
    ASSIGN_OR_ASSERT_FAIL(Row, lrow,
                          FinishSingleAggRow(avg_lazy_sink.get(), &ctx));
    EXPECT_EQ(DoubleBits(lrow[0].AsDouble()), DoubleBits(3.0 / 4.0));
  }
}

TEST(PipelineP3aTest, UngroupedDoubleAggK5bParallelPermutationsBitExact) {
  const Schema in_schema("t", {Column("x", ValueType::kDouble)});
  const Schema out_schema("out", {Column("s", ValueType::kDouble),
                                  Column("a", ValueType::kDouble)});
  const Expression sum_e = AggregateExpressionExp(
      AggregationType::kSum, ColumnValueExp(ColumnName("t", "x")));
  const Expression avg_e = AggregateExpressionExp(
      AggregationType::kAvg, ColumnValueExp(ColumnName("t", "x")));

  std::vector<std::optional<double>> base;
  base.reserve(2600);
  const double dmin = std::numeric_limits<double>::denorm_min();
  const std::array<double, 10> palette{
      1.0e20, -1.0e20, std::ldexp(1.0, 34),  -std::ldexp(1.0, 34),
      0.1,    -0.3,    std::ldexp(1.0, -30), dmin,
      -0.0,   0.0};
  for (size_t i = 0; i < 2500; ++i) {
    base.push_back(palette[i % palette.size()]);
  }
  for (size_t i = 0; i < 100; ++i) {
    base.push_back(std::nullopt);
  }
  ExactF64Sum ref;
  for (const auto& v : base) {
    if (v.has_value()) ref.Add(*v);
  }
  const uint64_t want_sum = DoubleBits(ref.Round());
  const uint64_t want_avg = DoubleBits(ref.Round() / 2500.0);

  std::mt19937_64 rng(0x5eed1234ULL);
  for (int trial = 0; trial < 8; ++trial) {
    std::vector<std::optional<double>> perm = base;
    std::shuffle(perm.begin(), perm.end(), rng);
    for (const bool compact_runs : {false, true}) {
      constexpr size_t kWorkers = 4;
      std::vector<DataChunk> chunks;
      for (size_t pos = 0; pos < perm.size(); pos += 333) {
        const size_t len = std::min<size_t>(333, perm.size() - pos);
        chunks.push_back(MakeDoubleChunk(
            in_schema,
            std::span<const std::optional<double>>(perm).subspan(pos, len)));
      }
      PipelineContext ctx(nullptr, QueryMemoryGrant{}, kWorkers);
      auto sink = MakeUngroupedDoubleSink(in_schema, {sum_e, avg_e}, out_schema,
                                          compact_runs, {size_t{0}, size_t{0}});
      ASSERT_SUCCESS(sink->Init(&ctx, kWorkers));
      std::vector<Status> statuses(kWorkers, Status::kSuccess);
      ASSERT_SUCCESS(RunParallelTasks(kWorkers, [&](size_t w) {
        for (size_t ci = w; ci < chunks.size(); ci += kWorkers) {
          statuses[w] = TestConsumeChunk(*sink, &ctx, w, chunks[ci]);
          if (!statuses[w].ok()) return;
        }
      }));
      for (const Status& st : statuses) {
        ASSERT_SUCCESS(st);
      }
      ASSIGN_OR_ASSERT_FAIL(Row, row, FinishSingleAggRow(sink.get(), &ctx));
      EXPECT_EQ(DoubleBits(row[0].AsDouble()), want_sum);
      EXPECT_EQ(DoubleBits(row[1].AsDouble()), want_avg);
    }
  }
}

TEST(PipelineP3aTest, UngroupedIntAggRunsSingleGroupKernel) {
  const ScopedEnvVar eager_jit("TINYLAMB_JIT_THRESHOLD_ROWS", "1");
  const ScopedEnvVar sync_jit("TINYLAMB_JIT_SYNC", "1");
  const Schema in_schema("t", {Column("x", ValueType::kInt64)});
  const Schema out_schema(
      "out",
      {Column("cnt_star", ValueType::kInt64),
       Column("cnt_x", ValueType::kInt64), Column("sum_x", ValueType::kInt64),
       Column("min_x", ValueType::kInt64), Column("max_x", ValueType::kInt64)});
  const Expression col_x = ColumnValueExp(ColumnName("t", "x"));
  const std::vector<Expression> aggs{
      AggregateExpressionExp(AggregationType::kCount, nullptr, false),
      AggregateExpressionExp(AggregationType::kCount, col_x, false),
      AggregateExpressionExp(AggregationType::kSum, col_x, false),
      AggregateExpressionExp(AggregationType::kMin, col_x, false),
      AggregateExpressionExp(AggregationType::kMax, col_x, false)};
  auto sink = std::make_unique<OocGroupAggSink>(
      in_schema, std::vector<Expression>{}, aggs, out_schema, "L9SingleAgg");
  auto bindings = std::make_shared<StateBindings>();
  for (size_t i = 0; i < aggs.size(); ++i) {
    bindings->Define(&aggs[i]->AsAggregateExpression(), in_schema,
                     i == 0 ? std::nullopt : std::optional<size_t>(0));
  }
  bindings->Seal();
  sink->BindReduction(HighRows{0},
                      HighMultiplicity{0, HighMultiplicity::Use::kRuns},
                      std::move(bindings));

  DataChunk first(in_schema, 8);
  first.Append(Row({Value(int64_t{10})}));
  first.Append(Row({Value()}));
  first.Append(Row({Value(int64_t{-4})}));
  first.Append(Row({Value(int64_t{25})}));
  first.Append(Row({Value(int64_t{10})}));
  first.Append(Row({Value(int64_t{10})}));
  DataChunk second(in_schema, 4);
  second.Append(Row({Value(int64_t{7})}));
  second.Append(Row({Value(int64_t{99})}));
  second.Append(Row({Value()}));
  second.SetSelection(std::array<uint32_t, 3>{0, 2, 0});
  PipelineContext ctx(nullptr, QueryMemoryGrant{});

  ASSERT_SUCCESS(sink->Init(&ctx, 1));
  ASSERT_SUCCESS(TestConsumeChunk(*sink, &ctx, 0, first));
  ASSERT_SUCCESS(TestConsumeChunk(*sink, &ctx, 0, second));
  ASSIGN_OR_ASSERT_FAIL(Row, row, FinishSingleAggRow(sink.get(), &ctx));

  EXPECT_EQ(row[0].AsInt64(), 9);
  EXPECT_EQ(row[1].AsInt64(), 7);
  EXPECT_EQ(row[2].AsInt64(), 65);
  EXPECT_EQ(row[3].AsInt64(), -4);
  EXPECT_EQ(row[4].AsInt64(), 25);
  if (JitInt64Kernels::Available() &&
      !platform::EnvTruthy("TINYLAMB_DISABLE_STAGE_JIT")) {
    EXPECT_GT(ctx.lamb_agg_fused_batches.load(), 0U);
  }
}

TEST(PipelineP3aTest, ScanResidualFusesWithDownstreamProjectAndKeepsSimple) {
  if (!StageEvalEnabled()) GTEST_SKIP();
  const ScopedEnvVar parallel("TINYLAMB_DISABLE_PARALLEL_SCAN", nullptr);
  const ScopedEnvVar worker("TINYLAMB_DISABLE_WORKER_SCAN_FILTER", nullptr);
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create("scan_fuse_" + RandomString()));
  const ScopeExit cleanup([&] { db->DeleteAll(); });
  const Schema schema("t", {Column("k", ValueType::kInt64)});
  auto writer = db->BeginContext();
  ASSIGN_OR_ASSERT_FAIL(Table, table, db->CreateTable(writer, schema));
  for (const auto& value : {Value(-1), Value(0), Value(), Value(4), Value(9)}) {
    ASSERT_SUCCESS(table.Insert(writer.txn_, Row({value})).GetStatus());
  }
  ASSERT_SUCCESS(writer.PreCommit());
  auto reader = db->BeginReadOnlyContext();
  const auto stats = TableStatistics(schema).ScaleToRows(kParallelScanMinRows);
  const auto scan = std::make_shared<FullScanPlan>(table, stats);
  const Expression col_k = ColumnValueExp("k");
  const Expression residual = BinaryExpressionExp(
      FunctionCallExp("sqrt", {col_k}), BinaryOperation::kGreaterThan,
      ConstantValueExp(Value(1)));
  const std::vector<NamedExpression> outs{
      {"k1", BinaryExpressionExp(col_k, BinaryOperation::kAdd,
                                 ConstantValueExp(Value(int64_t{1})))},
      {"k2", BinaryExpressionExp(col_k, BinaryOperation::kMultiply,
                                 ConstantValueExp(Value(int64_t{2})))}};

  // Mixed simple + residual: scan retains simple predicate for pruning while
  // FilterOp + ProjectOp stay fused and k = -1 suppresses sqrt(-1).
  {
    const Expression mixed = BinaryExpressionExp(
        BinaryExpressionExp(col_k, BinaryOperation::kGreaterThanEquals,
                            ConstantValueExp(Value(int64_t{0}))),
        BinaryOperation::kAnd, residual);
    const auto plan = std::make_shared<ProjectionPlan>(
        std::make_shared<SelectionPlan>(scan, mixed, stats), outs);
    ASSIGN_OR_ASSERT_FAIL(PipelineGraph, graph,
                          PipelineLowering::Lower(plan, reader));
    ASSERT_FALSE(graph.stages.empty());
    const auto& stage = graph.stages.back();
    const auto* source =
        dynamic_cast<const ParallelTableScanSource*>(stage.source.get());
    ASSERT_NE(source, nullptr);
    EXPECT_TRUE(source->HasRowFilter());
    ASSERT_GE(stage.operators.size(), 2U);
    const auto* fop = dynamic_cast<const FilterOp*>(stage.operators[0].get());
    const auto* pop = dynamic_cast<const ProjectOp*>(stage.operators[1].get());
    ASSERT_NE(fop, nullptr);
    ASSERT_NE(pop, nullptr);
    EXPECT_TRUE(pop->CanFuseFilter(*fop));
    PipelineExecutor exec(&reader, std::move(graph));
    const auto rows = DrainExecutor(&exec);
    ASSERT_SUCCESS(exec.GetStatus());
    ASSERT_EQ(rows.size(), 2U);
    int64_t sum1 = 0;
    for (const Row& row : rows) sum1 += row[0].AsInt64();
    EXPECT_EQ(sum1, 15);
  }

  // Reversed order (residual before simple): do not extract k >= 0 past
  // sqrt(k) > 1. Under commutative WHERE AND semantics k = -1 is still
  // suppressed by k >= 0; when the trailing simple predicate allows k = -1,
  // the domain error is raised.
  {
    const Expression reversed = BinaryExpressionExp(
        residual, BinaryOperation::kAnd,
        BinaryExpressionExp(col_k, BinaryOperation::kGreaterThanEquals,
                            ConstantValueExp(Value(int64_t{0}))));
    const auto plan = std::make_shared<ProjectionPlan>(
        std::make_shared<SelectionPlan>(scan, reversed, stats), outs);
    ASSIGN_OR_ASSERT_FAIL(PipelineGraph, graph,
                          PipelineLowering::Lower(plan, reader));
    ASSERT_FALSE(graph.stages.empty());
    const auto& stage = graph.stages.back();
    const auto* source =
        dynamic_cast<const ParallelTableScanSource*>(stage.source.get());
    ASSERT_NE(source, nullptr);
    EXPECT_FALSE(source->HasRowFilter());
    ASSERT_GE(stage.operators.size(), 2U);
    const auto* fop = dynamic_cast<const FilterOp*>(stage.operators[0].get());
    const auto* pop = dynamic_cast<const ProjectOp*>(stage.operators[1].get());
    ASSERT_NE(fop, nullptr);
    ASSERT_NE(pop, nullptr);
    EXPECT_TRUE(pop->CanFuseFilter(*fop));
    PipelineExecutor exec(&reader, std::move(graph));
    const auto rows = DrainExecutor(&exec);
    ASSERT_SUCCESS(exec.GetStatus());
    ASSERT_EQ(rows.size(), 2U);
    int64_t sum1 = 0;
    for (const Row& row : rows) sum1 += row[0].AsInt64();
    EXPECT_EQ(sum1, 15);
  }
  {
    const Expression unsuppressed = BinaryExpressionExp(
        residual, BinaryOperation::kAnd,
        BinaryExpressionExp(col_k, BinaryOperation::kGreaterThan,
                            ConstantValueExp(Value(int64_t{-5}))));
    const auto plan = std::make_shared<ProjectionPlan>(
        std::make_shared<SelectionPlan>(scan, unsuppressed, stats), outs);
    ASSIGN_OR_ASSERT_FAIL(PipelineGraph, graph,
                          PipelineLowering::Lower(plan, reader));
    ASSERT_FALSE(graph.stages.empty());
    const auto& stage = graph.stages.back();
    const auto* source =
        dynamic_cast<const ParallelTableScanSource*>(stage.source.get());
    ASSERT_NE(source, nullptr);
    EXPECT_FALSE(source->HasRowFilter());
    PipelineExecutor exec(&reader, std::move(graph));
    (void)DrainExecutor(&exec);
    EXPECT_FALSE(exec.GetStatus().ok());
  }

  // Pure residual with fusible ProjectOp: skipped from scan so FilterOp +
  // ProjectOp fuse into one StageProgram.
  {
    const auto plan = std::make_shared<ProjectionPlan>(
        std::make_shared<SelectionPlan>(scan, residual, stats), outs);
    ASSIGN_OR_ASSERT_FAIL(PipelineGraph, graph,
                          PipelineLowering::Lower(plan, reader));
    ASSERT_FALSE(graph.stages.empty());
    const auto& stage = graph.stages.back();
    const auto* source =
        dynamic_cast<const ParallelTableScanSource*>(stage.source.get());
    ASSERT_NE(source, nullptr);
    EXPECT_FALSE(source->HasRowFilter());
    ASSERT_GE(stage.operators.size(), 2U);
    const auto* fop = dynamic_cast<const FilterOp*>(stage.operators[0].get());
    const auto* pop = dynamic_cast<const ProjectOp*>(stage.operators[1].get());
    ASSERT_NE(fop, nullptr);
    ASSERT_NE(pop, nullptr);
    EXPECT_TRUE(pop->CanFuseFilter(*fop));
    // Re-run without k = -1 to confirm exact outputs.
    ASSERT_SUCCESS(reader.Abort());
    auto w2 = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(
        Table, t2,
        db->CreateTable(w2, Schema("t2", {Column("k", ValueType::kInt64)})));
    for (const auto& value : {Value(0), Value(), Value(4), Value(9)}) {
      ASSERT_SUCCESS(t2.Insert(w2.txn_, Row({value})).GetStatus());
    }
    ASSERT_SUCCESS(w2.PreCommit());
    auto r2 = db->BeginReadOnlyContext();
    const auto p2 = std::make_shared<ProjectionPlan>(
        std::make_shared<SelectionPlan>(
            std::make_shared<FullScanPlan>(t2, stats), residual, stats),
        outs);
    ASSIGN_OR_ASSERT_FAIL(PipelineGraph, g2, PipelineLowering::Lower(p2, r2));
    PipelineExecutor exec(&r2, std::move(g2));
    const auto rows = DrainExecutor(&exec);
    ASSERT_SUCCESS(exec.GetStatus());
    ASSERT_EQ(rows.size(), 2U);
    int64_t sum1 = 0;
    for (const Row& row : rows) sum1 += row[0].AsInt64();
    EXPECT_EQ(sum1, 15);
    ASSERT_SUCCESS(r2.Abort());
    return;
  }
}

TEST(PipelineP3aTest, ProjectOpTryRunStageTransfersOwnedColumnsBeforeAdopt) {
  ScopedEnvVar threshold("TINYLAMB_JIT_THRESHOLD_ROWS", "1");
  const Schema schema(
      "t", {Column("a", ValueType::kInt64), Column("x", ValueType::kInt64)});
  const Expression proj_expr = BinaryExpressionExp(
      BinaryExpressionExp(ColumnValueExp("x"), BinaryOperation::kMultiply,
                          ConstantValueExp(Value(int64_t{2}))),
      BinaryOperation::kAdd, ConstantValueExp(Value(int64_t{1})));
  const Expression proj_expr2 =
      BinaryExpressionExp(ColumnValueExp("x"), BinaryOperation::kAdd,
                          ConstantValueExp(Value(int64_t{10})));
  const std::vector<NamedExpression> cols{
      {"a", ColumnValueExp("a")}, {"b", proj_expr}, {"c", proj_expr2}};
  DataChunk input(schema);
  input.Append(Row({Value(int64_t{10}), Value(int64_t{3})}));
  input.Append(Row({Value(), Value(int64_t{5})}));
  input.Append(Row({Value(int64_t{30}), Value()}));
  input.SetPositionAt(0, RowPosition(7, 1));
  input.SetPositionAt(2, RowPosition(9, 4));
  TileArena arena(nullptr, TileArenaBilling::kExternallyAccounted);
  TileView in_tile;
  ASSERT_SUCCESS(TileViewFromDataChunk(input, arena, &in_tile));
  const void* const orig_a_ptr = in_tile.Col(0).data;
  ProjectOp project(cols, schema);
  ASSIGN_OR_ASSERT_FAIL(QueryMemoryGrant, grant,
                        QueryMemoryCoordinator::Global().AcquireGrant(
                            size_t{1} << 20, size_t{1} << 20));
  PipelineContext ctx(nullptr, std::move(grant));
  TileView out;
  bool exhausted = false;
  bool passed = true;

  ASSERT_SUCCESS(static_cast<PipelineOperator&>(project).ProcessTileOwned(
      &ctx, &in_tile, arena, &out, &exhausted, &passed));

  EXPECT_FALSE(exhausted);
  EXPECT_FALSE(passed);
  ASSERT_EQ(out.Size(), 3U);
  EXPECT_EQ(out.Col(0).data, orig_a_ptr);
  EXPECT_EQ(out.RowAt(0),
            Row({Value(int64_t{10}), Value(int64_t{7}), Value(int64_t{13})}));
  EXPECT_EQ(out.RowAt(1),
            Row({Value(), Value(int64_t{11}), Value(int64_t{15})}));
  EXPECT_EQ(out.RowAt(2), Row({Value(int64_t{30}), Value(), Value()}));
  EXPECT_EQ(out.PositionAt(0), RowPosition(7, 1));
  EXPECT_EQ(out.PositionAt(2), RowPosition(9, 4));
}

TEST(PipelineP3aTest,
     CompactGroupAggInlineProbeBucketHandlesCollisionsAndNulls) {
  const Schema in_schema("t",
                         {Column(ColumnName("t", "k1"), ValueType::kInt64),
                          Column(ColumnName("t", "k2"), ValueType::kInt64),
                          Column(ColumnName("t", "v"), ValueType::kInt64)});
  const Schema out_schema(
      "out",
      {Column("k1", ValueType::kInt64), Column("k2", ValueType::kInt64),
       Column("cnt", ValueType::kInt64), Column("s", ValueType::kInt64)});
  const std::vector<Expression> groups{ColumnValueExp(ColumnName("t", "k1")),
                                       ColumnValueExp(ColumnName("t", "k2"))};
  const Expression col_v = ColumnValueExp(ColumnName("t", "v"));
  const std::vector<Expression> aggs{
      AggregateExpressionExp(AggregationType::kCount, nullptr, false),
      AggregateExpressionExp(AggregationType::kSum, col_v, false)};
  auto sink = std::make_unique<OocGroupAggSink>(in_schema, groups, aggs,
                                                out_schema, "InlineBucketAgg");
  DataChunk chunk(in_schema, 1024);
  for (int64_t i = 0; i < 200; ++i) {
    chunk.Append(Row({Value(i), Value(i % 7), Value(i + 1)}));
    chunk.Append(Row({Value(i), Value(i % 7), Value(10)}));
  }
  chunk.Append(Row({Value(), Value(int64_t{1}), Value(int64_t{5})}));
  chunk.Append(Row({Value(), Value(int64_t{1}), Value(int64_t{6})}));
  chunk.Append(Row({Value(int64_t{1}), Value(), Value(int64_t{7})}));
  chunk.Append(Row({Value(), Value(), Value(int64_t{8})}));
  chunk.Append(Row({Value(), Value(), Value(int64_t{9})}));
  PipelineContext ctx(nullptr, QueryMemoryGrant{});

  ASSERT_SUCCESS(sink->Init(&ctx, 1));
  ASSERT_SUCCESS(TestConsumeChunk(*sink, &ctx, 0, chunk));
  ASSERT_SUCCESS(sink->Combine(&ctx));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<PipelineSource>, src,
                        sink->Finalize(&ctx));
  ASSERT_SUCCESS(src->Open(&ctx));
  std::map<std::pair<std::optional<int64_t>, std::optional<int64_t>>,
           std::pair<int64_t, int64_t>>
      got;
  DataChunk out;
  while (true) {
    ASSIGN_OR_ASSERT_FAIL(bool, more, TestNextChunk(*src, &ctx, &out, 64));
    if (!more) break;
    for (size_t r = 0; r < out.Size(); ++r) {
      const Row row = out.RowAt(r);
      const std::optional<int64_t> k1 =
          row[0].IsNull() ? std::nullopt
                          : std::optional<int64_t>(row[0].AsInt64());
      const std::optional<int64_t> k2 =
          row[1].IsNull() ? std::nullopt
                          : std::optional<int64_t>(row[1].AsInt64());
      got[{k1, k2}] = {row[2].AsInt64(), row[3].AsInt64()};
    }
  }

  ASSERT_EQ(got.size(), 203U);
  for (int64_t i = 0; i < 200; ++i) {
    const auto it = got.find({i, i % 7});
    ASSERT_NE(it, got.end());
    EXPECT_EQ(it->second.first, 2);
    EXPECT_EQ(it->second.second, i + 11);
  }
  EXPECT_EQ((got[{std::nullopt, 1}]), (std::pair<int64_t, int64_t>{2, 11}));
  EXPECT_EQ((got[{1, std::nullopt}]), (std::pair<int64_t, int64_t>{1, 7}));
  EXPECT_EQ((got[{std::nullopt, std::nullopt}]),
            (std::pair<int64_t, int64_t>{2, 17}));
}

TEST(PipelineP3aTest, HashIndexUniqueKeysShortCircuitAndSpillParity) {
  using Index = PipelineJoinHashIndex;
  // 1. Direct PipelineJoinHashIndex::HasUniqueKeys() tracking.
  {
    Index int_idx;
    int_idx.Init(Index::KeyMode::kInt64, 4);
    EXPECT_TRUE(int_idx.HasUniqueKeys());
    for (int64_t k = 0; k < 32; ++k) {
      int_idx.Insert(Index::HashInt64(k), k, {}, static_cast<size_t>(k));
    }
    EXPECT_TRUE(int_idx.HasUniqueKeys());
    int_idx.Insert(Index::HashInt64(5), 5, {}, 99);
    EXPECT_FALSE(int_idx.HasUniqueKeys());

    Index byte_idx;
    byte_idx.Init(Index::KeyMode::kBytes, 4);
    byte_idx.Insert(Index::HashBytes("a"), 0, "a", 0);
    byte_idx.Insert(Index::HashBytes("b"), 0, "b", 1);
    EXPECT_TRUE(byte_idx.HasUniqueKeys());
    byte_idx.Insert(Index::HashBytes("a"), 0, "a", 2);
    EXPECT_FALSE(byte_idx.HasUniqueKeys());

    const Schema key_schema("k", {Column("key", ValueType::kInt64)});
    DataChunk uniq_chunk(key_schema);
    DataChunk dup_chunk(key_schema);
    for (int64_t k = 0; k < 2048; ++k) {
      uniq_chunk.Append(Row({Value(k)}));
      dup_chunk.Append(Row({Value(k == 1700 ? 17 : k)}));
    }
    TileArena tile_arena(nullptr, TileArenaBilling::kExternallyAccounted);
    TileView uniq_tile, dup_tile;
    ASSERT_SUCCESS(TileViewFromDataChunk(uniq_chunk, tile_arena, &uniq_tile));
    ASSERT_SUCCESS(TileViewFromDataChunk(dup_chunk, tile_arena, &dup_tile));
    for (size_t dop : {size_t{1}, size_t{3}}) {
      Index u;
      ASSERT_SUCCESS(u.BuildInt64Parallel(uniq_tile, 0, dop, nullptr));
      EXPECT_TRUE(u.HasUniqueKeys());
      Index d;
      ASSERT_SUCCESS(d.BuildInt64Parallel(dup_tile, 0, dop, nullptr));
      EXPECT_FALSE(d.HasUniqueKeys());
    }
  }

  // 2. OocHashBuildSink + OocAdaptiveHashProbeSource parity (in-mem & spill).
  const Schema schema(
      "t", {Column("k", ValueType::kInt64), Column("v", ValueType::kInt64)});
  auto make_build = [&](bool duplicate) {
    DataChunk build(schema);
    for (int64_t k = 0; k < 64; ++k) {
      build.Append(Row({Value(k), Value(k * 10)}));
    }
    if (duplicate) {
      build.Append(Row({Value(int64_t{7}), Value(int64_t{777})}));
    }
    return build;
  };
  DataChunk probe(schema);
  probe.Append(Row({Value(int64_t{7}), Value(int64_t{1})}));
  probe.Append(Row({Value(int64_t{99}), Value(int64_t{2})}));
  probe.Append(Row({Value(), Value(int64_t{3})}));
  probe.Append(Row({Value(int64_t{12}), Value(int64_t{4})}));

  auto run_join = [&](JoinKind kind, bool duplicate, bool force_spill,
                      std::vector<Row>* out_rows) -> Status {
    OocHashJoinSpec spec;
    spec.left_schema = spec.right_schema = schema;
    spec.left_cols = spec.right_cols = {0};
    spec.kind = kind;
    spec.build_left = false;
    auto join = std::make_shared<OocHashJoinContext>(std::move(spec));
    ASSIGN_OR_RETURN(
        QueryMemoryGrant, grant,
        QueryMemoryCoordinator::Global().AcquireGrant(128U << 10, 128U << 10));
    PipelineContext ctx(nullptr, std::move(grant), 1);
    OocHashBuildSink sink(join);
    RETURN_IF_FAIL(sink.Init(&ctx, 1));
    RETURN_IF_FAIL(TestConsumeChunk(sink, &ctx, 0, make_build(duplicate)));
    RETURN_IF_FAIL(sink.Combine(&ctx));
    if (force_spill) {
      RETURN_IF_FAIL(sink.OnSpillRequested(&ctx));
    }
    auto fin = sink.Finalize(&ctx);
    RETURN_IF_FAIL(fin.GetStatus());
    if (force_spill) {
      EXPECT_TRUE(join->spilled);
    } else if (!join->tuple_index_ready) {
      EXPECT_EQ(join->hash_index.HasUniqueKeys(), !duplicate);
    }
    std::vector<DataChunk> pchunks{probe};
    OocAdaptiveHashProbeSource src(
        join, MakeTestTileSource(std::move(pchunks), "Probe"), {});
    RETURN_IF_FAIL(src.Open(&ctx));
    while (true) {
      DataChunk out;
      ASSIGN_OR_RETURN(bool, more, TestNextChunk(src, &ctx, &out, 4));
      if (!more) break;
      for (size_t r = 0; r < out.Size(); ++r) out_rows->push_back(out.RowAt(r));
    }
    return Status::kSuccess;
  };

  for (bool spill : {false, true}) {
    std::vector<Row> inner_u;
    ASSERT_SUCCESS(run_join(JoinKind::kInner, false, spill, &inner_u));
    EXPECT_EQ(inner_u.size(), 2U);

    std::vector<Row> inner_d;
    ASSERT_SUCCESS(run_join(JoinKind::kInner, true, spill, &inner_d));
    EXPECT_EQ(inner_d.size(), 3U);

    std::vector<Row> left_u;
    ASSERT_SUCCESS(run_join(JoinKind::kLeftOuter, false, spill, &left_u));
    EXPECT_EQ(left_u.size(), 4U);

    std::vector<Row> left_d;
    ASSERT_SUCCESS(run_join(JoinKind::kLeftOuter, true, spill, &left_d));
    EXPECT_EQ(left_d.size(), 5U);

    std::vector<Row> single_u;
    ASSERT_SUCCESS(run_join(JoinKind::kSingle, false, spill, &single_u));
    EXPECT_EQ(single_u.size(), 4U);

    std::vector<Row> single_d;
    const Status st = run_join(JoinKind::kSingle, true, spill, &single_d);
    EXPECT_EQ(st.GetCode(), StatusCode::kInvalidArgument);
  }

  // 3. Direct hash_index probe through both TryProbeInt64Batch and
  // StepActiveProbeRow (with residual predicate) to exercise unique_keys_.
  for (bool with_residual : {false, true}) {
    for (bool duplicate : {false, true}) {
      for (JoinKind kind :
           {JoinKind::kInner, JoinKind::kLeftOuter, JoinKind::kSingle}) {
        OocHashJoinSpec spec;
        spec.left_schema = spec.right_schema = schema;
        spec.left_cols = spec.right_cols = {0};
        spec.kind = kind;
        spec.build_left = false;
        if (with_residual) {
          spec.residual_predicate = ConstantValueExp(Value(true));
        }
        auto join = std::make_shared<OocHashJoinContext>(std::move(spec));
        {
          DataChunk built = make_build(duplicate);
          TileArena arena(nullptr, TileArenaBilling::kExternallyAccounted);
          TileView tile;
          ASSERT_SUCCESS(TileViewFromDataChunk(built, arena, &tile));
          ASSIGN_OR_ASSERT_FAIL(BufferPin, pin, arena.FreezeToPin());
          if (pin) tile.AddPin(std::move(pin));
          join->build_tile = std::move(tile);
        }
        join->key_mode = Index::KeyMode::kInt64;
        join->int_key_type = ValueType::kInt64;
        join->build_total_rows = join->build_tile->Size();
        join->finalized = true;
        ASSERT_SUCCESS(join->hash_index.BuildInt64Parallel(*join->build_tile, 0,
                                                           1, nullptr));
        ASSERT_EQ(join->hash_index.HasUniqueKeys(), !duplicate);
        PipelineContext ctx(nullptr, QueryMemoryGrant(), 1);
        std::vector<DataChunk> pchunks{probe};
        OocAdaptiveHashProbeSource src(
            join, MakeTestTileSource(std::move(pchunks), "Probe"), {});
        ASSERT_SUCCESS(src.Open(&ctx));
        size_t rows = 0;
        Status st = Status::kSuccess;
        while (true) {
          DataChunk out;
          auto more = TestNextChunk(src, &ctx, &out, 4);
          if (!more.HasValue()) {
            st = more.GetStatus();
            break;
          }
          if (!more.Value()) break;
          rows += out.Size();
        }
        if (kind == JoinKind::kSingle && duplicate) {
          EXPECT_EQ(st.GetCode(), StatusCode::kInvalidArgument);
        } else {
          ASSERT_SUCCESS(st);
          const size_t expected =
              kind == JoinKind::kInner       ? (duplicate ? 3U : 2U)
              : kind == JoinKind::kLeftOuter ? (duplicate ? 5U : 4U)
                                             : 4U;
          EXPECT_EQ(rows, expected);
        }
      }
    }
  }
}

TEST(PipelineP3aTest, SharedTopKFenceScanPruningRespectsTiesAndNullOrder) {
  const std::string name = "topk_fence_" + RandomString();
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db, Database::Create(name));
  const Schema schema(
      "t", {Column("k", ValueType::kInt64), Column("tie", ValueType::kInt64)});
  {
    auto writer = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, table, db->CreateTable(writer, schema));
    for (int64_t i = 0; i < 600; ++i) {
      const Value k = (i % 41 == 0) ? Value() : Value((i / 4) * 10);
      ASSERT_SUCCESS(table.Insert(writer.txn_, Row({k, Value(i)})).GetStatus());
    }
    ASSERT_SUCCESS(writer.PreCommit());
  }
  {
    auto compact = db->BeginContext();
    ASSERT_SUCCESS(db->CompactTableToTlcs(compact, "t"));
    ASSERT_SUCCESS(compact.PreCommit());
  }
  auto reader = db->BeginReadOnlyContext();
  ASSIGN_OR_ASSERT_FAIL(Table, table, db->GetTable(reader, "t"));

  std::vector<Row> all_rows;
  auto it = table.BeginFullScan(reader.txn_);
  for (; it.IsValid(); ++it) {
    all_rows.push_back(*it);
  }
  ASSERT_SUCCESS(it.GetStatus());
  ASSERT_EQ(all_rows.size(), 600U);

  constexpr size_t kLimit = 5;
  for (const bool asc : {true, false}) {
    for (const bool nulls_first : {true, false}) {
      for (const bool with_ties : {false, true}) {
        SCOPED_TRACE(std::string("asc=") + (asc ? "1" : "0") +
                     " nf=" + (nulls_first ? "1" : "0") +
                     " ties=" + (with_ties ? "1" : "0"));
        const SortKeyOrder ord0(asc, nulls_first);
        const SortKeyOrder ord1(true, false);
        std::vector<Row> ref = all_rows;
        std::sort(ref.begin(), ref.end(), [&](const Row& a, const Row& b) {
          if (const int c = ord0.Compare(a[0], b[0]); c != 0) return c < 0;
          return ord1.Compare(a[1], b[1]) < 0;
        });
        const bool multi_key = !with_ties;
        size_t keep = std::min(kLimit, ref.size());
        if (with_ties && keep > 0) {
          while (keep < ref.size() &&
                 ord0.Compare(ref[keep][0], ref[kLimit - 1][0]) == 0) {
            ++keep;
          }
        }
        ref.resize(keep);

        std::vector<OocSortKey> fence_keys{
            {.column_index = 0, .ascending = asc, .nulls_first = nulls_first}};
        std::vector<OocSortSink::KeySpec> specs{
            {.expression = ColumnValueExp("k"),
             .ascending = asc,
             .nulls_first = nulls_first,
             .column_slot = 0}};
        if (multi_key) {
          fence_keys.push_back(
              {.column_index = 1, .ascending = true, .nulls_first = false});
          specs.push_back({.expression = ColumnValueExp("tie"),
                           .ascending = true,
                           .nulls_first = false,
                           .column_slot = 1});
        }
        fence_keys.push_back(
            {.column_index = 2, .ascending = true, .nulls_first = false});
        auto fence = std::make_shared<SharedTopKFence>(fence_keys, specs.size(),
                                                       kLimit, with_ties);

        OocSortSink sink(specs, schema, kLimit, 0,
                         with_ties ? "TopNWithTies" : "TopN", with_ties);
        sink.SetSharedTopKFence(fence);

        ParallelTableScanSource scan(&table, schema, std::nullopt, {},
                                     /*pages_per_morsel=*/1);
        scan.SetTopKFence(fence, 0, asc, nulls_first, ValueType::kInt64);

        PipelineContext ctx(&reader, QueryMemoryGrant{}, /*worker_count=*/1);
        ASSERT_SUCCESS(sink.Init(&ctx, 1));
        ASSERT_SUCCESS(scan.OpenParallel(&ctx, 1));
        DataChunk chunk;
        for (;;) {
          ASSIGN_OR_ASSERT_FAIL(
              bool, more, TestNextChunkParallel(scan, &ctx, 0, &chunk, 64));
          if (!more) break;
          ASSERT_SUCCESS(TestConsumeChunk(sink, &ctx, 0, chunk));
        }
        ASSERT_SUCCESS(sink.Combine(&ctx));
        ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<PipelineSource>, out_src,
                              sink.Finalize(&ctx));
        ASSERT_SUCCESS(out_src->Open(&ctx));
        std::vector<Row> actual;
        for (;;) {
          ASSIGN_OR_ASSERT_FAIL(bool, more,
                                TestNextChunk(*out_src, &ctx, &chunk, 64));
          if (!more) break;
          for (size_t r = 0; r < chunk.Size(); ++r) {
            actual.push_back(chunk.RowAt(r));
          }
        }
        if (with_ties) {
          auto by_full = [&](const Row& a, const Row& b) {
            if (const int c = ord0.Compare(a[0], b[0]); c != 0) return c < 0;
            return ord1.Compare(a[1], b[1]) < 0;
          };
          std::sort(actual.begin(), actual.end(), by_full);
        }
        EXPECT_EQ(actual, ref);
        EXPECT_GT(fence->Version(), 0U);
      }
    }
  }
  ASSERT_SUCCESS(reader.Abort());
}

TEST(PipelineP3aTest, DirectArrayAndBitsetJoinModesPreserveSemantics) {
  using Index = PipelineJoinHashIndex;
  const Schema schema(
      "t", {Column("k", ValueType::kInt64), Column("v", ValueType::kInt64)});
  auto make_tile = [&](const std::vector<Row>& rows) {
    DataChunk chunk(schema, rows.size());
    for (const Row& r : rows) chunk.Append(r);
    TileArena arena(nullptr, TileArenaBilling::kExternallyAccounted);
    TileView tile;
    EXPECT_SUCCESS(TileViewFromDataChunk(chunk, arena, &tile));
    auto pin = arena.FreezeToPin();
    EXPECT_SUCCESS(pin.GetStatus());
    if (pin.HasValue() && pin.Value()) tile.AddPin(std::move(pin.Value()));
    return tile;
  };
  auto run_join = [&](JoinKind kind, const std::vector<Row>& build_rows,
                      const std::vector<Row>& probe_rows,
                      Index::DirectMode expected_mode,
                      bool expect_unique = true, bool expect_has_null = false) {
    OocHashJoinSpec spec;
    spec.kind = kind;
    spec.left_schema = spec.right_schema = schema;
    spec.left_cols = spec.right_cols = {0};
    auto jc = std::make_shared<OocHashJoinContext>(std::move(spec));
    OocHashBuildSink build_sink(jc, "DirectBuild");
    PipelineContext ctx(nullptr, QueryMemoryGrant{});
    EXPECT_SUCCESS(build_sink.Init(&ctx, 1));
    DataChunk bchunk(schema, build_rows.size());
    for (const Row& r : build_rows) bchunk.Append(r);
    EXPECT_SUCCESS(TestConsumeChunk(build_sink, &ctx, 0, bchunk));
    EXPECT_TRUE(build_sink.Finalize(&ctx).HasValue());
    EXPECT_EQ(jc->hash_index.ViewDirectInt64().mode, expected_mode);
    EXPECT_EQ(jc->hash_index.HasUniqueKeys(), expect_unique);
    EXPECT_EQ(jc->build_has_null_key, expect_has_null);
    if (expected_mode != Index::DirectMode::kNone) {
      EXPECT_LT(
          jc->hash_index.AllocatedBytes(),
          Index::EstimateFixedBytes(build_rows.size(), Index::KeyMode::kInt64));
    }
    DataChunk pchunk(schema, probe_rows.size());
    for (const Row& r : probe_rows) pchunk.Append(r);
    OocAdaptiveHashProbeSource probe(jc, MakeTestTileSource({pchunk}), {},
                                     "DirectProbe");
    EXPECT_SUCCESS(probe.Open(&ctx));
    std::vector<Row> out;
    DataChunk ch;
    while (true) {
      auto more = TestNextChunk(probe, &ctx, &ch, 16);
      EXPECT_SUCCESS(more.GetStatus());
      if (!more.HasValue() || !more.Value()) break;
      for (size_t i = 0; i < ch.Size(); ++i) out.push_back(ch.RowAt(i));
    }
    return out;
  };

  std::vector<Row> uniq_build;
  std::vector<Row> dup_build;
  for (int64_t i = 0; i < 128; ++i) {
    uniq_build.push_back(Row({Value(1000 + i), Value(i)}));
    dup_build.push_back(Row({Value(i == 100 ? 1010 : 1000 + i), Value(i)}));
  }
  uniq_build.push_back(Row({Value(), Value(999)}));
  const std::vector<Row> probe_rows{
      Row({Value(int64_t{999}), Value(int64_t{1})}),
      Row({Value(int64_t{1010}), Value(int64_t{2})}),
      Row({Value(int64_t{1127}), Value(int64_t{3})}),
      Row({Value(), Value(int64_t{4})}),
  };

  const auto inner_uniq = run_join(JoinKind::kInner, uniq_build, probe_rows,
                                   Index::DirectMode::kArray, true, true);
  const auto inner_dup = run_join(JoinKind::kInner, dup_build, probe_rows,
                                  Index::DirectMode::kArray, false, false);
  const auto semi_bits = run_join(JoinKind::kSemi, uniq_build, probe_rows,
                                  Index::DirectMode::kBitset, true, true);
  const auto anti_bits = run_join(JoinKind::kAnti, uniq_build, probe_rows,
                                  Index::DirectMode::kBitset, true, true);
  const auto naa_null_build =
      run_join(JoinKind::kNullAwareAnti, uniq_build, probe_rows,
               Index::DirectMode::kBitset, true, true);
  const auto naa_no_null =
      run_join(JoinKind::kNullAwareAnti, dup_build, probe_rows,
               Index::DirectMode::kBitset, true, false);
  std::vector<Row> extreme_build;
  for (int64_t i = 0; i < 64; ++i) {
    extreme_build.push_back(Row({Value(i), Value(i)}));
  }
  extreme_build[0] =
      Row({Value(std::numeric_limits<int64_t>::min()), Value(0)});
  extreme_build[1] =
      Row({Value(std::numeric_limits<int64_t>::max()), Value(1)});
  const auto extreme_out =
      run_join(JoinKind::kInner, extreme_build,
               {Row({Value(std::numeric_limits<int64_t>::min()), Value(7)}),
                Row({Value(std::numeric_limits<int64_t>::max()), Value(8)})},
               Index::DirectMode::kNone, true, false);

  EXPECT_EQ(inner_uniq.size(), 2U);
  EXPECT_EQ(inner_dup.size(), 3U);
  EXPECT_EQ(semi_bits.size(), 2U);
  EXPECT_EQ(anti_bits.size(), 2U);
  EXPECT_EQ(naa_null_build.size(), 0U);
  EXPECT_EQ(naa_no_null.size(), 1U);
  EXPECT_EQ(naa_no_null[0][0].AsInt64(), 999);
  EXPECT_EQ(extreme_out.size(), 2U);

  TileView dup_tile = make_tile(dup_build);
  Index dup_idx;
  RuntimeFilterBuilder rf;
  size_t distinct = 0;
  bool has_null = false;
  ASSERT_SUCCESS(dup_idx.BuildInt64Parallel(dup_tile, 0, 1, &rf, nullptr, false,
                                            &has_null, &distinct));
  EXPECT_EQ(dup_idx.ViewDirectInt64().mode, Index::DirectMode::kArray);
  EXPECT_FALSE(dup_idx.HasUniqueKeys());
  EXPECT_FALSE(has_null);
  EXPECT_EQ(distinct, 127U);
  size_t e = dup_idx.Find(Index::HashInt64(1010), 1010, {});
  ASSERT_NE(e, Index::kNil);
  EXPECT_EQ(dup_idx.RowIndex(e), 100U);
  e = dup_idx.ChainNext(e);
  ASSERT_NE(e, Index::kNil);
  EXPECT_EQ(dup_idx.RowIndex(e), 10U);
  EXPECT_EQ(dup_idx.ChainNext(e), Index::kNil);
}

TEST(PipelineP3aTest, SelectStageRowsUsesTierC0AndPropagatesRowErrors) {
  const Schema schema("t", {Column("x", ValueType::kInt64)});
  const auto x = ColumnValueExp("x");
  const auto pred = BinaryExpressionExp(
      BinaryExpressionExp(ConstantValueExp(Value(int64_t{10})),
                          BinaryOperation::kDivide, x),
      BinaryOperation::kGreaterThan, ConstantValueExp(Value(int64_t{1})));
  LambLiteralFrame literals;
  const auto fstage = LambFilterStage::Match(pred, schema, &literals);
  ASSERT_TRUE(fstage && fstage->predicate);
  LambProjectionStage::Bound bound{*fstage->predicate, std::move(literals), {}};
  LambSelectionKernel binding;
  PipelineContext ctx(nullptr, QueryMemoryGrant{});

  DataChunk ok_chunk(schema, 5);
  ok_chunk.Append(Row({Value(int64_t{2})}));
  ok_chunk.Append(Row({Value(int64_t{10})}));
  ok_chunk.Append(Row({Value()}));
  ok_chunk.Append(Row({Value(int64_t{5})}));
  ok_chunk.Append(Row({Value(int64_t{1})}));
  DataChunk err_chunk(schema, 2);
  err_chunk.Append(Row({Value(int64_t{2})}));
  err_chunk.Append(Row({Value(int64_t{0})}));
  std::vector<uint32_t> rows;

  ASSIGN_OR_ASSERT_FAIL(bool, used_jit,
                        TestSelectStageRows(&ctx, ok_chunk, schema, bound,
                                            binding, SIZE_MAX, rows));
  const std::vector<uint32_t> ok_rows = rows;
  const auto err = TestSelectStageRows(&ctx, err_chunk, schema, bound, binding,
                                       SIZE_MAX, rows);

  EXPECT_FALSE(used_jit);
  EXPECT_EQ(ok_rows, (std::vector<uint32_t>{0, 3, 4}));
  EXPECT_TRUE(rows.empty());
  EXPECT_FALSE(err.HasValue());
  EXPECT_NE(err.GetStatus().GetCode(), StatusCode::kSuccess);
}

TEST(PipelineP3aTest, F1CompiledHtProbeMatchesNaiveUniqueAndChainJoins) {
  const Schema sc(
      "t", {Column("k", ValueType::kInt64), Column("v", ValueType::kInt64)});
  const bool llvm = JitInt64Kernels::Available();
  if (llvm) {
    using K = JitHtProbeStage::Kernel;
    for (const K k : {K::kFlatHeads, K::kFlatPairs, K::kFlatFirstHit,
                      K::kStarStepFlat16, K::kInsertBuildFlat16}) {
      (void)JitHtProbeStage::Acquire(k);
    }
    DrainBackgroundTasksForTest();
    ASSERT_TRUE(JitHtProbeStage::Lookup(K::kFlatHeads).has_value());
    ASSERT_TRUE(JitHtProbeStage::Lookup(K::kFlatPairs).has_value());
    ASSERT_TRUE(JitHtProbeStage::Lookup(K::kFlatFirstHit).has_value());
    ASSERT_TRUE(JitHtProbeStage::Lookup(K::kStarStepFlat16).has_value());
  }
  // Sparse keys (span > kMaxDirectArraySpan) keep the FlatAoS16 path.
  auto key_of = [](int64_t i) { return i * (int64_t{1} << 31) - 12345; };
  auto run = [&](bool dup_build, size_t max_rows) {
    std::vector<Row> build_rows;
    for (int64_t i = 0; i < 3000; ++i) {
      build_rows.push_back(Row({Value(key_of(i)), Value(i)}));
      if (dup_build && i % 3 == 0) {
        build_rows.push_back(Row({Value(key_of(i)), Value(i + 100000)}));
      }
    }
    std::vector<Row> probe_rows;
    for (int64_t i = 0; i < 7000; ++i) {
      const int64_t k = (i % 5 == 4) ? key_of(i) + 1 : key_of((i * 7) % 4500);
      probe_rows.push_back(Row({Value(k), Value(i)}));
    }
    std::multiset<std::pair<int64_t, int64_t>> want;
    std::map<int64_t, std::vector<int64_t>> by_key;
    for (const Row& b : build_rows)
      by_key[b[0].AsInt64()].push_back(b[1].AsInt64());
    for (const Row& p : probe_rows) {
      const auto it = by_key.find(p[0].AsInt64());
      if (it == by_key.end()) continue;
      for (const int64_t bv : it->second) want.insert({p[1].AsInt64(), bv});
    }

    OocHashJoinSpec spec;
    spec.kind = JoinKind::kInner;
    spec.left_schema = spec.right_schema = sc;
    spec.left_cols = spec.right_cols = {0};
    auto jc = std::make_shared<OocHashJoinContext>(std::move(spec));
    auto grant_or =
        QueryMemoryCoordinator::Global().AcquireGrant(8U << 20, 8U << 20);
    EXPECT_SUCCESS(grant_or.GetStatus());
    PipelineContext ctx(nullptr, std::move(grant_or.Value()), 1);
    OocHashBuildSink sink(jc, "F1Build");
    EXPECT_SUCCESS(sink.Init(&ctx, 1));
    DataChunk bc(sc, build_rows.size());
    for (const Row& r : build_rows) bc.Append(r);
    EXPECT_SUCCESS(TestConsumeChunk(sink, &ctx, 0, bc));
    EXPECT_SUCCESS(sink.Combine(&ctx));
    EXPECT_SUCCESS(sink.Finalize(&ctx).GetStatus());
    EXPECT_EQ(jc->hash_index.ViewDirectInt64().mode,
              PipelineJoinHashIndex::DirectMode::kNone);
    EXPECT_EQ(jc->HasUniqueBuildKeys(), !dup_build);

    DataChunk pc(sc, probe_rows.size());
    for (const Row& r : probe_rows) pc.Append(r);
    OocAdaptiveHashProbeSource probe(jc, MakeTestTileSource({pc}), {},
                                     "F1Probe");
    EXPECT_SUCCESS(probe.Open(&ctx));
    TileArena wire = MakePipelineWireArena();
    std::multiset<std::pair<int64_t, int64_t>> got;
    for (;;) {
      wire.Reset();
      TileView tile;
      auto more = probe.NextTile(&ctx, wire, &tile, max_rows);
      EXPECT_SUCCESS(more.GetStatus());
      if (!more.HasValue() || !more.Value()) break;
      DataChunk dc;
      EXPECT_SUCCESS(MaterializeTileToDataChunk(tile, &dc));
      for (size_t r = 0; r < dc.Size(); ++r) {
        const Row row = dc.RowAt(r);
        EXPECT_EQ(row[0].AsInt64(), row[2].AsInt64());
        got.insert({row[1].AsInt64(), row[3].AsInt64()});
      }
    }
    EXPECT_EQ(got, want) << "dup=" << dup_build << " max_rows=" << max_rows;
    EXPECT_EQ(jc->probe_stats.ht_probe_llvm_rows > 0, llvm)
        << "dup=" << dup_build;
  };
  for (const bool dup : {false, true}) {
    for (const size_t max_rows : {size_t{7}, size_t{1024}}) run(dup, max_rows);
  }
}

TEST(PipelineP3aTest, F1F2L15DirectArrayBitsetSingletonAndSwiss16Joins) {
  const Schema sc(
      "t", {Column("k", ValueType::kInt64), Column("v", ValueType::kInt64)});
  const bool llvm = JitInt64Kernels::Available();
  if (llvm) {
    using K = JitHtProbeStage::Kernel;
    for (const K k :
         {K::kDirectFirstHit, K::kBitset, K::kSingleton, K::kSwiss16,
          K::kStarStepDirect, K::kStarStepBitset, K::kStarStepSingleton}) {
      (void)JitHtProbeStage::Acquire(k);
    }
    DrainBackgroundTasksForTest();
    ASSERT_TRUE(JitHtProbeStage::Lookup(K::kDirectFirstHit).has_value());
    ASSERT_TRUE(JitHtProbeStage::Lookup(K::kBitset).has_value());
    ASSERT_TRUE(JitHtProbeStage::Lookup(K::kSingleton).has_value());
    ASSERT_TRUE(JitHtProbeStage::Lookup(K::kSwiss16).has_value());
  }
  auto run_join = [&](JoinKind kind, const std::vector<Row>& build_rows,
                      const std::vector<Row>& probe_rows, size_t max_rows,
                      PipelineJoinHashIndex::DirectMode* out_direct,
                      bool* out_swiss, size_t* out_llvm_rows) {
    OocHashJoinSpec spec;
    spec.kind = kind;
    spec.left_schema = spec.right_schema = sc;
    spec.left_cols = spec.right_cols = {0};
    auto jc = std::make_shared<OocHashJoinContext>(std::move(spec));
    auto grant_or =
        QueryMemoryCoordinator::Global().AcquireGrant(16U << 20, 16U << 20);
    EXPECT_SUCCESS(grant_or.GetStatus());
    PipelineContext ctx(nullptr, std::move(grant_or.Value()), 2);
    OocHashBuildSink sink(jc, "HtLayoutsBuild");
    EXPECT_SUCCESS(sink.Init(&ctx, 1));
    DataChunk bc(sc, build_rows.size());
    for (const Row& r : build_rows) bc.Append(r);
    EXPECT_SUCCESS(TestConsumeChunk(sink, &ctx, 0, bc));
    EXPECT_SUCCESS(sink.Combine(&ctx));
    EXPECT_SUCCESS(sink.Finalize(&ctx).GetStatus());
    *out_direct = jc->hash_index.ViewDirectInt64().mode;
    *out_swiss = jc->hash_index.ViewInt64Slots().ctrl != nullptr;

    DataChunk pc(sc, probe_rows.size());
    for (const Row& r : probe_rows) pc.Append(r);
    OocAdaptiveHashProbeSource probe(jc, MakeTestTileSource({pc}), {},
                                     "HtLayoutsProbe");
    EXPECT_SUCCESS(probe.Open(&ctx));
    TileArena wire = MakePipelineWireArena();
    std::multiset<std::pair<int64_t, int64_t>> got;
    for (;;) {
      wire.Reset();
      TileView tile;
      auto more = probe.NextTile(&ctx, wire, &tile, max_rows);
      EXPECT_SUCCESS(more.GetStatus());
      if (!more.HasValue() || !more.Value()) break;
      DataChunk dc;
      EXPECT_SUCCESS(MaterializeTileToDataChunk(tile, &dc));
      for (size_t r = 0; r < dc.Size(); ++r) {
        const Row row = dc.RowAt(r);
        if (kind == JoinKind::kSemi || kind == JoinKind::kAnti) {
          got.insert({row[1].AsInt64(), 0});
        } else {
          EXPECT_EQ(row[0].AsInt64(), row[2].AsInt64());
          got.insert({row[1].AsInt64(), row[3].AsInt64()});
        }
      }
    }
    *out_llvm_rows = jc->probe_stats.ht_probe_llvm_rows;
    return got;
  };

  // 1. DirectArray (unique + non-unique L15 First-Hit Expand).
  for (const bool dup : {false, true}) {
    std::vector<Row> b, p;
    std::map<int64_t, std::vector<int64_t>> by_k;
    for (int64_t i = 0; i < 200; ++i) {
      b.push_back(Row({Value(i * 2), Value(i)}));
      by_k[i * 2].push_back(i);
      if (dup && i % 5 == 0) {
        b.push_back(Row({Value(i * 2), Value(i + 1000)}));
        by_k[i * 2].push_back(i + 1000);
      }
    }
    std::multiset<std::pair<int64_t, int64_t>> want;
    for (int64_t i = -20; i < 450; ++i) {
      p.push_back(Row({Value(i), Value(i + 50)}));
      if (auto it = by_k.find(i); it != by_k.end()) {
        for (int64_t bv : it->second) want.insert({i + 50, bv});
      }
    }
    PipelineJoinHashIndex::DirectMode dm{};
    bool sw = false;
    size_t lr = 0;
    const auto got =
        run_join(JoinKind::kInner, b, p, dup ? 7U : 1024U, &dm, &sw, &lr);
    EXPECT_EQ(dm, PipelineJoinHashIndex::DirectMode::kArray);
    EXPECT_EQ(got, want);
    EXPECT_EQ(lr > 0, llvm);
  }

  // 2. DirectBitset (Semi & Anti).
  {
    std::vector<Row> b, p;
    std::set<int64_t> bset;
    for (int64_t i = 0; i < 120; ++i) {
      b.push_back(Row({Value(i * 3), Value(i)}));
      bset.insert(i * 3);
    }
    std::multiset<std::pair<int64_t, int64_t>> want_semi, want_anti;
    for (int64_t i = -10; i < 400; ++i) {
      p.push_back(Row({Value(i), Value(i + 100)}));
      if (bset.contains(i)) {
        want_semi.insert({i + 100, 0});
      } else {
        want_anti.insert({i + 100, 0});
      }
    }
    for (const JoinKind k : {JoinKind::kSemi, JoinKind::kAnti}) {
      PipelineJoinHashIndex::DirectMode dm{};
      bool sw = false;
      size_t lr = 0;
      const auto got = run_join(k, b, p, 1024, &dm, &sw, &lr);
      EXPECT_EQ(dm, PipelineJoinHashIndex::DirectMode::kBitset);
      EXPECT_EQ(got, k == JoinKind::kSemi ? want_semi : want_anti);
      EXPECT_EQ(lr > 0, llvm);
    }
  }

  // 3. Singleton (explicit SIMD equality + compact).
  {
    const std::vector<Row> b{Row({Value(int64_t{777}), Value(int64_t{42})})};
    std::vector<Row> p;
    std::multiset<std::pair<int64_t, int64_t>> want;
    for (int64_t i = 0; i < 100; ++i) {
      const int64_t k = (i % 13 == 0) ? 777 : i;
      p.push_back(Row({Value(k), Value(i)}));
      if (k == 777) want.insert({i, 42});
    }
    PipelineJoinHashIndex::DirectMode dm{};
    bool sw = false;
    size_t lr = 0;
    const auto got = run_join(JoinKind::kInner, b, p, 1024, &dm, &sw, &lr);
    EXPECT_EQ(got, want);
    EXPECT_EQ(lr > 0, llvm);
  }

  // 4. Swiss16 (large sparse existence-only Semi & Anti).
  {
    auto sparse = [](int64_t i) { return i * (int64_t{1} << 29) + 17; };
    std::vector<Row> b, p;
    std::set<int64_t> bset;
    for (int64_t i = 0; i < 2500; ++i) {
      b.push_back(Row({Value(sparse(i)), Value(i)}));
      bset.insert(sparse(i));
    }
    std::multiset<std::pair<int64_t, int64_t>> want_semi, want_anti;
    for (int64_t i = 0; i < 4000; ++i) {
      const int64_t k = (i % 3 == 0) ? sparse(i % 2500) : sparse(i + 5000);
      p.push_back(Row({Value(k), Value(i)}));
      if (bset.contains(k)) {
        want_semi.insert({i, 0});
      } else {
        want_anti.insert({i, 0});
      }
    }
    for (const JoinKind k : {JoinKind::kSemi, JoinKind::kAnti}) {
      PipelineJoinHashIndex::DirectMode dm{};
      bool sw = false;
      size_t lr = 0;
      const auto got = run_join(k, b, p, 1024, &dm, &sw, &lr);
      EXPECT_EQ(dm, PipelineJoinHashIndex::DirectMode::kNone);
      EXPECT_TRUE(sw);
      EXPECT_EQ(got, k == JoinKind::kSemi ? want_semi : want_anti);
      EXPECT_EQ(lr > 0, llvm);
    }
  }
}

TEST(PipelineP3aTest, R13R14R15EmptySingletonDedupAndMarkMask) {
  using Index = PipelineJoinHashIndex;
  const Schema i_sc(
      "t", {Column("k", ValueType::kInt64), Column("v", ValueType::kInt64)});
  const Schema s_sc(
      "s", {Column("k", ValueType::kVarChar), Column("v", ValueType::kInt64)});
  struct RunResult {
    std::vector<Row> rows;
    bool probe_opened{false};
    bool unique_keys{false};
    bool has_null_key{false};
    bool has_singleton{false};
    bool spilled{false};
    Index::DirectMode direct_mode{Index::DirectMode::kNone};
    uint64_t row_conversions{0};
    size_t jit_probe_batches{0};
  };
  auto run = [&](const Schema& sc, JoinKind kind, bool build_left,
                 bool mark_null_aware, const std::vector<Row>& build_rows,
                 const std::vector<Row>& probe_rows, size_t max_rows = 16,
                 bool force_spill = false, bool parallel_probe = false) {
    OocHashJoinSpec spec;
    spec.kind = kind;
    spec.build_left = build_left;
    spec.mark_null_aware = mark_null_aware;
    spec.left_schema = spec.right_schema = sc;
    spec.left_cols = spec.right_cols = {0};
    auto jc = std::make_shared<OocHashJoinContext>(std::move(spec));
    auto grant_or =
        QueryMemoryCoordinator::Global().AcquireGrant(512U << 10, 512U << 10);
    EXPECT_SUCCESS(grant_or.GetStatus());
    PipelineContext ctx(nullptr, std::move(grant_or.Value()), 2);
    OocHashBuildSink sink(jc, "R13Build");
    EXPECT_SUCCESS(sink.Init(&ctx, 1));
    if (!build_rows.empty()) {
      DataChunk bc(sc, build_rows.size());
      for (const Row& r : build_rows) bc.Append(r);
      EXPECT_SUCCESS(TestConsumeChunk(sink, &ctx, 0, bc));
    }
    EXPECT_SUCCESS(sink.Combine(&ctx));
    if (force_spill) {
      EXPECT_SUCCESS(sink.OnSpillRequested(&ctx));
    }
    auto fin = sink.Finalize(&ctx);
    EXPECT_SUCCESS(fin.GetStatus());

    RunResult res;
    res.spilled = jc->spilled;
    res.unique_keys = jc->HasUniqueBuildKeys();
    res.has_null_key = jc->build_has_null_key;
    res.has_singleton = jc->hash_index.ViewSingletonInt64().has_value();
    res.direct_mode = jc->hash_index.ViewDirectInt64().mode;

    DataChunk pc(sc, probe_rows.size());
    for (const Row& r : probe_rows) pc.Append(r);
    OocAdaptiveHashProbeSource probe(jc, MakeTestTileSource({pc}), {},
                                     "R13Probe");
    OocQueryMetrics metrics;
    TileArena wire = MakePipelineWireArena();
    std::vector<DataChunk> captured;
    if (parallel_probe && probe.SupportsParallelPull()) {
      {
        OocQueryScope scope(&metrics);
        EXPECT_SUCCESS(probe.OpenParallel(&ctx, 2));
      }
      for (size_t w = 0; w < 2; ++w) {
        for (;;) {
          wire.Reset();
          TileView tile;
          StatusOr<bool> more(false);
          {
            OocQueryScope scope(&metrics);
            more = probe.NextTileParallel(&ctx, w, wire, &tile, max_rows);
          }
          EXPECT_SUCCESS(more.GetStatus());
          if (!more.HasValue() || !more.Value()) break;
          DataChunk dc;
          EXPECT_SUCCESS(MaterializeTileToDataChunk(tile, &dc));
          captured.push_back(std::move(dc));
        }
      }
    } else {
      {
        OocQueryScope scope(&metrics);
        EXPECT_SUCCESS(probe.Open(&ctx));
      }
      for (;;) {
        wire.Reset();
        TileView tile;
        StatusOr<bool> more(false);
        {
          OocQueryScope scope(&metrics);
          more = probe.NextTile(&ctx, wire, &tile, max_rows);
        }
        EXPECT_SUCCESS(more.GetStatus());
        if (!more.HasValue() || !more.Value()) break;
        DataChunk dc;
        EXPECT_SUCCESS(MaterializeTileToDataChunk(tile, &dc));
        captured.push_back(std::move(dc));
      }
    }
    for (const DataChunk& dc : captured) {
      for (size_t r = 0; r < dc.Size(); ++r) res.rows.push_back(dc.RowAt(r));
    }
    res.probe_opened = jc->probe_opened;
    res.row_conversions = metrics.row_conversions.load();
    res.jit_probe_batches = jc->probe_stats.jit_probe_batches;
    return res;
  };

  const std::vector<Row> probe_i{
      Row({Value(int64_t{42}), Value(int64_t{1})}),
      Row({Value(int64_t{99}), Value(int64_t{2})}),
      Row({Value(), Value(int64_t{3})}),
      Row({Value(int64_t{7}), Value(int64_t{4})}),
  };

  for (const auto& [kind, bl] :
       std::vector<std::pair<JoinKind, bool>>{{JoinKind::kInner, false},
                                              {JoinKind::kSemi, false},
                                              {JoinKind::kSemi, true},
                                              {JoinKind::kAnti, true},
                                              {JoinKind::kLeftOuter, true},
                                              {JoinKind::kRightOuter, false}}) {
    const auto r = run(i_sc, kind, bl, false, {}, probe_i);
    EXPECT_TRUE(r.rows.empty());
    EXPECT_FALSE(r.probe_opened);
  }

  for (bool spill : {false, true}) {
    const auto naa_null = run(i_sc, JoinKind::kNullAwareAnti, false, false,
                              {Row({Value(int64_t{42}), Value(int64_t{10})}),
                               Row({Value(), Value(int64_t{20})})},
                              probe_i, 16, spill, /*parallel_probe=*/spill);
    EXPECT_EQ(naa_null.spilled, spill);
    EXPECT_TRUE(naa_null.has_null_key);
    EXPECT_TRUE(naa_null.rows.empty());
    EXPECT_FALSE(naa_null.probe_opened);
  }

  const auto empty_anti =
      run(i_sc, JoinKind::kAnti, false, false, {}, probe_i, 3);
  const auto empty_naa =
      run(i_sc, JoinKind::kNullAwareAnti, false, false, {}, probe_i, 3);
  const auto empty_mark3 =
      run(i_sc, JoinKind::kMark, false, true, {}, probe_i, 3);
  const auto empty_left =
      run(i_sc, JoinKind::kLeftOuter, false, false, {}, probe_i, 3);
  const auto empty_right_bl =
      run(i_sc, JoinKind::kRightOuter, true, false, {}, probe_i, 3);
  EXPECT_EQ(empty_anti.rows.size(), 4U);
  EXPECT_EQ(empty_naa.rows.size(), 4U);
  ASSERT_EQ(empty_mark3.rows.size(), 4U);
  for (const Row& r : empty_mark3.rows) {
    ASSERT_EQ(r.Count(), 3U);
    EXPECT_FALSE(r[2].IsNull());
    EXPECT_EQ(r[2].AsInt64(), 0);
  }
  ASSERT_EQ(empty_left.rows.size(), 4U);
  EXPECT_TRUE(empty_left.rows[0][2].IsNull());
  EXPECT_TRUE(empty_left.rows[0][3].IsNull());
  ASSERT_EQ(empty_right_bl.rows.size(), 4U);
  EXPECT_TRUE(empty_right_bl.rows[0][0].IsNull());
  EXPECT_EQ(empty_right_bl.rows[0][2].AsInt64(), 42);
  EXPECT_EQ(empty_anti.row_conversions, 0U);
  EXPECT_EQ(empty_mark3.row_conversions, 0U);
  EXPECT_EQ(empty_left.row_conversions, 0U);

  const std::vector<Row> single_build{
      Row({Value(int64_t{42}), Value(int64_t{100})}),
      Row({Value(), Value(int64_t{200})}),
  };
  const auto single_inner =
      run(i_sc, JoinKind::kInner, false, false, single_build, probe_i);
  const auto single_semi =
      run(i_sc, JoinKind::kSemi, false, false, single_build, probe_i);
  const auto single_anti =
      run(i_sc, JoinKind::kAnti, false, false, single_build, probe_i);
  EXPECT_TRUE(single_inner.has_singleton);
  EXPECT_EQ(single_inner.jit_probe_batches, 0U);
  ASSERT_EQ(single_inner.rows.size(), 1U);
  EXPECT_EQ(single_inner.rows[0][3].AsInt64(), 100);
  EXPECT_EQ(single_semi.rows.size(), 1U);
  EXPECT_EQ(single_anti.rows.size(), 3U);

  std::vector<Row> sparse_dup_build;
  for (int64_t i = 0; i < 80; ++i) {
    const int64_t k = (i % 4) * (int64_t{1} << 30);
    sparse_dup_build.push_back(Row({Value(k), Value(i)}));
  }
  const auto sparse_semi =
      run(i_sc, JoinKind::kSemi, false, false, sparse_dup_build,
          {Row({Value(int64_t{0}), Value(int64_t{1})}),
           Row({Value(int64_t{1} << 30), Value(int64_t{2})}),
           Row({Value(int64_t{5}), Value(int64_t{3})})});
  EXPECT_EQ(sparse_semi.direct_mode, Index::DirectMode::kNone);
  EXPECT_TRUE(sparse_semi.unique_keys);
  EXPECT_EQ(sparse_semi.rows.size(), 2U);

  std::vector<Row> str_dup_build;
  for (int64_t i = 0; i < 32; ++i) {
    str_dup_build.push_back(
        Row({Value(i % 2 == 0 ? "alpha" : "beta"), Value(i)}));
  }
  const auto str_semi = run(s_sc, JoinKind::kSemi, false, false, str_dup_build,
                            {Row({Value("alpha"), Value(int64_t{1})}),
                             Row({Value("gamma"), Value(int64_t{2})}),
                             Row({Value(), Value(int64_t{3})})});
  EXPECT_TRUE(str_semi.unique_keys);
  ASSERT_EQ(str_semi.rows.size(), 1U);
  EXPECT_EQ(str_semi.rows[0][0].AsStringView(), "alpha");

  std::vector<Row> dense_mark_build;
  for (int64_t i = 0; i < 100; ++i) {
    dense_mark_build.push_back(Row({Value(i == 50 ? 42 : 1000 + i), Value(i)}));
  }
  dense_mark_build.push_back(Row({Value(int64_t{42}), Value(int64_t{999})}));
  auto dense_mark_with_null = dense_mark_build;
  dense_mark_with_null.push_back(Row({Value(), Value(int64_t{1000})}));
  const auto m2 = run(i_sc, JoinKind::kMark, false, false, dense_mark_with_null,
                      probe_i, 2);
  const auto m3_no_null =
      run(i_sc, JoinKind::kMark, false, true, dense_mark_build, probe_i, 2);
  const auto m3_null =
      run(i_sc, JoinKind::kMark, false, true, dense_mark_with_null, probe_i, 2);
  const auto m3_null_spill =
      run(i_sc, JoinKind::kMark, false, true, dense_mark_with_null, probe_i, 2,
          /*force_spill=*/true);
  const auto m3_all_null = run(i_sc, JoinKind::kMark, false, true,
                               {Row({Value(), Value(int64_t{1})})}, probe_i, 2);
  EXPECT_EQ(m3_null.direct_mode, Index::DirectMode::kBitset);
  EXPECT_TRUE(m3_null.unique_keys);
  EXPECT_TRUE(m3_null.has_null_key);
  EXPECT_EQ(m3_null.row_conversions, 0U);
  EXPECT_EQ(m3_no_null.row_conversions, 0U);
  EXPECT_EQ(m2.row_conversions, 0U);
  auto marks_by_v = [](const std::vector<Row>& rows) {
    std::map<int64_t, std::optional<int64_t>> out;
    for (const Row& r : rows) {
      out[r[1].AsInt64()] =
          r[2].IsNull() ? std::nullopt : std::optional<int64_t>(r[2].AsInt64());
    }
    return out;
  };
  using MarkMap = std::map<int64_t, std::optional<int64_t>>;
  EXPECT_EQ(marks_by_v(m2.rows), (MarkMap{{1, 1}, {2, 0}, {3, 0}, {4, 0}}));
  EXPECT_EQ(marks_by_v(m3_no_null.rows),
            (MarkMap{{1, 1}, {2, 0}, {3, std::nullopt}, {4, 0}}));
  const MarkMap expect_null{
      {1, 1}, {2, std::nullopt}, {3, std::nullopt}, {4, std::nullopt}};
  EXPECT_EQ(marks_by_v(m3_null.rows), expect_null);
  EXPECT_TRUE(m3_null_spill.spilled);
  EXPECT_EQ(marks_by_v(m3_null_spill.rows), expect_null);
  EXPECT_EQ(marks_by_v(m3_all_null.rows), (MarkMap{{1, std::nullopt},
                                                   {2, std::nullopt},
                                                   {3, std::nullopt},
                                                   {4, std::nullopt}}));
}

TEST(PipelineP3aTest, LowerBatchFusesFilterProjectAcrossPassThroughAndSpans) {
  if (!StageEvalEnabled()) GTEST_SKIP();
  using enum BinaryOperation;
  const ScopedEnvVar sync_jit("TINYLAMB_JIT_SYNC", "1");
  ScopedEnvVar threshold_env("TINYLAMB_JIT_THRESHOLD_ROWS", "1");
  ScopedEnvVar stage_env("TINYLAMB_DISABLE_STAGE_JIT", "0");
  const bool jit = JitInt64Kernels::Available();

  const Schema sx("t", {Column("x", ValueType::kInt64)});
  const Schema sx_alias("t_alias", {Column("x", ValueType::kInt64)});
  const Schema sy("t", {Column("y", ValueType::kInt64)});
  const auto x = ColumnValueExp("t.x");
  const auto x_alias = ColumnValueExp("t_alias.x");
  const auto y = ColumnValueExp("t.y");
  const auto pred0 =
      BinaryExpressionExp(x, kGreaterThan, ConstantValueExp(Value(int64_t{1})));
  const auto expr1 = BinaryExpressionExp(
      BinaryExpressionExp(x_alias, kMultiply,
                          ConstantValueExp(Value(int64_t{2}))),
      kAdd, ConstantValueExp(Value(int64_t{1})));
  const auto pred2 = BinaryExpressionExp(y, kGreaterThanEquals,
                                         ConstantValueExp(Value(int64_t{9})));
  const auto expr3 =
      BinaryExpressionExp(y, kAdd, ConstantValueExp(Value(int64_t{10})));

  const auto fstage0 = LambFilterStage::Match(pred0, sx);
  const auto pitem1 = LambProjectionStage::Match(0, expr1, sx_alias);
  const auto fstage2 = LambFilterStage::Match(pred2, sy);
  const auto pitem3 = LambProjectionStage::Match(0, expr3, sy);
  ASSERT_TRUE(fstage0 && fstage0->predicate && pitem1);
  ASSERT_TRUE(fstage2 && fstage2->predicate && pitem3);

  auto pstage1 = std::make_shared<LambProjectionStage>();
  pstage1->items = {*pitem1};
  pstage1->stage_program = pstage1->BuildStageProgram(&*fstage0->predicate);
  auto pstage3 = std::make_shared<LambProjectionStage>();
  pstage3->items = {*pitem3};
  pstage3->stage_program = pstage3->BuildStageProgram(&*fstage2->predicate);

  const std::vector<NamedExpression> cols1{{"y", expr1}};
  const std::vector<NamedExpression> cols3{{"z", expr3}};
  constexpr LambOrigin kOrigin0{11, 1};
  constexpr LambOrigin kOrigin2{11, 2};

  DataChunk input(sx, 67);
  for (const Value& v :
       {Value(int64_t{0}), Value(int64_t{1}), Value(), Value(int64_t{3}),
        Value(int64_t{4}), Value(int64_t{5})}) {
    input.Append(Row({v}));
  }
  for (int i = 0; i < 61; ++i) input.Append(Row({Value(int64_t{2})}));
  DataChunk no_match(sx, 64);
  for (const Value& v : {Value(int64_t{-2}), Value(int64_t{-1}), Value()}) {
    no_match.Append(Row({v}));
  }
  for (int i = 0; i < 61; ++i) no_match.Append(Row({Value(int64_t{-1})}));

  auto run_chain =
      [&](PipelineContext& ctx,
          const std::vector<std::shared_ptr<PipelineOperator>>& chain,
          const DataChunk& src, std::optional<JitBatchKernel>* cached) {
        TileArena arena(nullptr, TileArenaBilling::kExternallyAccounted);
        TileView tile;
        TileView scratch;
        EXPECT_SUCCESS(TileViewFromDataChunk(src, arena, &tile));
        bool exhausted = false;
        EXPECT_SUCCESS(ApplyOperatorChainTile(
            &ctx, chain, arena, &tile, &scratch, &exhausted, true, cached));
        std::vector<int64_t> vals;
        if (!tile.Empty()) {
          DataChunk out;
          EXPECT_SUCCESS(MaterializeTileToDataChunk(tile, &out, nullptr));
          for (size_t r = 0; r < out.Size(); ++r) {
            vals.push_back(out.RowAt(r)[0].AsInt64());
          }
        }
        return vals;
      };

  {
    auto f0 = std::make_shared<FilterOp>(pred0, sx, fstage0,
                                         FilterOp::Estimate{kOrigin0, 6, 3});
    auto rename = std::make_shared<RenameOp>("t", "t_alias");
    auto always_true = std::make_shared<FilterOp>(
        ConstantValueExp(Value(int64_t{1})), sx_alias);
    auto p1 = std::make_shared<ProjectOp>(cols1, sx_alias, pstage1);
    auto f2 = std::make_shared<FilterOp>(pred2, sy, fstage2,
                                         FilterOp::Estimate{kOrigin2, 3, 2});
    auto p3 = std::make_shared<ProjectOp>(cols3, sy, pstage3);
    ASSERT_TRUE(rename->IsPassThrough());
    ASSERT_TRUE(always_true->IsPassThrough());
    ASSERT_TRUE(p1->CanFuseFilter(*f0));
    ASSERT_TRUE(p3->CanFuseFilter(*f2));
    std::vector<std::shared_ptr<PipelineOperator>> chain{
        f0, rename, always_true, p1, f2, p3};
    PipelineContext ctx(nullptr, QueryMemoryGrant{});
    for (const auto& op : chain) ASSERT_SUCCESS(op->Open(&ctx));
    std::optional<JitBatchKernel> cached;

    const auto got = run_chain(ctx, chain, input, &cached);
    const auto got_empty = run_chain(ctx, chain, no_match, &cached);

    EXPECT_TRUE(cached.has_value());
    EXPECT_EQ(got, (std::vector<int64_t>{19, 21}));
    EXPECT_TRUE(got_empty.empty());
    EXPECT_EQ(f0->FusedJitBatches(), jit ? 2U : 0U);
    EXPECT_EQ(f2->FusedJitBatches(), jit ? 1U : 0U);
    EXPECT_EQ(ctx.lamb_fused_jit_batches.load(), jit ? 3U : 0U);
  }

  {
    auto f0 = std::make_shared<FilterOp>(pred0, sx, fstage0,
                                         FilterOp::Estimate{kOrigin0, 6, 3});
    auto limit = std::make_shared<LimitOp>(2);
    auto p1 = std::make_shared<ProjectOp>(cols1, sx_alias, pstage1);
    std::vector<std::shared_ptr<PipelineOperator>> chain{f0, limit, p1};
    PipelineContext ctx(nullptr, QueryMemoryGrant{});
    for (const auto& op : chain) ASSERT_SUCCESS(op->Open(&ctx));

    const auto got = run_chain(ctx, chain, input, nullptr);

    EXPECT_EQ(got, (std::vector<int64_t>{7, 9}));
    EXPECT_EQ(f0->FusedJitBatches(), 0U);
    EXPECT_EQ(ctx.lamb_fused_jit_batches.load(), 0U);
  }

  {
    auto f0 = std::make_shared<FilterOp>(pred0, sx, fstage0,
                                         FilterOp::Estimate{kOrigin0, 6, 3});
    auto p1_plain = std::make_shared<ProjectOp>(cols1, sx_alias);
    auto f2 = std::make_shared<FilterOp>(pred2, sy, fstage2,
                                         FilterOp::Estimate{kOrigin2, 3, 2});
    auto p3 = std::make_shared<ProjectOp>(cols3, sy, pstage3);
    ASSERT_FALSE(p1_plain->CanFuseFilter(*f0));
    std::vector<std::shared_ptr<PipelineOperator>> chain{f0, p1_plain, f2, p3};
    PipelineContext ctx(nullptr, QueryMemoryGrant{});
    for (const auto& op : chain) ASSERT_SUCCESS(op->Open(&ctx));

    const auto got = run_chain(ctx, chain, input, nullptr);

    EXPECT_EQ(got, (std::vector<int64_t>{19, 21}));
    EXPECT_EQ(f0->FusedJitBatches(), 0U);
    EXPECT_EQ(f2->FusedJitBatches(), jit ? 1U : 0U);
    EXPECT_EQ(ctx.lamb_fused_jit_batches.load(), jit ? 1U : 0U);
  }

  {
    Column ucol("x", ValueType::kInt64);
    ucol.SetUnsigned(true);
    const Schema sx_unsigned("t_alias", {ucol});
    FilterOp f0(pred0, sx, fstage0, FilterOp::Estimate{kOrigin0, 6, 3});
    ProjectOp p_unsigned(cols1, sx_unsigned, pstage1);
    EXPECT_FALSE(p_unsigned.CanFuseFilter(f0));
  }

  {
    const ScopedEnvVar parallel("TINYLAMB_DISABLE_PARALLEL_SCAN", nullptr);
    const ScopedEnvVar worker("TINYLAMB_DISABLE_WORKER_SCAN_FILTER", nullptr);
    ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                          Database::Create("alias_fuse_" + RandomString()));
    const ScopeExit cleanup([&] { db->DeleteAll(); });
    const Schema schema("t", {Column("k", ValueType::kInt64)});
    auto writer = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, table, db->CreateTable(writer, schema));
    for (const Value& v : {Value(0), Value(), Value(4), Value(9)}) {
      ASSERT_SUCCESS(table.Insert(writer.txn_, Row({v})).GetStatus());
    }
    for (int i = 0; i < 60; ++i) {
      ASSERT_SUCCESS(table.Insert(writer.txn_, Row({Value(0)})).GetStatus());
    }
    ASSERT_SUCCESS(writer.PreCommit());
    auto reader = db->BeginReadOnlyContext();
    const auto stats =
        TableStatistics(schema).ScaleToRows(kParallelScanMinRows);
    const auto scan = std::make_shared<FullScanPlan>(table, stats);
    const Expression residual =
        BinaryExpressionExp(FunctionCallExp("sqrt", {ColumnValueExp("k")}),
                            kGreaterThan, ConstantValueExp(Value(1)));
    const auto sel = std::make_shared<SelectionPlan>(scan, residual, stats);
    const auto ren = std::make_shared<RelationRenamePlan>(sel, "t_alias", "t");
    const std::vector<NamedExpression> outs{
        {"k1", BinaryExpressionExp(ColumnValueExp("t_alias.k"), kAdd,
                                   ConstantValueExp(Value(int64_t{1})))}};
    const auto plan = std::make_shared<ProjectionPlan>(ren, outs);

    auto lowered = PipelineLowering::Lower(plan, reader);
    ASSERT_SUCCESS(lowered.GetStatus());
    PipelineGraph graph = lowered.MoveValue();
    ASSERT_FALSE(graph.stages.empty());
    const auto& stage = graph.stages.back();
    ASSERT_EQ(stage.operators.size(), 3U);
    const auto* fop = dynamic_cast<const FilterOp*>(stage.operators[0].get());
    const auto* rop = dynamic_cast<const RenameOp*>(stage.operators[1].get());
    const auto* pop = dynamic_cast<const ProjectOp*>(stage.operators[2].get());
    ASSERT_NE(fop, nullptr);
    ASSERT_NE(rop, nullptr);
    ASSERT_NE(pop, nullptr);
    EXPECT_TRUE(pop->CanFuseFilter(*fop));

    PipelineExecutor exec(&reader, std::move(graph));
    const auto rows = DrainExecutor(&exec);

    ASSERT_SUCCESS(exec.GetStatus());
    std::vector<int64_t> vals;
    for (const Row& row : rows) vals.push_back(row[0].AsInt64());
    std::ranges::sort(vals);
    EXPECT_EQ(vals, (std::vector<int64_t>{5, 10}));
    if (jit) {
      EXPECT_GE(exec.Metrics().lamb_fused_jit_batches, 1U);
    } else {
      EXPECT_EQ(exec.Metrics().lamb_fused_jit_batches, 0U);
    }
  }
}

TEST(PipelineP3aTest,
     UniqueKeyDirectArenaProbeZeroCopyChainFastGatherAndFallbacks) {
  struct RecordingFlatSource final : PipelineSource {
    std::vector<DataChunk> batches;
    std::vector<std::array<const void*, 4>>* recorded_ptrs{nullptr};
    bool ignore_max_rows{false};
    BufferPin attach_pin;
    std::atomic<size_t> cursor{0};

    Status Open(PipelineContext*) override {
      cursor.store(0, std::memory_order_relaxed);
      return Status::kSuccess;
    }
    Status OpenParallel(PipelineContext*, size_t) override {
      cursor.store(0, std::memory_order_relaxed);
      return Status::kSuccess;
    }
    bool SupportsParallelPull() const noexcept override { return true; }
    bool CanReset() const noexcept override { return true; }
    Status Reset(PipelineContext*) override {
      cursor.store(0, std::memory_order_relaxed);
      return Status::kSuccess;
    }
    StatusOr<bool> PullOne(TileArena& arena, TileView* out, size_t max_rows) {
      const size_t idx = cursor.fetch_add(1, std::memory_order_relaxed);
      if (idx >= batches.size()) {
        out->Reset();
        return false;
      }
      const DataChunk& src = batches[idx];
      const uint32_t take =
          ignore_max_rows
              ? static_cast<uint32_t>(src.Size())
              : static_cast<uint32_t>(std::min<size_t>(src.Size(), max_rows));
      TileBuilder builder;
      builder.ResetUntyped(arena, src.ColumnCount(), take,
                           /*keep_positions=*/true, /*exact_capacity=*/true);
      for (uint32_t r = 0; r < take; ++r) {
        RETURN_IF_FAIL(builder.AppendRow(src.RowAt(r), RowPosition(1, r)));
      }
      RETURN_IF_FAIL(builder.Finish(out));
      if (attach_pin) {
        out->AddPin(attach_pin);
      }
      if (recorded_ptrs != nullptr && idx < recorded_ptrs->size()) {
        for (size_t c = 0; c < std::min<size_t>(4, out->ColumnCount()); ++c) {
          (*recorded_ptrs)[idx][c] = out->Col(c).data;
        }
      }
      return true;
    }
    StatusOr<bool> NextTile(PipelineContext*, TileArena& arena, TileView* out,
                            size_t max_rows) override {
      return PullOne(arena, out, max_rows);
    }
    StatusOr<bool> NextTileParallel(PipelineContext*, size_t, TileArena& arena,
                                    TileView* out, size_t max_rows) override {
      return PullOne(arena, out, max_rows);
    }
    void DumpExplain(std::ostream& out, int indent) const override {
      out << std::string(static_cast<size_t>(indent), ' ')
          << "RecordingFlatSource\n";
    }
    std::string Describe() const override { return "RecordingFlatSource"; }
  };

  auto build_join_ctx = [](const Schema& left_sc, const Schema& right_sc,
                           slot_t lcol, slot_t rcol, JoinKind kind,
                           bool build_left, const std::vector<Row>& build_rows,
                           PipelineContext& ctx) {
    OocHashJoinSpec spec;
    spec.left_schema = left_sc;
    spec.right_schema = right_sc;
    spec.left_cols = {lcol};
    spec.right_cols = {rcol};
    spec.key_null_safe = {false};
    spec.kind = kind;
    spec.build_left = build_left;
    auto jc = std::make_shared<OocHashJoinContext>(std::move(spec));
    OocHashBuildSink sink(jc, "Build");
    EXPECT_SUCCESS(sink.Init(&ctx, 1));
    const Schema& bsc = build_left ? left_sc : right_sc;
    DataChunk bc(bsc, build_rows.size());
    for (const Row& r : build_rows) bc.Append(r);
    EXPECT_SUCCESS(TestConsumeChunk(sink, &ctx, 0, bc));
    EXPECT_SUCCESS(sink.Finalize(&ctx).GetStatus());
    return jc;
  };

  // 1. 3-way star-join chain (DirectArray + Singleton + FlatAoS16) proving 0B
  // probe-column copy via pointer identity in both serial and parallel modes.
  const Schema fact_sc(
      "fact",
      {Column("ak", ValueType::kInt64), Column("bk", ValueType::kInt64),
       Column("ck", ValueType::kInt64), Column("tag", ValueType::kVarChar)});
  const Schema dim_c_sc("dim_c", {Column("k", ValueType::kInt64),
                                  Column("reg", ValueType::kInt64)});
  const Schema dim_b_sc("dim_b", {Column("k", ValueType::kInt64),
                                  Column("score", ValueType::kDouble)});
  const Schema dim_a_sc("dim_a", {Column("k", ValueType::kInt64),
                                  Column("wt", ValueType::kInt64)});

  std::vector<Row> dim_c_rows;
  for (int64_t k = 1; k <= 16; ++k) {
    dim_c_rows.push_back(Row({Value(k), Value(k * 10)}));
  }
  const std::vector<Row> dim_b_rows{
      Row({Value(int64_t{7}), Value(double{42.5})})};
  const std::vector<Row> dim_a_rows{
      Row({Value(int64_t{1}), Value(int64_t{100})}),
      Row({Value(int64_t{100000000}), Value()}),
      Row({Value(int64_t{200000000}), Value(int64_t{300})}),
  };

  DataChunk fact_batch(fact_sc, 64);
  for (int64_t i = 0; i < 64; ++i) {
    const int64_t ak = (i % 3 == 0) ? 1 : (i % 3 == 1 ? 100000000 : 200000000);
    const int64_t ck = (i % 16) + 1;
    fact_batch.Append(
        Row({Value(ak), Value(int64_t{7}), Value(ck),
             Value("non_inlined_star_payload_" + std::to_string(i))}));
  }

  for (bool parallel : {false, true}) {
    PipelineContext ctx(nullptr, QueryMemoryGrant{});
    auto jc_c = build_join_ctx(fact_sc, dim_c_sc, 2, 0, JoinKind::kInner, false,
                               dim_c_rows, ctx);
    const Schema s1(
        "j1",
        {Column("ak", ValueType::kInt64), Column("bk", ValueType::kInt64),
         Column("tag", ValueType::kVarChar), Column("reg", ValueType::kInt64)});
    auto jc_b = build_join_ctx(s1, dim_b_sc, 1, 0, JoinKind::kInner, false,
                               dim_b_rows, ctx);
    const Schema s2("j2", {Column("ak", ValueType::kInt64),
                           Column("tag", ValueType::kVarChar),
                           Column("reg", ValueType::kInt64),
                           Column("score", ValueType::kDouble)});
    auto jc_a = build_join_ctx(s2, dim_a_sc, 0, 0, JoinKind::kInner, false,
                               dim_a_rows, ctx);

    std::vector<std::array<const void*, 4>> src_ptrs(1);
    auto src = std::make_shared<RecordingFlatSource>();
    src->batches.push_back(fact_batch);
    src->recorded_ptrs = &src_ptrs;

    using OpVec = std::vector<std::shared_ptr<PipelineOperator>>;
    auto p_c = std::make_shared<OocAdaptiveHashProbeSource>(jc_c, src, OpVec{});
    ASSERT_TRUE(p_c->BindOutputColumns({0, 1, 3, 5}, 6));
    auto p_b = std::make_shared<OocAdaptiveHashProbeSource>(jc_b, p_c, OpVec{});
    ASSERT_TRUE(p_b->BindOutputColumns({0, 2, 3, 5}, 6));
    OocAdaptiveHashProbeSource p_a(jc_a, p_b, OpVec{});
    ASSERT_TRUE(p_a.BindOutputColumns({1, 2, 3, 5}, 6));

    TileArena wire = MakePipelineWireArena();
    TileView out;
    if (parallel) {
      ASSERT_SUCCESS(p_a.OpenParallel(&ctx, 1));
      ASSIGN_OR_ASSERT_FAIL(bool, got,
                            p_a.NextTileParallel(&ctx, 0, wire, &out, 1024));
      ASSERT_TRUE(got);
    } else {
      ASSERT_SUCCESS(p_a.Open(&ctx));
      ASSIGN_OR_ASSERT_FAIL(bool, got, p_a.NextTile(&ctx, wire, &out, 1024));
      ASSERT_TRUE(got);
    }

    TileView eof_tile;
    ASSIGN_OR_ASSERT_FAIL(
        bool, more,
        parallel ? p_a.NextTileParallel(&ctx, 0, wire, &eof_tile, 1024)
                 : p_a.NextTile(&ctx, wire, &eof_tile, 1024));
    EXPECT_FALSE(more);
    ASSERT_EQ(out.Size(), 64U);
    ASSERT_EQ(out.ColumnCount(), 4U);
    EXPECT_EQ(out.Col(0).data, src_ptrs[0][3]);
    if (!parallel) {
      EXPECT_GT(jc_a->probe_stats.jit_probe_batches, 0U);
    }
    EXPECT_EQ(out.PositionAt(13), RowPosition(1, 13));
    for (uint32_t r = 0; r < 64; ++r) {
      const Row row = out.RowAt(r);
      EXPECT_EQ(row[0].value.varchar_value,
                "non_inlined_star_payload_" + std::to_string(r));
      EXPECT_EQ(row[1].AsInt64(), ((r % 16) + 1) * 10);
      EXPECT_DOUBLE_EQ(row[2].AsDouble(), 42.5);
      if (r % 3 == 0) {
        EXPECT_EQ(row[3].AsInt64(), 100);
      } else if (r % 3 == 1) {
        EXPECT_TRUE(row[3].IsNull());
      } else {
        EXPECT_EQ(row[3].AsInt64(), 300);
      }
    }
  }

  // 2. Empty-match arena rewind + partial-match string borrow + build_left
  // LEFT OUTER unmatched build drain + 100%-match SEMI/MARK zero-copy borrow.
  {
    PipelineContext ctx(nullptr, QueryMemoryGrant{});
    const Schema psc("p", {Column("k", ValueType::kInt64),
                           Column("s", ValueType::kVarChar)});
    const Schema bsc(
        "b", {Column("k", ValueType::kInt64), Column("v", ValueType::kInt64)});
    const std::vector<Row> b_rows{
        Row({Value(int64_t{10}), Value(int64_t{1000})}),
        Row({Value(int64_t{20}), Value(int64_t{2000})}),
        Row({Value(int64_t{30}), Value(int64_t{3000})}),
    };
    auto jc = build_join_ctx(bsc, psc, 0, 0, JoinKind::kLeftOuter,
                             /*build_left=*/true, b_rows, ctx);

    auto src = std::make_shared<RecordingFlatSource>();
    for (int t = 0; t < 40; ++t) {
      DataChunk chunk(psc, 8);
      for (int i = 0; i < 8; ++i) {
        const int64_t k = (t == 39 && i < 4) ? ((i % 2 == 0) ? 10 : 20) : 999;
        chunk.Append(Row({Value(k), Value("long_arena_string_payload_" +
                                          std::to_string(t * 8 + i))}));
      }
      src->batches.push_back(std::move(chunk));
    }

    OocAdaptiveHashProbeSource probe(jc, src, {});
    ASSERT_SUCCESS(probe.Open(&ctx));
    TileArena wire = MakePipelineWireArena();
    std::vector<Row> rows;
    size_t peak_used = 0;
    while (true) {
      wire.Reset();
      TileView tile;
      ASSIGN_OR_ASSERT_FAIL(bool, got, probe.NextTile(&ctx, wire, &tile, 1024));
      if (!got) break;
      peak_used = std::max(peak_used, wire.UsedBytes());
      for (uint32_t r = 0; r < tile.Size(); ++r) rows.push_back(tile.RowAt(r));
    }

    EXPECT_LT(peak_used, 64U * 1024U);
    ASSERT_EQ(rows.size(), 5U);
    size_t unmatched = 0;
    for (const Row& r : rows) {
      if (r[0].AsInt64() == 30) {
        EXPECT_EQ(r[1].AsInt64(), 3000);
        EXPECT_TRUE(r[2].IsNull());
        EXPECT_TRUE(r[3].IsNull());
        ++unmatched;
      } else {
        EXPECT_TRUE(r[0].AsInt64() == 10 || r[0].AsInt64() == 20);
        EXPECT_FALSE(r[3].IsNull());
        EXPECT_TRUE(
            r[3].value.varchar_value.starts_with("long_arena_string_payload_"));
      }
    }
    EXPECT_EQ(unmatched, 1U);

    // 100%-match SEMI and MARK zero-copy pointer identity.
    for (JoinKind jk : {JoinKind::kSemi, JoinKind::kMark}) {
      auto jc_ex = build_join_ctx(psc, bsc, 0, 0, jk, false, b_rows, ctx);
      std::vector<std::array<const void*, 4>> ptrs(1);
      auto esrc = std::make_shared<RecordingFlatSource>();
      DataChunk chunk(psc, 4);
      for (int i = 0; i < 4; ++i) {
        chunk.Append(Row({Value(int64_t{10}),
                          Value("semi_mark_zero_copy_" + std::to_string(i))}));
      }
      esrc->batches.push_back(std::move(chunk));
      esrc->recorded_ptrs = &ptrs;
      OocAdaptiveHashProbeSource eprobe(jc_ex, esrc, {});
      ASSERT_SUCCESS(eprobe.Open(&ctx));
      TileArena ewire = MakePipelineWireArena();
      TileView etile;
      ASSIGN_OR_ASSERT_FAIL(bool, got,
                            eprobe.NextTile(&ctx, ewire, &etile, 1024));

      ASSERT_TRUE(got);
      ASSERT_EQ(etile.Size(), 4U);
      EXPECT_EQ(etile.Col(0).data, ptrs[0][0]);
      EXPECT_EQ(etile.Col(1).data, ptrs[0][1]);
      if (jk == JoinKind::kMark) {
        ASSERT_EQ(etile.ColumnCount(), 3U);
        for (uint32_t r = 0; r < 4; ++r) {
          EXPECT_EQ(etile.RowAt(r)[2].AsInt64(), 1);
        }
      }
    }

    // Fallback when upstream ignores max_rows (returns 8 rows for max_rows=3).
    auto jc_fb =
        build_join_ctx(psc, bsc, 0, 0, JoinKind::kInner, false, b_rows, ctx);
    auto fb_src = std::make_shared<RecordingFlatSource>();
    fb_src->ignore_max_rows = true;
    DataChunk fb_chunk(psc, 8);
    for (int i = 0; i < 8; ++i) {
      fb_chunk.Append(
          Row({Value(int64_t{10}), Value("fb_" + std::to_string(i))}));
    }
    fb_src->batches.push_back(std::move(fb_chunk));
    OocAdaptiveHashProbeSource fb_probe(jc_fb, fb_src, {});
    ASSERT_SUCCESS(fb_probe.Open(&ctx));
    std::vector<Row> fb_rows;
    while (true) {
      wire.Reset();
      TileView tile;
      ASSIGN_OR_ASSERT_FAIL(bool, got, fb_probe.NextTile(&ctx, wire, &tile, 3));
      if (!got) break;
      EXPECT_LE(tile.Size(), 3U);
      for (uint32_t r = 0; r < tile.Size(); ++r) {
        fb_rows.push_back(tile.RowAt(r));
      }
    }

    ASSERT_EQ(fb_rows.size(), 8U);
    for (size_t i = 0; i < 8; ++i) {
      EXPECT_EQ(fb_rows[i][1].value.varchar_value, "fb_" + std::to_string(i));
      EXPECT_EQ(fb_rows[i][3].AsInt64(), 1000);
    }

    // Build-only output projection on 100%-match join borrowing probe
    // Positions() must retain the probe tile's BufferPin even when all probe
    // columns are projected out.
    TileArena pin_arena(nullptr, TileArenaBilling::kExternallyAccounted, 1024);
    ASSERT_TRUE(pin_arena.AllocPadded(16, true).HasValue());
    ASSIGN_OR_ASSERT_FAIL(BufferPin, probe_pin, pin_arena.FreezeToPin());
    ASSERT_TRUE(static_cast<bool>(probe_pin));
    auto jc_pin =
        build_join_ctx(psc, bsc, 0, 0, JoinKind::kInner, false, b_rows, ctx);
    auto pin_src = std::make_shared<RecordingFlatSource>();
    pin_src->attach_pin = probe_pin;
    DataChunk pin_chunk(psc, 4);
    for (int i = 0; i < 4; ++i) {
      pin_chunk.Append(
          Row({Value(int64_t{10}), Value("p_" + std::to_string(i))}));
    }
    pin_src->batches.push_back(std::move(pin_chunk));
    OocAdaptiveHashProbeSource pin_probe(jc_pin, pin_src, {});
    ASSERT_TRUE(pin_probe.BindOutputColumns({2, 3}, 4));
    ASSERT_SUCCESS(pin_probe.Open(&ctx));
    wire.Reset();
    TileView pin_out;
    ASSIGN_OR_ASSERT_FAIL(bool, got_pin,
                          pin_probe.NextTile(&ctx, wire, &pin_out, 1024));

    ASSERT_TRUE(got_pin);
    ASSERT_EQ(pin_out.Size(), 4U);
    ASSERT_EQ(pin_out.ColumnCount(), 2U);
    EXPECT_TRUE(std::ranges::any_of(pin_out.Pins(), [&](const BufferPin& p) {
      return p.Identity() == probe_pin.Identity();
    }));
    ASSERT_TRUE(pin_out.HasPositions());
    EXPECT_EQ(pin_out.PositionAt(2), RowPosition(1, 2));
    EXPECT_EQ(pin_out.RowAt(2)[0].AsInt64(), 10);
    EXPECT_EQ(pin_out.RowAt(2)[1].AsInt64(), 1000);
  }

  // 3. Real-SQL 4-way star-join E2E (join_star_4way shape).
  {
    ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                          Database::Create("p3a_zc_star_" + RandomString()));
    const ScopeExit cleanup([&] { db->DeleteAll(); });
    SqlEngine eng(*db);
    {
      TransactionContext w = db->BeginContext();
      for (const char* ddl : {
               "CREATE TABLE zc_dim_a (k INT64, cat INT64, weight INT64)",
               "CREATE TABLE zc_dim_b (k INT64, score DOUBLE)",
               "CREATE TABLE zc_dim_c (k INT64, region INT64)",
               "CREATE TABLE zc_fact (a_key INT64, b_key INT64, c_key INT64, "
               "val1 INT64)",
           }) {
        auto r = eng.Execute(w, ddl);
        ASSERT_TRUE(r.HasValue()) << eng.LastError();
        r.Value().Drain();
      }
      auto ins_a = eng.Execute(
          w, "INSERT INTO zc_dim_a VALUES (1,0,10),(2,1,20),(3,2,30),(4,1,40)");
      ASSERT_TRUE(ins_a.HasValue()) << eng.LastError();
      ins_a.Value().Drain();
      auto ins_b = eng.Execute(
          w, "INSERT INTO zc_dim_b VALUES (1,40.0),(2,50.0),(3,60.0),(4,70.0)");
      ASSERT_TRUE(ins_b.HasValue()) << eng.LastError();
      ins_b.Value().Drain();
      auto ins_c = eng.Execute(
          w, "INSERT INTO zc_dim_c VALUES (1,5),(2,10),(3,12),(4,15)");
      ASSERT_TRUE(ins_c.HasValue()) << eng.LastError();
      ins_c.Value().Drain();
      std::string fsql = "INSERT INTO zc_fact VALUES ";
      for (int i = 0; i < 128; ++i) {
        if (i > 0) fsql += ",";
        fsql += "(" + std::to_string((i % 4) + 1) + "," +
                std::to_string(((i / 4) % 4) + 1) + "," +
                std::to_string(((i / 16) % 4) + 1) + "," + std::to_string(i) +
                ")";
      }
      auto ins_f = eng.Execute(w, fsql);
      ASSERT_TRUE(ins_f.HasValue()) << eng.LastError();
      ins_f.Value().Drain();
      ASSERT_SUCCESS(w.PreCommit());
    }

    const std::string sql =
        "SELECT c.region, a.cat, COUNT(*) AS cnt, "
        "SUM(f.val1 + a.weight) AS total_w, AVG(b.score) AS avg_s "
        "FROM zc_fact f "
        "JOIN zc_dim_a a ON f.a_key = a.k "
        "JOIN zc_dim_b b ON f.b_key = b.k "
        "JOIN zc_dim_c c ON f.c_key = c.k "
        "WHERE a.weight >= 20 AND b.score >= 50.0 AND c.region < 12 "
        "GROUP BY c.region, a.cat "
        "ORDER BY total_w DESC, c.region ASC, a.cat ASC LIMIT 50";
    std::vector<Row> got_rows;
    {
      TransactionContext ro = db->BeginReadOnlyContext();
      auto res = eng.Execute(ro, sql);
      ASSERT_TRUE(res.HasValue()) << eng.LastError();
      got_rows = res.Value().Collect();
    }

    std::map<std::pair<int64_t, int64_t>, std::pair<int64_t, int64_t>> oracle;
    const std::array<int64_t, 5> a_cat{0, 0, 1, 2, 1};
    const std::array<int64_t, 5> a_wt{0, 10, 20, 30, 40};
    const std::array<int64_t, 5> c_reg{0, 5, 10, 12, 15};
    for (int i = 0; i < 128; ++i) {
      const int ak = (i % 4) + 1;
      const int bk = ((i / 4) % 4) + 1;
      const int ck = ((i / 16) % 4) + 1;
      if (a_wt[ak] >= 20 && bk >= 2 && c_reg[ck] < 12) {
        auto& agg = oracle[{c_reg[ck], a_cat[ak]}];
        agg.first += 1;
        agg.second += i + a_wt[ak];
      }
    }
    ASSERT_EQ(got_rows.size(), oracle.size());
    int64_t total_cnt = 0;
    for (const Row& r : got_rows) {
      const auto it = oracle.find({r[0].AsInt64(), r[1].AsInt64()});
      ASSERT_NE(it, oracle.end());
      EXPECT_EQ(r[2].AsInt64(), it->second.first);
      EXPECT_EQ(r[3].AsInt64(), it->second.second);
      EXPECT_DOUBLE_EQ(r[4].AsDouble(), 60.0);
      total_cnt += r[2].AsInt64();
    }
    EXPECT_EQ(total_cnt, 36);
  }
}

TEST(PipelineP3aTest,
     UnderestimatedGrantAutoGrowsThroughPipelineWithoutSpilling) {
  auto& budget = ProcessMemoryBudget::Global();
  budget.ResetForTest(/*limit_bytes=*/size_t{16} << 20, 0, 0, false);
  const ScopeExit reset(RestoreProcessBudget);
  const auto before_spill = budget.TelemetrySnapshot().spill_bytes;

  class GrowCheckingSink final : public PipelineSink {
   public:
    size_t granted_after_reserve{0};
    bool spilled{false};
    Status Init(PipelineContext*, size_t) override { return Status::kSuccess; }
    Status ConsumeTile(PipelineContext* ctx, size_t, const TileView&) override {
      QueryMemoryGrant::LocalBatchCache cache(&ctx->grant, size_t{64} << 10);
      if (!cache.Reserve(size_t{512} << 10)) {
        return Status::kMemoryLimitExceeded;
      }
      granted_after_reserve = ctx->grant.GrantedBytes();
      cache.ReleaseAll();
      return Status::kSuccess;
    }
    Status OnSpillRequested(PipelineContext*, size_t) override {
      spilled = true;
      return Status::kSuccess;
    }
    StatusOr<std::shared_ptr<PipelineSource>> Finalize(
        PipelineContext*) override {
      return std::make_shared<RowVectorSource>(std::vector<Row>{});
    }
    std::string Describe() const override { return "GrowCheckingSink"; }
  };

  auto sink = std::make_shared<GrowCheckingSink>();
  const Schema schema("t", {Column("x", ValueType::kInt64)});
  std::vector<Row> rows = {Row({Value(int64_t{1})})};
  PipelineGraph g;
  g.requested_dop = 1;
  g.estimated_grant_bytes = size_t{256} << 10;
  g.min_grant_bytes = size_t{64} << 10;
  g.stages.push_back(
      PipelineStage{.id = 0,
                    .name = "GrowSink",
                    .source = std::make_shared<RowVectorSource>(rows),
                    .operators = {},
                    .sink = sink,
                    .output_binding = nullptr});
  PipelineExecutor exec(nullptr, std::move(g));
  EXPECT_TRUE(DrainExecutor(&exec).empty());
  ASSERT_EQ(exec.GetStatus(), Status::kSuccess)
      << exec.GetStatus().GetMessage();
  EXPECT_GT(sink->granted_after_reserve, size_t{256} << 10);
  EXPECT_FALSE(sink->spilled);
  EXPECT_EQ(budget.TelemetrySnapshot().spill_bytes, before_spill);

  // Also verify kFailedPull Reclaim grows an auto-grow grant before spilling.
  ASSIGN_OR_ASSERT_FAIL(QueryMemoryGrant, fp_grant,
                        QueryMemoryCoordinator::Global().AcquireGrant(
                            size_t{256} << 10, size_t{64} << 10, 50));
  fp_grant.EnableAutoGrow(true);
  PipelineContext fp_ctx(nullptr, std::move(fp_grant), 1);
  ASSERT_SUCCESS(fp_ctx.Reclaim(*sink, std::nullopt,
                                PipelineContext::ReclaimCause::kFailedPull));
  EXPECT_GT(fp_ctx.grant.GrantedBytes(), size_t{256} << 10);
  EXPECT_FALSE(sink->spilled);
}

TEST(PipelineP3aTest, HighIrReconcilesHybridJoinModeAndPreHavingGroupDomain) {
  const Schema ls(
      "l", {Column("k", ValueType::kInt64), Column("v", ValueType::kInt64)});
  const Schema rs("r", {Column("k", ValueType::kInt64)});
  const Plan lp = std::make_shared<ValuesPlan>(ls, std::vector<Row>{});
  const Plan rp = std::make_shared<ValuesPlan>(rs, std::vector<Row>{});

  auto make_join = [&](HashJoinMode mode) {
    auto pp = std::make_shared<ProductPlan>(
        lp, std::vector<ColumnName>{ColumnName("l", "k")}, rp,
        std::vector<ColumnName>{ColumnName("r", "k")}, mode, JoinKind::kInner);
    pp->PreferDynamicFilter(/*build_left=*/false);
    return pp;
  };
  const HighProgram mem_prog = ImportHigh(make_join(HashJoinMode::kInMemory));
  const HighProgram hyb_prog = ImportHigh(make_join(HashJoinMode::kHybrid));
  ASSERT_SUCCESS(mem_prog.GetStatus());
  ASSERT_SUCCESS(hyb_prog.GetStatus());
  ASSERT_TRUE(mem_prog.Instructions().back().Join());
  ASSERT_TRUE(hyb_prog.Instructions().back().Join());
  EXPECT_TRUE(mem_prog.Instructions().back().Join()->dynamic_filter);
  EXPECT_TRUE(hyb_prog.Instructions().back().Join()->dynamic_filter);

  // HashAggregate with HAVING retains pre-HAVING EstimatedGroups() in
  // LambReduceSpec::group_domain rather than post-HAVING EmitRowCount().
  AggregatePayload payload;
  payload.group_keys = {{"k", ColumnValueExp(ColumnName("l", "k"))}};
  payload.aggregates = {
      {"s", std::make_shared<AggregateExpression>(
                AggregationType::kSum, ColumnValueExp(ColumnName("l", "v")))}};
  payload.having = BinaryExpressionExp(ColumnValueExp(ColumnName("", "s")),
                                       BinaryOperation::kGreaterThan,
                                       ConstantValueExp(Value(int64_t{100})));
  payload.estimated_groups = 25000.0;
  const Plan agg = std::make_shared<HashAggregatePlan>(lp, std::move(payload));
  const HighProgram agg_prog = ImportHigh(agg);
  ASSERT_SUCCESS(agg_prog.GetStatus());
  const auto& reduce_op = agg_prog.Instructions().back();
  ASSERT_TRUE(reduce_op.ReduceSpec());
  EXPECT_GE(reduce_op.ReduceSpec()->group_domain, 25000U);
}

TEST(PipelineP3aTest, WorkerScanRowFilterPushdownUnifiedThresholdAndTlcsJoin) {
  if (!StageEvalEnabled()) GTEST_SKIP();
  const ScopedEnvVar parallel("TINYLAMB_DISABLE_PARALLEL_SCAN", nullptr);
  const ScopedEnvVar worker("TINYLAMB_DISABLE_WORKER_SCAN_FILTER", nullptr);
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create("scan_thresh_" + RandomString()));
  const ScopeExit cleanup([&] { db->DeleteAll(); });
  const Schema sc("t", {Column("id", ValueType::kInt64,
                               Constraint(Constraint::kPrimaryKey)),
                        Column("k", ValueType::kInt64)});
  const Schema rsc("r", {Column("id", ValueType::kInt64),
                         Column("t_id", ValueType::kInt64)});
  {
    auto w = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, t, db->CreateTable(w, sc));
    ASSIGN_OR_ASSERT_FAIL(Table, r, db->CreateTable(w, rsc));
    for (int64_t i = 0; i < 16; ++i) {
      ASSERT_SUCCESS(
          t.Insert(w.txn_, Row({Value(i), Value(i % 4)})).GetStatus());
      ASSERT_SUCCESS(r.Insert(w.txn_, Row({Value(i), Value(i)})).GetStatus());
    }
    ASSERT_SUCCESS(
        db->SetTableForeignKeys(w, "r",
                                {TableForeignKey{.name = "fk_t",
                                                 .child_columns = {"t_id"},
                                                 .parent_table = "t",
                                                 .parent_columns = {"id"},
                                                 .enforced = true}}));
    ASSERT_SUCCESS(w.PreCommit());
  }
  auto reader = db->BeginReadOnlyContext();
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, tbl, reader.GetTable("t"));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, rtbl, reader.GetTable("r"));
  const Expression pred = BinaryExpressionExp(
      ColumnValueExp(ColumnName("t", "k")), BinaryOperation::kEquals,
      ConstantValueExp(Value(int64_t{1})));

  // 1. Standalone heap scan with 16 rows (< 1,024) stays on FilterOp.
  {
    const auto small_st = TableStatistics(sc).ScaleToRows(16);
    const auto plan = std::make_shared<SelectionPlan>(
        std::make_shared<FullScanPlan>(*tbl, small_st), pred, small_st);
    ASSIGN_OR_ASSERT_FAIL(PipelineGraph, g,
                          PipelineLowering::Lower(plan, reader));
    const auto* src = dynamic_cast<const ParallelTableScanSource*>(
        g.stages.back().source.get());
    ASSERT_NE(src, nullptr);
    EXPECT_FALSE(src->HasRowFilter());
  }

  // 2. Multi-batch heap scan (2,048 rows >= 1,024, still < 8,192) pushes
  //    row filter even though ExplainAsParallel() is false.
  {
    const auto mid_st = TableStatistics(sc).ScaleToRows(2048);
    const auto plan = std::make_shared<SelectionPlan>(
        std::make_shared<FullScanPlan>(*tbl, mid_st), pred, mid_st);
    ASSIGN_OR_ASSERT_FAIL(PipelineGraph, g,
                          PipelineLowering::Lower(plan, reader));
    const auto* src = dynamic_cast<const ParallelTableScanSource*>(
        g.stages.back().source.get());
    ASSERT_NE(src, nullptr);
    EXPECT_FALSE(src->ExplainAsParallel());
    EXPECT_TRUE(src->HasRowFilter());
  }

  // 3. Small heap join without any Parachute TLCS peer stays on FilterOp; once
  //    child `r` is compacted to TLCS with Parachute aux, the 16-row parent
  //    `t` pushes SetRowFilter so AttachParachuteDirection sees its predicates.
  {
    const auto small_st = TableStatistics(sc).ScaleToRows(16);
    const auto rst = TableStatistics(rsc).ScaleToRows(16);
    const auto sel = std::make_shared<SelectionPlan>(
        std::make_shared<FullScanPlan>(*tbl, small_st), pred, small_st);
    const auto rscan = std::make_shared<FullScanPlan>(*rtbl, rst);
    const auto join = std::make_shared<ProductPlan>(
        rscan, std::vector<ColumnName>{ColumnName("r", "t_id")}, sel,
        std::vector<ColumnName>{ColumnName("t", "id")}, HashJoinMode::kInMemory,
        JoinKind::kInner);
    ASSIGN_OR_ASSERT_FAIL(PipelineGraph, g,
                          PipelineLowering::Lower(join, reader));
    bool found_t_with_filter = false;
    for (const auto& stage : g.stages) {
      const auto* src =
          dynamic_cast<const ParallelTableScanSource*>(stage.source.get());
      if (src != nullptr && src->TablePtr() != nullptr &&
          src->TablePtr()->GetSchema().Name() == "t") {
        found_t_with_filter = src->HasRowFilter();
      }
    }
    EXPECT_FALSE(found_t_with_filter);
  }
  ASSERT_SUCCESS(reader.Abort());
  {
    auto stx = db->BeginContext();
    ASSERT_SUCCESS(db->CompactTableToTlcs(stx, "r", false, true, false));
    ASSERT_SUCCESS(stx.PreCommit());
  }
  auto reader_para = db->BeginReadOnlyContext();
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, tbl_p,
                        reader_para.GetTable("t"));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, rtbl_p,
                        reader_para.GetTable("r"));
  ASSERT_NE(rtbl_p->GetBackingTlcsStore(), nullptr);
  ASSERT_TRUE(
      rtbl_p->GetBackingTlcsStore()->HasAuxSection(TlcsFile::kAuxTagParachute));
  {
    const auto small_st = TableStatistics(sc).ScaleToRows(16);
    const auto rst = TableStatistics(rsc).ScaleToRows(16);
    const auto sel = std::make_shared<SelectionPlan>(
        std::make_shared<FullScanPlan>(*tbl_p, small_st), pred, small_st);
    const auto rscan = std::make_shared<FullScanPlan>(*rtbl_p, rst);
    const auto join = std::make_shared<ProductPlan>(
        rscan, std::vector<ColumnName>{ColumnName("r", "t_id")}, sel,
        std::vector<ColumnName>{ColumnName("t", "id")}, HashJoinMode::kInMemory,
        JoinKind::kInner);
    ASSIGN_OR_ASSERT_FAIL(PipelineGraph, g,
                          PipelineLowering::Lower(join, reader_para));
    bool found_t_with_filter = false;
    for (const auto& stage : g.stages) {
      const auto* src =
          dynamic_cast<const ParallelTableScanSource*>(stage.source.get());
      if (src != nullptr && src->TablePtr() != nullptr &&
          src->TablePtr()->GetSchema().Name() == "t") {
        found_t_with_filter = src->HasRowFilter();
      }
    }
    EXPECT_TRUE(found_t_with_filter);
  }

  // 4a. Tiny 1-block TLCS table (16 rows < 1,024) stays on FilterOp so small
  //     ANALYZE'd tables keep explicit Selection nodes in EXPLAIN.
  ASSERT_SUCCESS(reader_para.Abort());
  {
    auto stx = db->BeginContext();
    ASSERT_SUCCESS(db->CompactTableToTlcs(stx, "t", false, true, false));
    ASSERT_SUCCESS(stx.PreCommit());
  }
  auto reader2 = db->BeginReadOnlyContext();
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, tlcs_tbl,
                        reader2.GetTable("t"));
  ASSERT_NE(tlcs_tbl->GetBackingTlcsStore(), nullptr);
  {
    const auto small_st = TableStatistics(sc).ScaleToRows(16);
    const auto plan = std::make_shared<SelectionPlan>(
        std::make_shared<FullScanPlan>(*tlcs_tbl, small_st), pred, small_st);
    ASSIGN_OR_ASSERT_FAIL(PipelineGraph, g,
                          PipelineLowering::Lower(plan, reader2));
    const auto* src = dynamic_cast<const ParallelTableScanSource*>(
        g.stages.back().source.get());
    ASSERT_NE(src, nullptr);
    EXPECT_FALSE(src->ExplainAsParallel());
    EXPECT_FALSE(src->HasRowFilter());
  }
  ASSERT_SUCCESS(reader2.Abort());

  // 4b. Multi-batch TLCS-backed table (1,200 rows >= 1,024, still < 8,192)
  //     pushes row filter even with stale low planner stats to unlock ZoneMap
  //     block pruning.
  {
    auto w = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, tw, w.GetTable("t"));
    for (int64_t i = 16; i < 1200; ++i) {
      ASSERT_SUCCESS(
          tw->Insert(w.txn_, Row({Value(i), Value(i % 4)})).GetStatus());
    }
    ASSERT_SUCCESS(w.PreCommit());
  }
  {
    auto stx = db->BeginContext();
    ASSERT_SUCCESS(db->CompactTableToTlcs(stx, "t", false, true, false));
    ASSERT_SUCCESS(stx.PreCommit());
  }
  auto reader3 = db->BeginReadOnlyContext();
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, tlcs_big,
                        reader3.GetTable("t"));
  ASSERT_NE(tlcs_big->GetBackingTlcsStore(), nullptr);
  {
    const auto stale_st = TableStatistics(sc).ScaleToRows(16);
    const auto plan = std::make_shared<SelectionPlan>(
        std::make_shared<FullScanPlan>(*tlcs_big, stale_st), pred, stale_st);
    ASSIGN_OR_ASSERT_FAIL(PipelineGraph, g,
                          PipelineLowering::Lower(plan, reader3));
    const auto* src = dynamic_cast<const ParallelTableScanSource*>(
        g.stages.back().source.get());
    ASSERT_NE(src, nullptr);
    EXPECT_FALSE(src->ExplainAsParallel());
    EXPECT_TRUE(src->HasRowFilter());
  }
  ASSERT_SUCCESS(reader3.Abort());
}

TEST(PipelineP3aTest, SingleWorkerTlcsRuntimeFilterCapsFullScanFallbackAt64K) {
  const std::string db_name = "tlcs_rf_cap_" + RandomString();
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create(db_name));
  const ScopeExit cleanup([&] { db->DeleteAll(); });
  const Schema small_sc("t_small", {Column("k", ValueType::kInt64),
                                    Column("v", ValueType::kInt64)});
  const Schema big_sc("t_big", {Column("k", ValueType::kInt64),
                                Column("v", ValueType::kInt64)});
  constexpr int64_t kSmallRows = 2000;
  constexpr int64_t kBigRows = 70000;
  {
    auto w = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, ts, db->CreateTable(w, small_sc));
    ASSIGN_OR_ASSERT_FAIL(Table, tb, db->CreateTable(w, big_sc));
    for (int64_t i = 0; i < kSmallRows; ++i) {
      ASSERT_SUCCESS(
          ts.Insert(w.txn_, Row({Value(i), Value(i * 3)})).GetStatus());
    }
    for (int64_t i = 0; i < kBigRows; ++i) {
      ASSERT_SUCCESS(
          tb.Insert(w.txn_, Row({Value(i), Value(i * 3)})).GetStatus());
    }
    ASSERT_SUCCESS(w.PreCommit());
  }
  {
    auto stx = db->BeginContext();
    ASSERT_SUCCESS(db->CompactTableToTlcs(stx, "t_small", false, true, false));
    ASSERT_SUCCESS(db->CompactTableToTlcs(stx, "t_big", false, true, false));
    ASSERT_SUCCESS(stx.PreCommit());
  }

  RuntimeFilterBuilder rf_builder;
  for (int64_t k = 100; k < 200; ++k) rf_builder.Observe(k);
  const auto rf = rf_builder.Build();
  ASSERT_NE(rf, nullptr);

  auto reader = db->BeginReadOnlyContext();
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, ts, reader.GetTable("t_small"));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, tb, reader.GetTable("t_big"));
  ASSERT_NE(ts->GetBackingTlcsStore(), nullptr);
  ASSERT_NE(tb->GetBackingTlcsStore(), nullptr);

  auto run_scan = [&](Table* tbl, const Schema& sc, std::string* explain_out) {
    ParallelTableScanSource scan(tbl, sc);
    EXPECT_TRUE(scan.AttachRuntimeFilter(rf, 0, ValueType::kInt64));
    PipelineContext ctx(&reader, QueryMemoryGrant{}, /*dop=*/1);
    EXPECT_SUCCESS(scan.OpenParallel(&ctx, 1));
    std::ostringstream oss;
    scan.DumpExplain(oss, 0);
    *explain_out = oss.str();
    size_t count = 0;
    int64_t sum = 0;
    DataChunk chunk;
    while (true) {
      auto more = TestNextChunkParallel(scan, &ctx, 0, &chunk, 1024);
      EXPECT_SUCCESS(more.GetStatus());
      if (!more.HasValue() || !more.Value()) break;
      for (size_t r = 0; r < chunk.Size(); ++r) {
        ++count;
        sum += chunk.RowAt(r)[1].AsInt64();
      }
    }
    return std::pair<size_t, int64_t>{count, sum};
  };

  std::string small_explain;
  std::string big_explain;
  const auto [small_cnt, small_sum] =
      run_scan(ts.get(), small_sc, &small_explain);
  const auto [big_cnt, big_sum] = run_scan(tb.get(), big_sc, &big_explain);

  EXPECT_NE(small_explain.find("0 morsels)"), std::string::npos)
      << small_explain;
  EXPECT_EQ(big_explain.find("0 morsels)"), std::string::npos) << big_explain;
  EXPECT_EQ(small_cnt, 100U);
  EXPECT_EQ(big_cnt, 100U);
  EXPECT_EQ(small_sum, big_sum);
  EXPECT_EQ(big_sum, 44850);
  ASSERT_SUCCESS(reader.Abort());
}

TEST(PipelineP3aTest, F1StarJoinChainFusesProbesOverL1U16Boundary) {
  const ScopedEnvVar sync_jit("TINYLAMB_JIT_SYNC", "1");
  // 4-way star + snowflake join: fact ⋈ d1(direct) ⋈ d2(flat16, snowflake key
  // from d1) ⋈ d3(semi/bitset), with a FilterOp on fact and BindOutputColumns,
  // verified in both 1T and 4T parallel modes.
  const std::string db_name = "p3a_star_chain_" + RandomString();
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create(db_name));
  const ScopeExit cleanup([&] { db->DeleteAll(); });
  auto tx = db->BeginContext();

  Schema fact_sc(
      "fact", {Column("k1", ValueType::kInt64), Column("k3", ValueType::kInt64),
               Column("amt", ValueType::kInt64)});
  Schema d1_sc(
      "d1", {Column("id1", ValueType::kInt64), Column("k2", ValueType::kInt64),
             Column("v1", ValueType::kInt64)});
  Schema d2_sc("d2", {Column("id2", ValueType::kInt64),
                      Column("v2", ValueType::kInt64)});
  Schema d3_sc("d3", {Column("id3", ValueType::kInt64)});

  ASSIGN_OR_ASSERT_FAIL(Table, fact_tbl, db->CreateTable(tx, fact_sc));
  ASSIGN_OR_ASSERT_FAIL(Table, d1_tbl, db->CreateTable(tx, d1_sc));
  ASSIGN_OR_ASSERT_FAIL(Table, d2_tbl, db->CreateTable(tx, d2_sc));
  ASSIGN_OR_ASSERT_FAIL(Table, d3_tbl, db->CreateTable(tx, d3_sc));

  // d1: dense unique keys [0..99] -> DirectArray; k2 = id1 * 100000 (sparse).
  for (int64_t i = 0; i < 100; ++i) {
    ASSERT_SUCCESS(
        d1_tbl.Insert(tx.txn_, Row({Value(i), Value(i * 100000), Value(i * 7)}))
            .GetStatus());
  }
  // d2: sparse unique keys (every even id1 * 100000) -> FlatAoS16.
  for (int64_t i = 0; i < 100; i += 2) {
    ASSERT_SUCCESS(
        d2_tbl.Insert(tx.txn_, Row({Value(i * 100000), Value(i * 11 + 3)}))
            .GetStatus());
  }
  // d3: dense existence keys [0..49] -> Bitset for Semi join.
  for (int64_t i = 0; i < 50; ++i) {
    ASSERT_SUCCESS(d3_tbl.Insert(tx.txn_, Row({Value(i)})).GetStatus());
  }
  // fact: 4000 rows including NULL keys and filtered rows (`amt >= 500`).
  int64_t expected_sum = 0;
  size_t expected_cnt = 0;
  for (int64_t r = 0; r < 4000; ++r) {
    const bool null_k1 = (r % 29 == 0);
    const bool null_k3 = (r % 31 == 0);
    const int64_t k1 = r % 120;
    const int64_t k3 = r % 80;
    const int64_t amt = r % 1000;
    ASSERT_SUCCESS(
        fact_tbl
            .Insert(tx.txn_, Row({null_k1 ? Value() : Value(k1),
                                  null_k3 ? Value() : Value(k3), Value(amt)}))
            .GetStatus());
    if (!null_k1 && !null_k3 && amt >= 500 && k1 < 100 && (k1 % 2 == 0) &&
        k3 < 50) {
      ++expected_cnt;
      expected_sum += amt + (k1 * 7) + (k1 * 11 + 3);
    }
  }
  ASSERT_SUCCESS(tx.PreCommit());

  auto run_star = [&](size_t workers) {
    auto rtx = db->BeginReadOnlyContext();
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, ft, rtx.GetTable("fact"));
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, t1, rtx.GetTable("d1"));
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, t2, rtx.GetTable("d2"));
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<Table>, t3, rtx.GetTable("d3"));

    PipelineContext ctx(&rtx, QueryMemoryGrant{}, workers);
    auto build_dim = [&](std::shared_ptr<Table> tbl, const Schema& sc,
                         OocHashJoinSpec spec) {
      auto jc = std::make_shared<OocHashJoinContext>(std::move(spec));
      OocHashBuildSink sink(jc);
      EXPECT_SUCCESS(sink.Init(&ctx, 1));
      ParallelTableScanSource scan(tbl.get(), sc);
      EXPECT_SUCCESS(scan.Open(&ctx));
      TileArena arena;
      TileView tile;
      while (true) {
        auto got = scan.NextTile(&ctx, arena, &tile, 1024);
        EXPECT_SUCCESS(got.GetStatus());
        if (!got.HasValue() || !got.Value()) break;
        EXPECT_SUCCESS(sink.ConsumeTile(&ctx, 0, tile));
        tile.Reset();
        arena.Reset();
      }
      EXPECT_SUCCESS(sink.Combine(&ctx));
      EXPECT_SUCCESS(sink.Finalize(&ctx).GetStatus());
      return jc;
    };

    const Schema s1(
        "s1",
        {Column("k1", ValueType::kInt64), Column("k3", ValueType::kInt64),
         Column("amt", ValueType::kInt64), Column("id1", ValueType::kInt64),
         Column("k2", ValueType::kInt64), Column("v1", ValueType::kInt64)});
    const Schema s2(
        "s2",
        {Column("k1", ValueType::kInt64), Column("k3", ValueType::kInt64),
         Column("amt", ValueType::kInt64), Column("id1", ValueType::kInt64),
         Column("k2", ValueType::kInt64), Column("v1", ValueType::kInt64),
         Column("id2", ValueType::kInt64), Column("v2", ValueType::kInt64)});

    OocHashJoinSpec spec1;
    spec1.kind = JoinKind::kInner;
    spec1.left_schema = fact_sc;
    spec1.right_schema = d1_sc;
    spec1.left_cols = {0};
    spec1.right_cols = {0};
    auto jc1 = build_dim(t1, d1_sc, spec1);

    OocHashJoinSpec spec2;
    spec2.kind = JoinKind::kInner;
    spec2.left_schema = s1;
    spec2.right_schema = d2_sc;
    spec2.left_cols = {4};  // snowflake key: d1.k2
    spec2.right_cols = {0};
    auto jc2 = build_dim(t2, d2_sc, spec2);

    OocHashJoinSpec spec3;
    spec3.kind = JoinKind::kSemi;
    spec3.left_schema = s2;
    spec3.right_schema = d3_sc;
    spec3.left_cols = {1};  // fact.k3
    spec3.right_cols = {0};
    auto jc3 = build_dim(t3, d3_sc, spec3);

    auto fact_src =
        std::make_shared<ParallelTableScanSource>(ft.get(), fact_sc);
    Expression pred = BinaryExpressionExp(
        ColumnValueExp("amt"), BinaryOperation::kGreaterThanEquals,
        ConstantValueExp(Value(int64_t{500})));
    auto filt = std::make_shared<FilterOp>(pred, fact_sc);

    auto probe1 = std::make_shared<OocAdaptiveHashProbeSource>(
        jc1, fact_src, std::vector<std::shared_ptr<PipelineOperator>>{filt},
        "Star1");
    auto probe2 = std::make_shared<OocAdaptiveHashProbeSource>(
        jc2, probe1, std::vector<std::shared_ptr<PipelineOperator>>{}, "Star2");
    auto probe3 = std::make_shared<OocAdaptiveHashProbeSource>(
        jc3, probe2, std::vector<std::shared_ptr<PipelineOperator>>{}, "Star3");

    // Output schema of probe3 (Semi): same as s2: [k1, k3, amt, id1, k2, v1,
    // id2, v2] (slots 2=amt, 5=v1, 7=v2).
    size_t got_cnt = 0;
    int64_t got_sum = 0;
    if (workers == 1) {
      EXPECT_SUCCESS(probe3->Open(&ctx));
      TileArena arena;
      TileView out;
      while (true) {
        auto more = probe3->NextTile(&ctx, arena, &out, 1024);
        EXPECT_SUCCESS(more.GetStatus());
        if (!more.HasValue() || !more.Value()) break;
        for (size_t r = 0; r < out.Size(); ++r) {
          const Row row = out.RowAt(r);
          ++got_cnt;
          got_sum += row[2].AsInt64() + row[5].AsInt64() + row[7].AsInt64();
        }
        out.Reset();
        arena.Reset();
      }
    } else {
      EXPECT_SUCCESS(probe3->OpenParallel(&ctx, workers));
      std::vector<size_t> wcnt(workers, 0);
      std::vector<int64_t> wsum(workers, 0);
      RunParallelTasks(workers, [&](size_t w) {
        TileArena arena;
        TileView out;
        while (true) {
          auto more = probe3->NextTileParallel(&ctx, w, arena, &out, 1024);
          EXPECT_SUCCESS(more.GetStatus());
          if (!more.HasValue() || !more.Value()) break;
          for (size_t r = 0; r < out.Size(); ++r) {
            const Row row = out.RowAt(r);
            ++wcnt[w];
            wsum[w] += row[2].AsInt64() + row[5].AsInt64() + row[7].AsInt64();
          }
          out.Reset();
          arena.Reset();
        }
      });
      for (size_t w = 0; w < workers; ++w) {
        got_cnt += wcnt[w];
        got_sum += wsum[w];
      }
    }

    EXPECT_EQ(got_cnt, expected_cnt) << "workers=" << workers;
    EXPECT_EQ(got_sum, expected_sum) << "workers=" << workers;
    std::ostringstream oss;
    probe3->DumpExplain(oss, 0);
    const std::string ex = oss.str();
    EXPECT_NE(ex.find("star_chain_fused_steps=3"), std::string::npos) << ex;
    EXPECT_EQ(ex.find("ht_probe_cpp_fallback_rows="), std::string::npos) << ex;
    if (JitInt64Kernels::Available()) {
      EXPECT_NE(ex.find("ht_probe_llvm_rows="), std::string::npos) << ex;
    }
    ASSERT_SUCCESS(rtx.Abort());
  };

  run_star(1);
  run_star(4);
}

TEST(PipelineP3aTest, C3EncodedTileFilterProjectAndDictSafetyRunInLlvm) {
  const ScopedEnvVar sync_jit("TINYLAMB_JIT_SYNC", "1");
  const ScopedEnvVar thresh("TINYLAMB_JIT_THRESHOLD_ROWS", "1");
  constexpr uint32_t kN = 256;
  const Schema sc(
      "enc",
      {Column("d_str", ValueType::kVarChar), Column("f_bp", ValueType::kInt64),
       Column("r_val", ValueType::kInt64), Column("c_k", ValueType::kInt64)});

  // Build an encoded TileView with kDict (u8 VARCHAR), kForBp (FastLanes 5b),
  // kRle (4 runs, run 2 NULL), and kConst (int64=7).
  std::vector<StringSlice> dict_strs;
  std::vector<std::string> owned_strs{"alpha", "beta", "gamma", "delta"};
  for (const auto& s : owned_strs) {
    dict_strs.push_back(StringSlice::MakeInline(s));
  }
  std::vector<uint8_t> codes(kN);
  std::vector<uint64_t> d_nulls((kN + 63) / 64, 0);
  std::vector<uint64_t> fl_deltas(1024, 0);
  for (uint32_t i = 0; i < kN; ++i) {
    codes[i] = static_cast<uint8_t>(i & 3U);
    if ((i % 17U) == 0U) d_nulls[i >> 6] |= (uint64_t{1} << (i & 63U));
    fl_deltas[i] = i % 31U;
  }
  std::vector<uint8_t> fl_packed(fastlanes::TileByteSize(5));
  fastlanes::PackTile1024U64(fl_deltas.data(), 5, fl_packed.data());
  std::vector<int64_t> rle_vals{10, 20, 0, 40};
  std::vector<uint32_t> rle_ends{64, 128, 192, 256};
  const uint64_t rle_null_bm = uint64_t{1} << 2U;
  std::vector<uint64_t> rle_row_nulls((kN + 63) / 64, 0);
  rle_row_nulls[2] = ~uint64_t{0};  // rows [128, 192)
  const int64_t const_seven = 7;

  TileColumnView c_dict;
  c_dict.data = codes.data();
  c_dict.null_bm = d_nulls.data();
  c_dict.phys_rows = kN;
  c_dict.null_count = 16;  // 0, 17, ..., 255
  c_dict.logical_type = ValueType::kVarChar;
  c_dict.phys_type = PhysType::FromLogical(ValueType::kVarChar);
  c_dict.encoding = TileEncoding::kDict;
  c_dict.repr = ReprFacts{.alignment = 1};
  c_dict.meta.dict.values = dict_strs.data();
  c_dict.meta.dict.dict_size = 4;
  c_dict.meta.dict.code_bytes = 1;
  c_dict.meta.dict.dict_id = 42;
  c_dict.meta.dict.gen = 1;

  TileColumnView c_for;
  c_for.data = fl_packed.data();
  c_for.phys_rows = kN;
  c_for.logical_type = ValueType::kInt64;
  c_for.phys_type = PhysType::FromLogical(ValueType::kInt64);
  c_for.encoding = TileEncoding::kForBp;
  c_for.repr = ReprFacts{.alignment = 1};
  c_for.meta.for_bp.base = 100;
  c_for.meta.for_bp.stride = 10;
  c_for.meta.for_bp.bit_width = 5;
  c_for.meta.for_bp.fastlanes = true;
  c_for.meta.for_bp.first_row = 0;
  c_for.meta.for_bp.packed_bytes = fl_packed.size();

  TileColumnView c_rle;
  c_rle.data = rle_vals.data();
  c_rle.null_bm = rle_row_nulls.data();
  c_rle.phys_rows = kN;
  c_rle.null_count = 64;
  c_rle.logical_type = ValueType::kInt64;
  c_rle.phys_type = PhysType::FromLogical(ValueType::kInt64);
  c_rle.encoding = TileEncoding::kRle;
  c_rle.repr = ReprFacts{.alignment = alignof(int64_t)};
  c_rle.meta.rle.run_ends = rle_ends.data();
  c_rle.meta.rle.run_null_bm = &rle_null_bm;
  c_rle.meta.rle.run_count = 4;

  TileColumnView c_const;
  c_const.data = &const_seven;
  c_const.phys_rows = kN;
  c_const.logical_type = ValueType::kInt64;
  c_const.phys_type = PhysType::FromLogical(ValueType::kInt64);
  c_const.encoding = TileEncoding::kConst;
  c_const.repr = ReprFacts{.alignment = alignof(int64_t)};

  TileView tile;
  tile.SetColumns(kN, {c_dict, c_for, c_rle, c_const});
  ASSERT_TRUE(tile.Valid());

  // 1. Single-kDict VARCHAR equality filter (`d_str = 'beta'`) via LLVM u8 LUT.
  {
    PipelineContext ctx(nullptr, QueryMemoryGrant{}, 1);
    Expression p =
        BinaryExpressionExp(ColumnValueExp("d_str"), BinaryOperation::kEquals,
                            ConstantValueExp(Value("beta")));
    const auto fstage = LambFilterStage::Match(p, sc);
    ASSERT_TRUE(fstage.has_value());
    FilterOp fop(p, sc, fstage);
    ASSERT_SUCCESS(fop.Open(&ctx));
    TileArena out_arena;
    TileView out;
    bool exhausted = false;
    ASSERT_SUCCESS(fop.ProcessTile(&ctx, tile, out_arena, &out, &exhausted));
    std::vector<int64_t> got, exp;
    for (uint32_t i = 0; i < kN; ++i) {
      if ((i % 17U) != 0U && (i & 3U) == 1U) {
        exp.push_back(static_cast<int64_t>(100 + (i % 31U) * 10));
      }
    }
    for (size_t r = 0; r < out.Size(); ++r) {
      got.push_back(out.RowAt(r)[1].AsInt64());
    }
    EXPECT_EQ(got, exp);
    if (JitInt64Kernels::Available()) {
      EXPECT_GT(ctx.lamb_encoded_jit_batches.load(), 0U);
      EXPECT_GT(ctx.lamb_select_jit_batches.load(), 0U);
    }
  }

  // 2. NULL-accepting predicate (`d_str IS NULL`) MUST NOT lose NULL rows!
  {
    PipelineContext ctx(nullptr, QueryMemoryGrant{}, 1);
    Expression p =
        UnaryExpressionExp(ColumnValueExp("d_str"), UnaryOperation::kIsNull);
    const auto fstage = LambFilterStage::Match(p, sc);
    ASSERT_TRUE(fstage.has_value());
    FilterOp fop(p, sc, fstage);
    ASSERT_SUCCESS(fop.Open(&ctx));
    TileArena out_arena;
    TileView out;
    bool exhausted = false;
    ASSERT_SUCCESS(fop.ProcessTile(&ctx, tile, out_arena, &out, &exhausted));
    EXPECT_EQ(out.Size(), 16U);
    for (size_t r = 0; r < out.Size(); ++r) {
      EXPECT_TRUE(out.RowAt(r)[0].IsNull());
    }
  }

  // 3. Multi-encoded filter (`f_bp >= 200 AND r_val >= 20 AND c_k = 7`) via
  //    JitEncodedStage (FastLanes ForBp + RLE + Const).
  {
    PipelineContext ctx(nullptr, QueryMemoryGrant{}, 1);
    Expression p = BinaryExpressionExp(
        BinaryExpressionExp(
            BinaryExpressionExp(ColumnValueExp("f_bp"),
                                BinaryOperation::kGreaterThanEquals,
                                ConstantValueExp(Value(int64_t{200}))),
            BinaryOperation::kAnd,
            BinaryExpressionExp(ColumnValueExp("r_val"),
                                BinaryOperation::kGreaterThanEquals,
                                ConstantValueExp(Value(int64_t{20})))),
        BinaryOperation::kAnd,
        BinaryExpressionExp(ColumnValueExp("c_k"), BinaryOperation::kEquals,
                            ConstantValueExp(Value(int64_t{7}))));
    const auto fstage = LambFilterStage::Match(p, sc);
    ASSERT_TRUE(fstage.has_value());
    FilterOp fop(p, sc, fstage);
    ASSERT_SUCCESS(fop.Open(&ctx));
    TileArena out_arena;
    TileView out;
    bool exhausted = false;
    ASSERT_SUCCESS(fop.ProcessTile(&ctx, tile, out_arena, &out, &exhausted));
    size_t exp_n = 0;
    for (uint32_t i = 0; i < kN; ++i) {
      const int64_t fb = static_cast<int64_t>(100 + (i % 31U) * 10);
      const bool r_null = (i >= 128 && i < 192);
      const int64_t rv = i < 64 ? 10 : (i < 128 ? 20 : 40);
      if (fb >= 200 && !r_null && rv >= 20) ++exp_n;
    }
    EXPECT_EQ(out.Size(), exp_n);
    if (JitInt64Kernels::Available()) {
      EXPECT_GT(ctx.lamb_encoded_jit_batches.load(), 0U);
      EXPECT_GT(ctx.lamb_select_jit_batches.load(), 0U);
    }
  }

  // 4. Encoded ProjectOp (`f_bp + r_val + c_k`) via JitEncodedStage.
  {
    PipelineContext ctx(nullptr, QueryMemoryGrant{}, 1);
    Expression expr = BinaryExpressionExp(
        BinaryExpressionExp(ColumnValueExp("f_bp"), BinaryOperation::kAdd,
                            ColumnValueExp("r_val")),
        BinaryOperation::kAdd, ColumnValueExp("c_k"));
    const auto pitem = LambProjectionStage::Match(0, expr, sc);
    ASSERT_TRUE(pitem.has_value());
    auto pstage = std::make_shared<LambProjectionStage>();
    pstage->items = {*pitem};
    pstage->stage_program = pstage->BuildStageProgram(nullptr);
    ProjectOp pop({NamedExpression("sum_v", expr)}, sc, pstage);
    ASSERT_SUCCESS(pop.Open(&ctx));
    TileArena out_arena;
    TileView out;
    bool exhausted = false;
    ASSERT_SUCCESS(pop.ProcessTile(&ctx, tile, out_arena, &out, &exhausted));
    ASSERT_EQ(out.Size(), kN);
    for (uint32_t i = 0; i < kN; ++i) {
      const Row r = out.RowAt(i);
      if (i >= 128 && i < 192) {
        EXPECT_TRUE(r[0].IsNull()) << "row=" << i;
      } else {
        const int64_t fb = static_cast<int64_t>(100 + (i % 31U) * 10);
        const int64_t rv = i < 64 ? 10 : (i < 128 ? 20 : 40);
        EXPECT_EQ(r[0].AsInt64(), fb + rv + 7) << "row=" << i;
      }
    }
    if (JitInt64Kernels::Available()) {
      EXPECT_GT(ctx.lamb_project_jit_batches.load(), 0U);
      EXPECT_GT(ctx.lamb_encoded_jit_batches.load(), 0U);
    }
  }
}

TEST(PipelineP3aTest, C3EncodedMixedInt64DoubleCaseProjectParity) {
  const ScopedEnvVar sync_jit("TINYLAMB_JIT_SYNC", "1");
  const ScopedEnvVar thresh("TINYLAMB_JIT_THRESHOLD_ROWS", "1");
  const Schema sc("t", {Column("cond", ValueType::kInt64),
                        Column("d_arm", ValueType::kDouble)});

  TileArena in_arena;
  constexpr uint32_t kN = 5;
  ASSIGN_OR_ASSERT_FAIL(
      TileColumnWriter, cw,
      TileColumnWriter::BeginFlat(in_arena, ValueType::kInt64,
                                  PhysType::FromLogical(ValueType::kInt64), kN,
                                  /*may_have_nulls=*/false));
  int64_t* cdata = cw.DataAs<int64_t>();
  cdata[0] = 1;
  cdata[1] = 1;
  cdata[2] = 0;
  cdata[3] = 1;
  cdata[4] = 1;
  TileColumnView cond_col = cw.Commit(kN, 0);
  ASSIGN_OR_ASSERT_FAIL(
      TileColumnView, d_null_const,
      TileColumnView::MakeConstNull(ValueType::kDouble,
                                    PhysType::FromLogical(ValueType::kDouble),
                                    kN, in_arena));

  TileView tile;
  tile.SetColumns(kN, {cond_col, d_null_const});

  // CASE WHEN cond > 0 THEN 1 (INT64) ELSE d_arm (DOUBLE const-NULL) END
  const Expression expr = CaseExpressionExp(
      {{BinaryExpressionExp(ColumnValueExp("cond"),
                            BinaryOperation::kGreaterThan,
                            ConstantValueExp(Value(int64_t{0}))),
        ConstantValueExp(Value(int64_t{1}))}},
      ColumnValueExp("d_arm"));
  const auto pitem = LambProjectionStage::Match(0, expr, sc);
  ASSERT_TRUE(pitem.has_value());
  auto pstage = std::make_shared<LambProjectionStage>();
  pstage->items = {*pitem};
  pstage->stage_program = pstage->BuildStageProgram(nullptr);

  PipelineContext ctx(nullptr, QueryMemoryGrant{}, 1);
  ProjectOp pop({NamedExpression("v", expr)}, sc, pstage);
  ASSERT_SUCCESS(pop.Open(&ctx));
  TileArena out_arena;
  TileView out;
  bool exhausted = false;
  ASSERT_SUCCESS(pop.ProcessTile(&ctx, tile, out_arena, &out, &exhausted));
  ASSERT_EQ(out.Size(), kN);
  for (uint32_t i = 0; i < kN; ++i) {
    const Row r = out.RowAt(i);
    if (i == 2) {
      EXPECT_TRUE(r[0].IsNull()) << "row=" << i;
    } else {
      ASSERT_EQ(r[0].type, ValueType::kDouble) << "row=" << i;
      EXPECT_DOUBLE_EQ(r[0].AsDouble(), 1.0) << "row=" << i;
    }
  }
  if (JitInt64Kernels::Available()) {
    EXPECT_GT(ctx.lamb_encoded_jit_batches.load(), 0U);
  }
}

TEST(PipelineP3aTest,
     FastStarStepSmallBuildCountsNullVsNonNullDynamicFilterRejections) {
  for (const char* disable_jit : {"0", "1"}) {
    SCOPED_TRACE(disable_jit);
    const ScopedEnvVar jit_env("TINYLAMB_DISABLE_STAGE_JIT", disable_jit);
    const ScopedEnvVar sync_env("TINYLAMB_JIT_SYNC", "1");
    ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                          Database::Create("df_null_rej_" + RandomString()));
    const ScopeExit cleanup([&] { db->DeleteAll(); });
    SqlEngine eng(*db);
    {
      TransactionContext tx = db->BeginContext();
      for (const char* stmt : {
               "CREATE TABLE small_dim (k INT64, v INT64)",
               "CREATE TABLE probe_t (id INT64, fk INT64)",
               "INSERT INTO small_dim VALUES (10, 1), (20, 2), (30, 3)",
               "INSERT INTO probe_t VALUES "
               "(1, 10), (2, NULL), (3, 99), (4, 20), (5, 88), (6, NULL)",
               "ANALYZE small_dim",
               "ANALYZE probe_t",
           }) {
        auto r = eng.Execute(tx, stmt);
        ASSERT_TRUE(r.HasValue()) << stmt << ": " << eng.LastError();
        r.Value().Drain();
      }
      ASSERT_SUCCESS(tx.PreCommit());
    }
    TransactionContext rtx = db->BeginReadOnlyContext();
    auto explain_res =
        eng.Execute(rtx,
                    "EXPLAIN ANALYZE SELECT p.id, d.v FROM probe_t p "
                    "JOIN small_dim d ON p.fk = d.k");
    ASSERT_TRUE(explain_res.HasValue()) << eng.LastError();
    const std::vector<Row> rows = explain_res.Value().Collect();
    std::string dump;
    for (const Row& r : rows) {
      if (!r.values_.empty()) dump += r[0].AsString() + "\n";
    }
    EXPECT_NE(dump.find("HashJoin actual_build_rows=3 actual_probe_rows=6"),
              std::string::npos)
        << dump;
    EXPECT_NE(dump.find("RuntimeFilter type=exact_set keys=3"),
              std::string::npos)
        << dump;
    EXPECT_NE(dump.find("probe_rows_rejected=4"), std::string::npos) << dump;
    EXPECT_NE(dump.find("probe_rows_null_rejected=2"), std::string::npos)
        << dump;
    if (JitInt64Kernels::Available() && std::string_view(disable_jit) == "0") {
      EXPECT_NE(dump.find("ht_probe_llvm_rows=6"), std::string::npos) << dump;
    }
  }
}

TEST(PipelineP3aTest, C10AndC12CountersAndRulesFiredTelemetry) {
  if (!StageEvalEnabled()) GTEST_SKIP();
  constexpr uint32_t kN = 128;
  const Schema sc(
      "t", {Column("r", ValueType::kInt64), Column("c", ValueType::kInt64)});
  const std::array<int64_t, 4> rle_vals{10, 20, 30, 40};
  const std::array<uint32_t, 4> rle_ends{32, 64, 96, 128};
  const uint64_t rle_null_bm = uint64_t{1} << 2;  // run 2 [64..96) is NULL
  const std::array<uint64_t, 2> row_nulls{0ULL, 0x00000000FFFFFFFFULL};
  const int64_t const_k = 5;

  TileColumnView c_rle;
  c_rle.data = rle_vals.data();
  c_rle.null_bm = row_nulls.data();
  c_rle.phys_rows = kN;
  c_rle.null_count = 32;
  c_rle.logical_type = ValueType::kInt64;
  c_rle.phys_type = PhysType::FromLogical(ValueType::kInt64);
  c_rle.encoding = TileEncoding::kRle;
  c_rle.repr = ReprFacts{.alignment = alignof(int64_t)};
  c_rle.meta.rle.run_ends = rle_ends.data();
  c_rle.meta.rle.run_null_bm = &rle_null_bm;
  c_rle.meta.rle.run_count = 4;

  TileColumnView c_const;
  c_const.data = &const_k;
  c_const.phys_rows = kN;
  c_const.logical_type = ValueType::kInt64;
  c_const.phys_type = PhysType::FromLogical(ValueType::kInt64);
  c_const.encoding = TileEncoding::kConst;
  c_const.repr = ReprFacts{.alignment = alignof(int64_t)};

  TileView tile;
  tile.SetColumns(kN, {c_rle, c_const});
  ASSERT_TRUE(tile.Valid());

  class OneTileSource final : public PipelineSource {
   public:
    explicit OneTileSource(TileView t) : tile_(std::move(t)) {}
    Status Open(PipelineContext*) override {
      sent_ = false;
      return Status::kSuccess;
    }
    StatusOr<bool> NextTile(PipelineContext*, TileArena&, TileView* out,
                            size_t) override {
      if (sent_) return false;
      sent_ = true;
      *out = tile_;
      return true;
    }
    [[nodiscard]] std::string Describe() const override { return "OneTile"; }

   private:
    TileView tile_;
    bool sent_{false};
  };

  const Expression pred = BinaryExpressionExp(
      ColumnValueExp("r"), BinaryOperation::kGreaterThan,
      BinaryExpressionExp(ColumnValueExp("c"), BinaryOperation::kAdd,
                          ConstantValueExp(Value(int64_t{10}))));
  const auto fstage = LambFilterStage::Match(pred, sc);
  ASSERT_TRUE(fstage.has_value());
  PipelineGraph g;
  PipelineStage stage;
  stage.name = "C10C12";
  stage.source = std::make_shared<OneTileSource>(tile);
  stage.operators.push_back(std::make_shared<FilterOp>(pred, sc, fstage));
  stage.operators.push_back(std::make_shared<ProjectOp>(
      std::vector<NamedExpression>{NamedExpression("r", ColumnValueExp("r")),
                                   NamedExpression("c", ColumnValueExp("c"))},
      sc));
  g.stages.push_back(std::move(stage));
  PipelineExecutor exec(nullptr, std::move(g));
  std::vector<Row> got;
  DataChunk chunk;
  while (exec.NextBatch(&chunk, 1024) > 0) {
    for (size_t i = 0; i < chunk.Size(); ++i) got.push_back(chunk.RowAt(i));
  }
  ASSERT_SUCCESS(exec.GetStatus());

  EXPECT_EQ(got.size(), 64U);  // runs 1 (20) and 3 (40); run 2 is NULL
  const auto m = exec.Metrics();
  EXPECT_EQ(m.c10_run_aligned_batches, 1U);
  EXPECT_EQ(m.c10_run_aligned_runs, 4U);
  EXPECT_GE(m.c12_encoded_transfer_cols, 2U);
  const std::string exp = exec.ExplainPipeline();
  EXPECT_NE(exp.find("c10_run_aligned_batches=1/4"), std::string::npos) << exp;
  EXPECT_NE(exp.find("c12_encoded_transfer_cols="), std::string::npos) << exp;
  EXPECT_NE(exp.find("Rules fired: lamb:C10=1,lamb:C12="), std::string::npos)
      << exp;

  // Flat columns must not inflate C10 or C12 counters.
  DataChunk flat_dc(sc, kN);
  for (uint32_t i = 0; i < kN; ++i) {
    flat_dc.Append(Row({Value(int64_t{i}), Value(int64_t{5})}));
  }
  PipelineGraph fg;
  PipelineStage fstg;
  fstg.name = "Flat";
  fstg.source = MakeTestTileSource({flat_dc});
  fstg.operators.push_back(std::make_shared<FilterOp>(pred, sc, fstage));
  fg.stages.push_back(std::move(fstg));
  PipelineExecutor fexec(nullptr, std::move(fg));
  while (fexec.NextBatch(&chunk, 1024) > 0) {
  }
  ASSERT_SUCCESS(fexec.GetStatus());
  EXPECT_EQ(fexec.Metrics().c10_run_aligned_batches, 0U);
  EXPECT_EQ(fexec.Metrics().c12_encoded_transfer_cols, 0U);
  EXPECT_EQ(fexec.ExplainPipeline().find("lamb:C10"), std::string::npos);
  EXPECT_EQ(fexec.ExplainPipeline().find("lamb:C12"), std::string::npos);
}

TEST(PipelineP3aTest, R13R14R15ZeroCopyFilterWord64MarkStrictErrorAndCounters) {
  const Schema sc(
      "t", {Column("k", ValueType::kInt64), Column("v", ValueType::kInt64)});

  // 1. R14 dedup counter + R15 zero-copy Semi domain.filter (partial match
  // emits a selection-carrying TileView with zero column copies / conversions).
  {
    OocHashJoinSpec spec;
    spec.kind = JoinKind::kSemi;
    spec.left_schema = spec.right_schema = sc;
    spec.left_cols = spec.right_cols = {0};
    auto jc = std::make_shared<OocHashJoinContext>(std::move(spec));
    PipelineContext ctx(nullptr, QueryMemoryGrant{}, 1);
    OocHashBuildSink build(jc, "R14Build");
    ASSERT_SUCCESS(build.Init(&ctx, 1));
    DataChunk bc(sc, 100);
    for (int64_t i = 0; i < 100; ++i) {
      bc.Append(Row({Value(int64_t{(i % 5) * 20}), Value(i)}));
    }
    ASSERT_SUCCESS(TestConsumeChunk(build, &ctx, 0, bc));
    ASSERT_SUCCESS(build.Combine(&ctx));
    ASSERT_SUCCESS(build.Finalize(&ctx).GetStatus());
    EXPECT_TRUE(jc->HasUniqueBuildKeys());
    EXPECT_EQ(ctx.r14_dedup_dropped_rows.load(), 95U);

    DataChunk pc(sc, 100);
    for (int64_t i = 0; i < 100; ++i) {
      pc.Append(Row({Value(i), Value(i * 10)}));
    }
    OocAdaptiveHashProbeSource probe(jc, MakeTestTileSource({pc}), {},
                                     "R15Semi");
    ASSERT_SUCCESS(probe.Open(&ctx));
    TileArena wire = MakePipelineWireArena();
    TileView out;
    size_t total_rows = 0;
    bool saw_selection = false;
    while (true) {
      wire.Reset();
      ASSIGN_OR_ASSERT_FAIL(bool, more, probe.NextTile(&ctx, wire, &out, 1024));
      if (!more) break;
      total_rows += out.Size();
      saw_selection |= out.HasSelection();
      for (uint32_t r = 0; r < out.Size(); ++r) {
        EXPECT_EQ(out.RowAt(r)[0].AsInt64() % 20, 0);
      }
    }
    EXPECT_EQ(total_rows, 5U);
    EXPECT_TRUE(saw_selection);
    EXPECT_GE(ctx.r15_existence_filter_batches.load(), 1U);
  }

  // 2. R15 Word64-batched 3VL Mark across > 64 rows (partial tail word) + R13
  // singleton bypass counter (1 distinct non-NULL key + 1 NULL key).
  {
    OocHashJoinSpec spec;
    spec.kind = JoinKind::kMark;
    spec.mark_null_aware = true;
    spec.left_schema = spec.right_schema = sc;
    spec.left_cols = spec.right_cols = {0};
    auto jc = std::make_shared<OocHashJoinContext>(std::move(spec));
    PipelineContext ctx(nullptr, QueryMemoryGrant{}, 1);
    OocHashBuildSink build(jc, "R15MarkBuild");
    ASSERT_SUCCESS(build.Init(&ctx, 1));
    DataChunk bc(sc, 2);
    bc.Append(Row({Value(int64_t{42}), Value(int64_t{1})}));
    bc.Append(Row({Value(), Value(int64_t{2})}));
    ASSERT_SUCCESS(TestConsumeChunk(build, &ctx, 0, bc));
    ASSERT_SUCCESS(build.Combine(&ctx));
    ASSERT_SUCCESS(build.Finalize(&ctx).GetStatus());
    EXPECT_TRUE(jc->hash_index.ViewSingletonInt64().has_value());

    DataChunk pc(sc, 135);  // 2 full Word64s + 7-row tail word
    for (int64_t i = 0; i < 135; ++i) {
      pc.Append(
          Row({i % 30 == 0 ? Value() : Value(i == 42 || i == 130 ? 42 : i),
               Value(i)}));
    }
    OocAdaptiveHashProbeSource probe(jc, MakeTestTileSource({pc}), {},
                                     "R15Mark");
    ASSERT_SUCCESS(probe.Open(&ctx));
    TileArena wire = MakePipelineWireArena();
    TileView out;
    size_t matches = 0, nulls = 0, total = 0;
    while (true) {
      wire.Reset();
      ASSIGN_OR_ASSERT_FAIL(bool, more, probe.NextTile(&ctx, wire, &out, 1024));
      if (!more) break;
      for (uint32_t r = 0; r < out.Size(); ++r) {
        const Row row = out.RowAt(r);
        const int64_t idx = row[1].AsInt64();
        ++total;
        if (idx == 42 || idx == 130) {
          ASSERT_FALSE(row[2].IsNull()) << idx;
          EXPECT_EQ(row[2].AsInt64(), 1);
          ++matches;
        } else {
          EXPECT_TRUE(row[2].IsNull()) << idx;
          ++nulls;
        }
      }
    }
    EXPECT_EQ(total, 135U);
    EXPECT_EQ(matches, 2U);
    EXPECT_EQ(nulls, 133U);
    EXPECT_GE(ctx.r15_mark_mask_batches.load(), 1U);
    EXPECT_GE(ctx.r13_singleton_batches.load(), 1U);
  }

  // 3. R13 empty-build counter and Strict probe-side error preservation.
  {
    OocHashJoinSpec spec;
    spec.kind = JoinKind::kInner;
    spec.left_schema = spec.right_schema = sc;
    spec.left_cols = spec.right_cols = {0};
    auto jc = std::make_shared<OocHashJoinContext>(spec);
    PipelineContext ctx(nullptr, QueryMemoryGrant{}, 1);
    OocHashBuildSink build(jc, "R13EmptyBuild");
    ASSERT_SUCCESS(build.Init(&ctx, 1));
    ASSERT_SUCCESS(build.Combine(&ctx));
    ASSERT_SUCCESS(build.Finalize(&ctx).GetStatus());
    DataChunk pc(sc, 2);
    pc.Append(Row({Value(int64_t{1}), Value(int64_t{0})}));
    pc.Append(Row({Value(int64_t{2}), Value(int64_t{5})}));

    OocAdaptiveHashProbeSource safe_probe(jc, MakeTestTileSource({pc}), {},
                                          "R13Safe");
    ASSERT_SUCCESS(safe_probe.Open(&ctx));
    EXPECT_EQ(ctx.r13_empty_bypasses.load(), 1U);
    EXPECT_FALSE(jc->probe_opened);

    auto jc_err = std::make_shared<OocHashJoinContext>(std::move(spec));
    OocHashBuildSink build_err(jc_err, "R13ErrBuild");
    ASSERT_SUCCESS(build_err.Init(&ctx, 1));
    ASSERT_SUCCESS(build_err.Combine(&ctx));
    ASSERT_SUCCESS(build_err.Finalize(&ctx).GetStatus());
    const Expression div_zero = BinaryExpressionExp(
        BinaryExpressionExp(ConstantValueExp(Value(int64_t{10})),
                            BinaryOperation::kDivide, ColumnValueExp("v")),
        BinaryOperation::kGreaterThan, ConstantValueExp(Value(int64_t{0})));
    std::vector<std::shared_ptr<PipelineOperator>> ops;
    ops.push_back(std::make_shared<FilterOp>(div_zero, sc));
    OocAdaptiveHashProbeSource err_probe(jc_err, MakeTestTileSource({pc}),
                                         std::move(ops), "R13Err");
    ASSERT_SUCCESS(err_probe.Open(&ctx));
    EXPECT_TRUE(jc_err->probe_opened);
    TileArena wire = MakePipelineWireArena();
    TileView out;
    const auto st = err_probe.NextTile(&ctx, wire, &out, 1024);
    EXPECT_FALSE(st.HasValue());
  }
}

TEST(PipelineP3aTest, S9TwoLevelShortCircuit3VlAndErrorOrder) {
  const Schema sc(
      "t", {Column("k", ValueType::kInt64), Column("v", ValueType::kInt64),
            Column("id", ValueType::kInt64)});
  using enum BinaryOperation;
  const Expression lhs =
      BinaryExpressionExp(ColumnValueExp("k"), kGreaterThan,
                          ConstantValueExp(Value(int64_t{1000})));
  const Expression rhs = BinaryExpressionExp(
      BinaryExpressionExp(ConstantValueExp(Value(int64_t{10})), kDivide,
                          ColumnValueExp("v")),
      kGreaterThan, ConstantValueExp(Value(int64_t{1})));
  const Expression and_pred = BinaryExpressionExp(lhs, kAnd, rhs);
  const Expression or_pred = BinaryExpressionExp(lhs, kOr, rhs);

  constexpr uint32_t kN = 192;  // 3 full Word64s
  {
    DataChunk dc(sc, kN);
    for (uint32_t i = 0; i < kN; ++i) {
      if (i == 70) {
        dc.Append(Row({Value(int64_t{2000}), Value(int64_t{2}),
                       Value(static_cast<int64_t>(i))}));
      } else if (i == 71) {
        dc.Append(Row({Value(int64_t{2000}), Value(int64_t{20}),
                       Value(static_cast<int64_t>(i))}));
      } else if (i == 72) {
        dc.Append(
            Row({Value(), Value(int64_t{2}), Value(static_cast<int64_t>(i))}));
      } else {
        dc.Append(Row({Value(int64_t{0}), Value(int64_t{0}),
                       Value(static_cast<int64_t>(i))}));
      }
    }
    auto src = MakeTestTileSource({dc});
    PipelineContext ctx(nullptr, QueryMemoryGrant{}, 1);
    ASSERT_SUCCESS(src->Open(&ctx));
    TileArena in_arena = MakePipelineWireArena();
    TileArena out_arena = MakePipelineWireArena();
    TileView in_tile, out_tile;
    ASSIGN_OR_ASSERT_FAIL(bool, got,
                          src->NextTile(&ctx, in_arena, &in_tile, kN));
    ASSERT_TRUE(got);

    FilterOp fop(and_pred, sc);
    ASSERT_SUCCESS(fop.Open(&ctx));
    bool exhausted = false;
    ASSERT_SUCCESS(
        fop.ProcessTile(&ctx, in_tile, out_arena, &out_tile, &exhausted));

    ASSERT_EQ(out_tile.Size(), 1U);
    EXPECT_EQ(out_tile.RowAt(0)[2].AsInt64(), 70);
    EXPECT_EQ(ctx.s9_short_circuit_batches.load(), 1U);
    EXPECT_EQ(ctx.s9_short_circuit_words_skipped.load(), 2U);
  }

  {
    DataChunk dc(sc, kN);
    for (uint32_t i = 0; i < kN; ++i) {
      if (i == 128) {
        dc.Append(Row({Value(int64_t{0}), Value(int64_t{2}),
                       Value(static_cast<int64_t>(i))}));
      } else if (i == 129) {
        dc.Append(Row({Value(int64_t{0}), Value(int64_t{20}),
                       Value(static_cast<int64_t>(i))}));
      } else if (i == 130) {
        dc.Append(
            Row({Value(), Value(int64_t{2}), Value(static_cast<int64_t>(i))}));
      } else if (i == 131) {
        dc.Append(
            Row({Value(), Value(int64_t{20}), Value(static_cast<int64_t>(i))}));
      } else {
        dc.Append(Row({Value(int64_t{2000}), Value(int64_t{0}),
                       Value(static_cast<int64_t>(i))}));
      }
    }
    auto src = MakeTestTileSource({dc});
    PipelineContext ctx(nullptr, QueryMemoryGrant{}, 1);
    ASSERT_SUCCESS(src->Open(&ctx));
    TileArena in_arena = MakePipelineWireArena();
    TileArena out_arena = MakePipelineWireArena();
    TileView in_tile, out_tile;
    ASSIGN_OR_ASSERT_FAIL(bool, got,
                          src->NextTile(&ctx, in_arena, &in_tile, kN));
    ASSERT_TRUE(got);

    FilterOp fop(or_pred, sc);
    ASSERT_SUCCESS(fop.Open(&ctx));
    bool exhausted = false;
    ASSERT_SUCCESS(
        fop.ProcessTile(&ctx, in_tile, out_arena, &out_tile, &exhausted));

    EXPECT_EQ(out_tile.Size(), kN - 2U);
    EXPECT_EQ(ctx.s9_short_circuit_batches.load(), 1U);
    EXPECT_EQ(ctx.s9_short_circuit_words_skipped.load(), 2U);
  }

  // Active RHS division-by-zero propagates, and NULL-LHS parity matches AST.
  for (const Value& lhs_k : {Value(int64_t{2000}), Value()}) {
    DataChunk dc(sc, 1);
    dc.Append(Row({lhs_k, Value(int64_t{0}), Value(int64_t{0})}));
    const auto ast_res = and_pred->TryEvaluate(dc.RowAt(0), sc);
    auto src = MakeTestTileSource({dc});
    PipelineContext ctx(nullptr, QueryMemoryGrant{}, 1);
    ASSERT_SUCCESS(src->Open(&ctx));
    TileArena in_arena = MakePipelineWireArena();
    TileArena out_arena = MakePipelineWireArena();
    TileView in_tile, out_tile;
    ASSIGN_OR_ASSERT_FAIL(bool, got,
                          src->NextTile(&ctx, in_arena, &in_tile, 1));
    ASSERT_TRUE(got);

    FilterOp fop(and_pred, sc);
    ASSERT_SUCCESS(fop.Open(&ctx));
    bool exhausted = false;
    const Status st =
        fop.ProcessTile(&ctx, in_tile, out_arena, &out_tile, &exhausted);

    EXPECT_EQ(st.ok(), ast_res.HasValue()) << "lhs_null=" << lhs_k.IsNull();
    if (!lhs_k.IsNull()) EXPECT_FALSE(st.ok());
  }
}

TEST(PipelineP3aTest, S10AdaptivePredClusterOrderAndReprSwitch) {
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create("p3a_s10_adapt_" + RandomString()));
  const ScopeExit cleanup([&] { db->DeleteAll(); });
  const Schema sc(
      "t", {Column("a", ValueType::kInt64), Column("b", ValueType::kInt64)});
  constexpr int64_t kRows = 38000;
  constexpr int64_t kWide = int64_t{1} << 40;
  Table tbl;
  size_t expected = 0;
  {
    TransactionContext wctx = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, created, db->CreateTable(wctx, sc));
    tbl = std::move(created);
    for (int64_t i = 0; i < kRows; ++i) {
      bool a_ok = false;
      bool b_ok = false;
      if (i < 16384) {
        // Low selectivity (~4.5%), `b` much more selective than `a` -> reorder.
        a_ok = (i % 10) != 0;
        b_ok = (i % 20) == 0;
      } else {
        // High selectivity (~81%) -> cumulative selectivity rises >= 0.25 and
        // flips RowList -> Bitmask.
        a_ok = (i % 10) != 0;
        b_ok = (i % 10) != 1;
      }
      const bool a_null = (i % 97) == 0;
      const bool b_null = (i % 101) == 0;
      const Value va =
          a_null ? Value() : Value(a_ok ? int64_t{1} : (kWide + i));
      const Value vb =
          b_null ? Value() : Value(b_ok ? int64_t{1} : (-kWide - i));
      if (!a_null && !b_null && a_ok && b_ok) ++expected;
      ASSERT_SUCCESS(tbl.Insert(wctx.txn_, Row({va, vb})).GetStatus());
    }
    ASSERT_SUCCESS(wctx.PreCommit());
  }
  {
    auto compact = db->BeginContext();
    ASSERT_SUCCESS(db->CompactTableToTlcs(compact, "t"));
    ASSERT_SUCCESS(compact.PreCommit());
  }

  using enum BinaryOperation;
  const std::vector<Expression> clauses = {
      BinaryExpressionExp(ColumnValueExp("a"), kEquals,
                          ConstantValueExp(Value(int64_t{1}))),
      BinaryExpressionExp(ColumnValueExp("b"), kEquals,
                          ConstantValueExp(Value(int64_t{1}))),
  };
  auto compiled = relational_detail::CompileScanFilter(clauses, sc, nullptr);
  ASSERT_EQ(compiled.simple.size(), 2U);

  auto rtx = db->BeginReadOnlyContext();
  ASSIGN_OR_ASSERT_FAIL(Table, ctbl, db->GetTable(rtx, "t"));
  ASSERT_NE(GetOrBuildLSTableStore(rtx.txn_, ctbl, true, nullptr, false),
            nullptr);
  PipelineContext ctx(&rtx, QueryMemoryGrant{}, 1);
  ParallelTableScanSource scan(&ctbl, sc);
  // Empty conjunct vector keeps `row_filter_batch_` unset so S10 runs on
  // `TryFilterLSTableBlockSimple` / `TryFilterTypedTileSimple`
  // deterministically.
  scan.SetRowFilter({}, std::move(compiled), {});
  ASSERT_SUCCESS(scan.Open(&ctx));
  TileArena arena = MakePipelineWireArena();
  TileView tile;
  size_t got_rows = 0;
  while (true) {
    arena.Reset();
    ASSIGN_OR_ASSERT_FAIL(bool, more, scan.NextTile(&ctx, arena, &tile, 1024));
    if (!more) break;
    for (uint32_t r = 0; r < tile.Size(); ++r) {
      const Row row = tile.RowAt(r);
      EXPECT_EQ(row[0].AsInt64(), 1);
      EXPECT_EQ(row[1].AsInt64(), 1);
    }
    got_rows += tile.Size();
  }

  EXPECT_EQ(got_rows, expected);
  EXPECT_GE(ctx.s10_adaptive_reorders.load(), 1U);
  EXPECT_GE(ctx.s10_repr_switches.load(), 1U);
}

TEST(PipelineP3aTest, L5aStageFrameDoesNotShrinkUpstreamPullTile) {
  struct CountingSource final : PipelineSource {
    size_t remaining{};
    size_t max_requested{0};
    size_t min_requested{SIZE_MAX};
    size_t calls{0};
    explicit CountingSource(size_t total) : remaining(total) {}
    Status Open(PipelineContext*) override { return Status::kSuccess; }
    StatusOr<bool> NextTile(PipelineContext*, TileArena& arena, TileView* out,
                            size_t max_rows) override {
      if (remaining == 0) return false;
      ++calls;
      max_requested = std::max(max_requested, max_rows);
      min_requested = std::min(min_requested, max_rows);
      const uint32_t take =
          static_cast<uint32_t>(std::min(remaining, max_rows));
      remaining -= take;
      ASSIGN_OR_RETURN(
          TileColumnWriter, w,
          TileColumnWriter::BeginFlat(arena, ValueType::kInt64,
                                      PhysType::FromLogical(ValueType::kInt64),
                                      take, /*may_have_nulls=*/false));
      int64_t* dst = w.DataAs<int64_t>();
      for (uint32_t i = 0; i < take; ++i) dst[i] = static_cast<int64_t>(i);
      out->SetColumns(take, {w.Commit(take, 0)});
      return true;
    }
    std::string Describe() const override { return "CountingSource"; }
  };
  struct CountingSink final : PipelineSink {
    size_t seen_rows{0};
    Status Init(PipelineContext*, size_t) override { return Status::kSuccess; }
    Status ConsumeTile(PipelineContext*, size_t, const TileView& t) override {
      seen_rows += t.Size();
      return Status::kSuccess;
    }
    StatusOr<std::shared_ptr<PipelineSource>> Finalize(
        PipelineContext*) override {
      return std::make_shared<RowVectorSource>(std::vector<Row>{});
    }
    std::string Describe() const override { return "CountingSink"; }
  };

  auto run_case = [&](const Schema& op_schema,
                      std::optional<QueryMemoryGrant> grant,
                      size_t total_rows) {
    auto src = std::make_shared<CountingSource>(total_rows);
    auto sink = std::make_shared<CountingSink>();
    PipelineGraph g;
    g.requested_dop = 1;
    g.output_schema = Schema("out", {Column("k", ValueType::kInt64)});
    auto& stg = g.stages.emplace_back();
    stg.name = "L5a";
    stg.source = src;
    stg.operators.push_back(
        std::make_shared<FilterOp>(ConstantValueExp(Value(true)), op_schema));
    stg.sink = sink;
    auto& root = g.stages.emplace_back();
    root.source = std::make_shared<RowVectorSource>(std::vector<Row>{});
    PipelineExecutor exec(nullptr, std::move(g), std::move(grant));
    EXPECT_TRUE(DrainExecutor(&exec).empty());
    EXPECT_SUCCESS(exec.GetStatus());
    return std::tuple{src, sink, exec.Metrics(), exec.ExplainPipeline()};
  };

  constexpr size_t kTotal = 1024;
  std::vector<Column> wide_cols;
  wide_cols.emplace_back("k", ValueType::kInt64);
  for (int i = 0; i < 16; ++i) {
    wide_cols.emplace_back("s" + std::to_string(i), ValueType::kVarChar);
  }
  const Schema wide_sc("wide", std::move(wide_cols));
  EXPECT_EQ(EstimateSchemaRowBytes(wide_sc), 8U + 16U * 32U);
  {
    auto [src, sink, m, exp] = run_case(wide_sc, std::nullopt, kTotal);
    EXPECT_EQ(sink->seen_rows, kTotal);
    EXPECT_EQ(src->min_requested, kDefaultVectorSize);
    EXPECT_EQ(src->max_requested, kDefaultVectorSize);
    EXPECT_EQ(m.l5a_clamped_stages, 0U);
    EXPECT_EQ(m.l5a_tile_rows, 0U);
    EXPECT_EQ(exp.find("l5a_tile_rows="), std::string::npos) << exp;
  }

  const Schema narrow_sc("narrow", {Column("k", ValueType::kInt64),
                                    Column("v", ValueType::kInt64)});
  {
    ASSIGN_OR_ASSERT_FAIL(
        QueryMemoryGrant, tight,
        QueryMemoryCoordinator::Global().AcquireGrant(16U << 10, 16U << 10));
    auto [src, sink, m, exp] = run_case(narrow_sc, std::move(tight), kTotal);
    EXPECT_EQ(sink->seen_rows, kTotal);
    EXPECT_EQ(src->min_requested, kDefaultVectorSize);
    EXPECT_EQ(src->max_requested, kDefaultVectorSize);
    EXPECT_EQ(m.l5a_clamped_stages, 0U);
    EXPECT_EQ(m.l5a_tile_rows, 0U);
  }

  // Downstream multi-division ProjectOp (with internal StageProgram tile_rows
  // < 1024) behind a FilterOp must not shrink upstream PullTile.
  {
    const Schema div_sc("d", {Column("k", ValueType::kInt64)});
    auto src = std::make_shared<CountingSource>(kTotal);
    auto sink = std::make_shared<CountingSink>();
    std::vector<NamedExpression> proj_exprs;
    for (int i = 1; i <= 7; ++i) {
      auto expr =
          BinaryExpressionExp(ColumnValueExp("k"), BinaryOperation::kDivide,
                              ConstantValueExp(Value(int64_t{i + 1})));
      proj_exprs.emplace_back("q" + std::to_string(i), std::move(expr));
    }
    PipelineGraph g;
    g.requested_dop = 1;
    g.output_schema = Schema("out", {Column("k", ValueType::kInt64)});
    auto& stg = g.stages.emplace_back();
    stg.name = "L5aDiv";
    stg.source = src;
    stg.operators.push_back(std::make_shared<FilterOp>(
        BinaryExpressionExp(ColumnValueExp("k"), BinaryOperation::kLessThan,
                            ConstantValueExp(Value(int64_t{16}))),
        div_sc));
    stg.operators.push_back(
        std::make_shared<ProjectOp>(std::move(proj_exprs), div_sc));
    stg.sink = sink;
    auto& root = g.stages.emplace_back();
    root.source = std::make_shared<RowVectorSource>(std::vector<Row>{});
    PipelineExecutor exec(nullptr, std::move(g));
    EXPECT_TRUE(DrainExecutor(&exec).empty());
    ASSERT_SUCCESS(exec.GetStatus());
    EXPECT_EQ(sink->seen_rows, 16U);
    EXPECT_EQ(src->min_requested, kDefaultVectorSize);
    EXPECT_EQ(src->max_requested, kDefaultVectorSize);
    EXPECT_EQ(exec.Metrics().l5a_clamped_stages, 0U);
    EXPECT_EQ(exec.Metrics().l5a_tile_rows, 0U);
  }
}

TEST(PipelineP3aTest, HighProgramPreservesPreImportedRankingLimit) {
  const Schema base_sc("t", {Column("k", ValueType::kInt64)});
  const Schema win_sc =
      base_sc + Schema("w", {Column("rn", ValueType::kInt64)});
  auto rn_expr = std::make_shared<WindowFunctionCallExpression>();
  rn_expr->function = "ROW_NUMBER";
  rn_expr->order_by.push_back({.expression = ColumnValueExp("t.k")});
  auto spec = std::make_shared<LambWindow::Spec>();
  spec->outputs = {NamedExpression("rn", rn_expr)};

  auto make_tail = [&](std::optional<HighRankingLimit> rl, bool shared_cte,
                       bool multi_user,
                       std::optional<int64_t> filter_cap = std::nullopt) {
    HighProgram::Tail tail;
    auto& vals = tail.emplace_back();
    vals.op = HighOp::kValues;
    vals.schema = base_sc;
    vals.attrs = std::make_shared<const std::vector<Row>>();

    auto& win = tail.emplace_back();
    win.op = HighOp::kWindow;
    win.schema = win_sc;
    win.inputs = {{0, {}, {}}};
    win.shared_cte = shared_cte;
    win.attrs = LambWindow{spec, rl, false, false};

    if (multi_user) {
      auto hj = std::make_shared<HighJoin>();
      hj->kind = JoinKind::kInner;
      hj->left_keys = {ColumnName("t", "k")};
      hj->right_keys = {ColumnName("t", "k")};
      auto& join = tail.emplace_back();
      join.op = HighOp::kJoin;
      join.schema = win_sc + win_sc;
      join.attrs = std::shared_ptr<const HighJoin>(std::move(hj));
      join.inputs = {{1, {}, {0}}, {1, {}, {0}}};
    } else {
      auto& flt = tail.emplace_back();
      flt.op = HighOp::kFilter;
      flt.schema = win_sc;
      flt.inputs = {{1, {}, {}}};
      flt.predicate =
          filter_cap ? BinaryExpressionExp(ColumnValueExp("w.rn"),
                                           BinaryOperation::kLessThanEquals,
                                           ConstantValueExp(Value(*filter_cap)))
                     : ConstantValueExp(Value(true));
    }
    return tail;
  };

  // Pre-imported limit survives on a private single-user chain.
  {
    HighProgram prog(make_tail(HighRankingLimit{0, 5}, false, false));
    ASSERT_SUCCESS(prog.GetStatus());
    const auto& rl = prog.Instructions()[1].Window()->ranking_limit;
    ASSERT_TRUE(rl.has_value());
    EXPECT_EQ(rl->slot, 0U);
    EXPECT_EQ(rl->limit, 5U);
    EXPECT_FALSE(rl->from_consumer);
  }
  // Tighter consumer filter tightens pre-imported limit via min on same slot.
  {
    HighProgram prog(make_tail(HighRankingLimit{0, 5}, false, false, 3));
    ASSERT_SUCCESS(prog.GetStatus());
    const auto& rl = prog.Instructions()[1].Window()->ranking_limit;
    ASSERT_TRUE(rl.has_value());
    EXPECT_EQ(rl->limit, 3U);
  }
  // Shared CTE or multi-user window clears pre-imported limit.
  {
    HighProgram prog(make_tail(HighRankingLimit{0, 5}, true, false));
    ASSERT_SUCCESS(prog.GetStatus());
    EXPECT_FALSE(prog.Instructions()[1].Window()->ranking_limit.has_value());
  }
  {
    HighProgram prog(make_tail(HighRankingLimit{0, 5}, false, true));
    ASSERT_SUCCESS(prog.GetStatus());
    EXPECT_FALSE(prog.Instructions()[1].Window()->ranking_limit.has_value());
  }
  // Stale consumer-inferred limit is discarded when no filter constrains it.
  {
    HighProgram prog(make_tail(HighRankingLimit{0, 5, true}, false, false));
    ASSERT_SUCCESS(prog.GetStatus());
    EXPECT_FALSE(prog.Instructions()[1].Window()->ranking_limit.has_value());
  }
}

TEST(PipelineP3aTest, StageGuardCapabilityAndSelectStageCrossBlockGuard) {
  const Schema sc(
      "t", {Column("a", ValueType::kInt64), Column("b", ValueType::kInt64),
            Column("d", ValueType::kDouble)});
  auto cap_for = [&](const Expression& expr, bool is_sel) {
    LambLiteralFrame lits;
    if (is_sel) {
      const auto fs = LambFilterStage::Match(expr, sc, &lits);
      EXPECT_TRUE(fs.has_value() && fs->predicate != nullptr);
      return ComputeStageGuardCapability(fs->predicate->program, true);
    }
    const auto ps = LambProjectionStage::Match(0, expr, sc, &lits);
    EXPECT_TRUE(ps.has_value());
    return ComputeStageGuardCapability(ps->program, false);
  };
  const Expression cmp_int = BinaryExpressionExp(
      BinaryExpressionExp(ColumnValueExp("a"), BinaryOperation::kGreaterThan,
                          ConstantValueExp(Value(int64_t{10}))),
      BinaryOperation::kAnd,
      BinaryExpressionExp(ColumnValueExp("b"), BinaryOperation::kLessThan,
                          ConstantValueExp(Value(int64_t{20}))));
  const Expression cmp_dbl =
      BinaryExpressionExp(ColumnValueExp("d"), BinaryOperation::kGreaterThan,
                          ConstantValueExp(Value(1.5)));
  const Expression add_int = BinaryExpressionExp(
      BinaryExpressionExp(ColumnValueExp("a"), BinaryOperation::kAdd,
                          ConstantValueExp(Value(int64_t{211}))),
      BinaryOperation::kGreaterThan, ConstantValueExp(Value(int64_t{250})));
  const Expression proj_add =
      BinaryExpressionExp(ColumnValueExp("a"), BinaryOperation::kAdd,
                          ConstantValueExp(Value(int64_t{7})));
  const Expression proj_col = ColumnValueExp("a");

  EXPECT_EQ(cap_for(cmp_int, true), StageGuardCapability::kFlatNarrowOnly);
  EXPECT_EQ(cap_for(cmp_int, false), StageGuardCapability::kNone);
  EXPECT_EQ(cap_for(cmp_dbl, true), StageGuardCapability::kNone);
  EXPECT_EQ(cap_for(add_int, true), StageGuardCapability::kGeneral);
  EXPECT_EQ(cap_for(proj_add, false), StageGuardCapability::kGeneral);
  EXPECT_EQ(cap_for(proj_col, false), StageGuardCapability::kNone);

  // SelectStageRows must re-validate cached EncodedStageCache guards across
  // tiles (safe ZoneMap tile followed by out-of-range overflow tile).
  if (!JitInt64Kernels::Available()) {
    return;
  }
  const ScopedEnvVar sync_jit("TINYLAMB_JIT_SYNC", "1");
  const ScopedEnvVar thresh("TINYLAMB_JIT_THRESHOLD_ROWS", "4");
  const ScopedEnvVar force_tier("TINYLAMB_JIT_TIER", "a");
  const Schema sc1("t", {Column("a", ValueType::kInt64)});
  LambLiteralFrame lits;
  const auto fs = LambFilterStage::Match(add_int, sc1, &lits);
  ASSERT_TRUE(fs.has_value() && fs->predicate != nullptr);
  const LambProjectionStage::Bound bound(*fs->predicate, std::move(lits),
                                         std::nullopt);
  LambSelectionKernel binding;
  PipelineContext ctx(nullptr, QueryMemoryGrant{}, 1);
  static constexpr std::array<uint8_t, 8> kZeroDeltas{};
  auto make_forbp_tile = [&](int64_t v) {
    TileColumnView col;
    col.data = kZeroDeltas.data();
    col.phys_rows = 8;
    col.logical_type = ValueType::kInt64;
    col.phys_type = PhysType::FromLogical(ValueType::kInt64);
    col.encoding = TileEncoding::kForBp;
    col.meta.for_bp = TileForBpMeta{.base = v,
                                    .first_row = 0,
                                    .packed_bytes = 8,
                                    .bit_width = 8,
                                    .stride = 1};
    TileView tv;
    tv.SetColumns(8, {col});
    return tv;
  };
  ZoneMap safe_zm;
  safe_zm.AddIntRange(0, 100, 8);
  TileView t_safe = make_forbp_tile(50);
  t_safe.SetZoneMaps({&safe_zm});
  ZoneMap oob_zm;
  oob_zm.AddIntRange(0, std::numeric_limits<int64_t>::max(), 8);
  TileView t_oob = make_forbp_tile(std::numeric_limits<int64_t>::max());
  t_oob.SetZoneMaps({&oob_zm});
  std::vector<uint32_t> sel;

  const auto r1 = SelectStageRows(&ctx, t_safe, sc1, bound, binding, 4, sel);
  ASSERT_TRUE(r1.HasValue());
  EXPECT_TRUE(r1.Value());
  EXPECT_EQ(sel.size(), 8U);
  EXPECT_NE(binding.encoded_kernels, nullptr);

  const auto r2 = SelectStageRows(&ctx, t_oob, sc1, bound, binding, 4, sel);
  EXPECT_FALSE(r2.HasValue());
}

TEST(PipelineP3aTest, HashJoinVarcharParallelTupleOverSharedCteAndNestedJoin) {
  const Schema sc(
      "s", {Column("k", ValueType::kVarChar), Column("v", ValueType::kInt64)});
  const std::vector<Row> build_rows = {
      Row({Value(std::string("alpha")), Value(int64_t{1})}),
      Row({Value(std::string("beta")), Value(int64_t{2})}),
      Row({Value(std::string("")), Value(int64_t{3})}),
      Row({Value(), Value(int64_t{4})}),
  };
  std::vector<DataChunk> probe_chunks;
  for (int t = 0; t < 8; ++t) {
    DataChunk ch(sc, 4);
    ch.Append(Row({Value(std::string(t % 2 == 0 ? "alpha" : "beta")),
                   Value(int64_t{100 + t})}));
    ch.Append(Row({Value(std::string("")), Value(int64_t{200 + t})}));
    ch.Append(Row({Value(), Value(int64_t{300 + t})}));
    ch.Append(Row({Value(std::string("ALPHA")), Value(int64_t{400 + t})}));
    probe_chunks.push_back(std::move(ch));
  }

  PipelineContext ctx(nullptr, QueryMemoryGrant{}, 8);
  auto cte_state = std::make_shared<OocSharedCteState>(sc);
  cte_state->remaining_readers.store(1, std::memory_order_relaxed);
  OocSharedCteSink cte_sink(cte_state, "CteMat");
  ASSERT_SUCCESS(cte_sink.Init(&ctx, 1));
  for (const DataChunk& ch : probe_chunks) {
    ASSERT_SUCCESS(TestConsumeChunk(cte_sink, &ctx, 0, ch));
  }
  ASSERT_SUCCESS(cte_sink.Combine(&ctx));
  ASSERT_SUCCESS(cte_sink.Finalize(&ctx).GetStatus());
  auto cte_src = std::make_shared<OocSharedCteSource>(cte_state, "CteScan");

  ooc::TupleRowLayout win_layout;
  ASSERT_TRUE(win_layout.Initialize(sc));
  auto win_tuples = std::make_shared<ooc::TupleDataCollection>(win_layout);
  for (const DataChunk& ch : probe_chunks) {
    ASSERT_TRUE(win_tuples->AppendChunk(ch));
  }
  auto win_src = std::make_shared<TupleCollectionSource>(win_tuples, "Window");

  auto run_parallel = [&](std::shared_ptr<PipelineSource> probe_src) {
    OocHashJoinSpec spec;
    spec.kind = JoinKind::kInner;
    spec.left_schema = spec.right_schema = sc;
    spec.left_cols = spec.right_cols = {0};
    auto jc = std::make_shared<OocHashJoinContext>(std::move(spec));
    auto probe = std::make_shared<OocAdaptiveHashProbeSource>(
        jc, std::move(probe_src),
        std::vector<std::shared_ptr<PipelineOperator>>{}, "HjVarchar");
    OocHashBuildSink build(jc, "HjBuild");
    EXPECT_SUCCESS(build.Init(&ctx, 1));
    DataChunk bc(sc, build_rows.size());
    for (const Row& r : build_rows) bc.Append(r);
    EXPECT_SUCCESS(TestConsumeChunk(build, &ctx, 0, bc));
    EXPECT_SUCCESS(build.Combine(&ctx));
    EXPECT_SUCCESS(build.Finalize(&ctx).GetStatus());
    EXPECT_TRUE(jc->tuple_index_ready);
    EXPECT_TRUE(jc->build_tuples.has_value());
    EXPECT_TRUE(jc->build_rows.empty());
    EXPECT_TRUE(probe->SupportsParallelPull());
    EXPECT_SUCCESS(probe->OpenParallel(&ctx, 8));
    std::vector<std::multiset<std::pair<int64_t, int64_t>>> per_worker(8);
    EXPECT_SUCCESS(RunParallelTasks(8, [&](size_t w) {
      DataChunk out;
      for (;;) {
        auto more = TestNextChunkParallel(*probe, &ctx, w, &out, 16);
        EXPECT_TRUE(more.HasValue());
        if (!more.HasValue() || !more.Value()) break;
        for (size_t i = 0; i < out.Size(); ++i) {
          const Row r = out.RowAt(i);
          per_worker[w].insert({r[1].AsInt64(), r[3].AsInt64()});
        }
      }
      probe->ReleaseParallelWorker(w);
    }));
    std::multiset<std::pair<int64_t, int64_t>> got;
    for (const auto& s : per_worker) got.insert(s.begin(), s.end());
    return got;
  };

  const auto cte_got = run_parallel(cte_src);
  const auto win_got = run_parallel(win_src);

  // Nested HashJoin -> HashJoin probe over VARCHAR key.
  OocHashJoinSpec inner_spec;
  inner_spec.kind = JoinKind::kInner;
  inner_spec.left_schema = inner_spec.right_schema = sc;
  inner_spec.left_cols = inner_spec.right_cols = {0};
  auto inner_jc = std::make_shared<OocHashJoinContext>(std::move(inner_spec));
  auto inner_probe = std::make_shared<OocAdaptiveHashProbeSource>(
      inner_jc, MakeTestTileSource(probe_chunks, "Leaf"),
      std::vector<std::shared_ptr<PipelineOperator>>{}, "InnerHj");
  OocHashBuildSink inner_build(inner_jc, "InnerBuild");
  ASSERT_SUCCESS(inner_build.Init(&ctx, 1));
  DataChunk ibc(sc, build_rows.size());
  for (const Row& r : build_rows) ibc.Append(r);
  ASSERT_SUCCESS(TestConsumeChunk(inner_build, &ctx, 0, ibc));
  ASSERT_SUCCESS(inner_build.Combine(&ctx));
  ASSERT_SUCCESS(inner_build.Finalize(&ctx).GetStatus());
  OocHashJoinSpec outer_spec;
  outer_spec.kind = JoinKind::kInner;
  outer_spec.left_schema = sc + sc;
  outer_spec.right_schema = sc;
  outer_spec.left_cols = {2};
  outer_spec.right_cols = {0};
  auto outer_jc = std::make_shared<OocHashJoinContext>(std::move(outer_spec));
  OocAdaptiveHashProbeSource outer_probe(outer_jc, inner_probe, {}, "OuterHj");
  OocHashBuildSink outer_build(outer_jc, "OuterBuild");
  ASSERT_SUCCESS(outer_build.Init(&ctx, 1));
  ASSERT_SUCCESS(TestConsumeChunk(outer_build, &ctx, 0, ibc));
  ASSERT_SUCCESS(outer_build.Combine(&ctx));
  ASSERT_SUCCESS(outer_build.Finalize(&ctx).GetStatus());

  std::multiset<std::pair<int64_t, int64_t>> want;
  for (int t = 0; t < 8; ++t) {
    want.insert({100 + t, t % 2 == 0 ? 1 : 2});
    want.insert({200 + t, 3});
  }
  EXPECT_EQ(cte_got, want);
  EXPECT_EQ(win_got, want);
  EXPECT_TRUE(outer_jc->tuple_index_ready);
  EXPECT_FALSE(outer_jc->probe_may_promote_ci);
  EXPECT_TRUE(outer_jc->HasUniqueBuildKeys());
  EXPECT_TRUE(outer_probe.SupportsParallelPull());
}

TEST(PipelineP3aTest, HashJoinCollationOpChainAndDeferredReeval) {
  const std::string prefix = "p3a_hj_coll_ops_" + RandomString();
  std::unique_ptr<Database> db = Database::Create(prefix).MoveValue();
  const ScopeExit cleanup([&] { db->DeleteAll(); });
  Column ci_col("ci", ValueType::kVarChar);
  ci_col.SetCollation(static_cast<uint8_t>(Collation::kCaseInsensitive));
  const Schema stored("t", {ci_col, Column("a", ValueType::kVarChar),
                            Column("b", ValueType::kVarChar)});
  const Schema proj_out(
      "p", {Column("b", ValueType::kVarChar), Column("a", ValueType::kVarChar),
            Column("lit", ValueType::kVarChar)});
  const Schema key_sc("k", {Column("k", ValueType::kVarChar)});
  auto txn = db->BeginContext();
  ASSIGN_OR_ASSERT_FAIL(Table, table, db->CreateTable(txn, stored));
  auto scan = std::make_shared<ParallelTableScanSource>(&table, stored);
  auto deferred = std::make_shared<DeferredPipelineSource>("DefScan");

  auto proj_plain = std::make_shared<ProjectOp>(
      std::vector<NamedExpression>{
          {"b", ColumnValueExp("b")},
          {"a", ColumnValueExp("a")},
          {"lit", ConstantValueExp(Value(std::string("const")))}},
      stored);
  std::vector<std::shared_ptr<PipelineOperator>> par_ops = {
      std::make_shared<FilterOp>(
          BinaryExpressionExp(ColumnValueExp("a"), BinaryOperation::kEquals,
                              ColumnValueExp("a")),
          stored),
      proj_plain,
      std::make_shared<RenameOp>("p", "r"),
  };
  auto safe_ops = par_ops;
  safe_ops.push_back(std::make_shared<LimitOp>(100));
  safe_ops.push_back(std::make_shared<AdjacentDistinctOp>());

  OocHashJoinSpec spec;
  spec.kind = JoinKind::kInner;
  spec.left_schema = proj_out;
  spec.right_schema = proj_out;
  spec.left_cols = {0, 2};
  spec.right_cols = {0, 2};
  auto jc = std::make_shared<OocHashJoinContext>(spec);
  OocAdaptiveHashProbeSource probe(jc, deferred, safe_ops, "DeferredHj");
  EXPECT_TRUE(jc->probe_may_promote_ci);

  ASSERT_SUCCESS(deferred->Bind(scan, std::nullopt));
  PipelineContext ctx(nullptr, QueryMemoryGrant{}, 1);
  OocHashBuildSink build(jc, "Build");
  ASSERT_SUCCESS(build.Init(&ctx, 1));
  DataChunk bc(proj_out, 2);
  bc.Append(Row({Value(std::string("Foo")), Value(std::string("x")),
                 Value(std::string("const"))}));
  bc.Append(Row({Value(std::string("foo")), Value(std::string("y")),
                 Value(std::string("const"))}));
  ASSERT_SUCCESS(TestConsumeChunk(build, &ctx, 0, bc));
  ASSERT_SUCCESS(build.Combine(&ctx));
  ASSERT_SUCCESS(build.Finalize(&ctx).GetStatus());

  EXPECT_FALSE(jc->probe_may_promote_ci);
  EXPECT_TRUE(jc->HasUniqueBuildKeys());
  OocAdaptiveHashProbeSource par_probe(jc, deferred, par_ops, "DeferredParHj");
  EXPECT_TRUE(par_probe.SupportsParallelPull());
  (void)probe;

  // Computed expression or collated constant in ProjectOp stays fail-closed.
  const auto ci = static_cast<uint8_t>(Collation::kCaseInsensitive);
  auto proj_computed = std::make_shared<ProjectOp>(
      std::vector<NamedExpression>{
          {"k",
           BinaryExpressionExp(ColumnValueExp("a"), BinaryOperation::kAdd,
                               ConstantValueExp(Value(std::string("!"))))}},
      stored);
  OocHashJoinSpec comp_spec;
  comp_spec.kind = JoinKind::kInner;
  comp_spec.left_schema = comp_spec.right_schema = key_sc;
  comp_spec.left_cols = comp_spec.right_cols = {0};
  auto comp_jc = std::make_shared<OocHashJoinContext>(comp_spec);
  comp_jc->build_rows.emplace_back(Row({Value(std::string("a!"))}));
  comp_jc->build_key_ci = {0};
  OocAdaptiveHashProbeSource comp_probe(comp_jc, scan, {proj_computed},
                                        "CompHj");
  comp_jc->finalized = true;
  EXPECT_TRUE(comp_jc->probe_may_promote_ci);
  EXPECT_FALSE(comp_probe.SupportsParallelPull());

  auto proj_ci_lit = std::make_shared<ProjectOp>(
      std::vector<NamedExpression>{
          {"k", ConstantValueExp(Value(std::string("x")).WithCollation(ci))}},
      stored);
  auto ci_lit_jc = std::make_shared<OocHashJoinContext>(comp_spec);
  OocAdaptiveHashProbeSource ci_lit_probe(ci_lit_jc, scan, {proj_ci_lit},
                                          "CiLitHj");
  EXPECT_TRUE(ci_lit_jc->probe_may_promote_ci);
  (void)ci_lit_probe;

  // Projected collated column must also remain fail-closed.
  auto proj_ci = std::make_shared<ProjectOp>(
      std::vector<NamedExpression>{{"k", ColumnValueExp("ci")}}, stored);
  auto ci_jc = std::make_shared<OocHashJoinContext>(comp_spec);
  OocAdaptiveHashProbeSource ci_probe(ci_jc, scan, {proj_ci}, "CiHj");
  EXPECT_TRUE(ci_jc->probe_may_promote_ci);
  (void)ci_probe;

  // Two distinct probes sharing one context stay fail-closed even after bind.
  auto shared_jc = std::make_shared<OocHashJoinContext>(comp_spec);
  auto d1 = std::make_shared<DeferredPipelineSource>("D1");
  auto raw_src = MakeTestTileSource(std::vector<DataChunk>{}, "Unknown");
  auto proj_a = std::make_shared<ProjectOp>(
      std::vector<NamedExpression>{{"k", ColumnValueExp("a")}}, stored);
  OocAdaptiveHashProbeSource p1(shared_jc, d1, {proj_a}, "P1");
  OocAdaptiveHashProbeSource p2(shared_jc, raw_src, {}, "P2");
  ASSERT_SUCCESS(d1->Bind(scan, std::nullopt));
  OocHashBuildSink shared_build(shared_jc, "SB");
  ASSERT_SUCCESS(shared_build.Init(&ctx, 1));
  DataChunk sbc(key_sc, 2);
  sbc.Append(Row({Value(std::string("Foo"))}));
  sbc.Append(Row({Value(std::string("foo"))}));
  ASSERT_SUCCESS(TestConsumeChunk(shared_build, &ctx, 0, sbc));
  ASSERT_SUCCESS(shared_build.Finalize(&ctx).GetStatus());
  EXPECT_TRUE(shared_jc->probe_may_promote_ci);
  EXPECT_FALSE(shared_jc->HasUniqueBuildKeys());
  (void)p1;
  (void)p2;
  ASSERT_SUCCESS(txn.PreCommit());
}

TEST(PipelineP3aTest,
     HashJoinDynamicCiPromotionLazyTupleDemotionSerialAndParallel) {
  const auto ci = static_cast<uint8_t>(Collation::kCaseInsensitive);
  const Schema sc(
      "t", {Column("k", ValueType::kVarChar), Column("v", ValueType::kInt64)});
  const std::vector<Row> build_rows = {
      Row({Value(std::string("Foo")), Value(int64_t{1})}),
      Row({Value(std::string("foo")), Value(int64_t{2})}),
      Row({Value(std::string("BAR")), Value(int64_t{3})}),
      Row({Value(std::string("")), Value(int64_t{4})}),
      Row({Value(std::string("only_build")), Value(int64_t{5})}),
      Row({Value(), Value(int64_t{6})}),
  };
  auto make_probe_chunks = [&]() {
    DataChunk plain(sc, 4);
    plain.Append(Row({Value(std::string("Foo")), Value(int64_t{10})}));
    plain.Append(Row({Value(std::string("FOO")), Value(int64_t{11})}));
    plain.Append(Row({Value(std::string("")), Value(int64_t{12})}));
    plain.Append(Row({Value(), Value(int64_t{13})}));

    DataChunk ci_only(sc, 3);
    ci_only.Append(
        Row({Value(std::string("FOO")).WithCollation(ci), Value(int64_t{20})}));
    ci_only.Append(
        Row({Value(std::string("bar")).WithCollation(ci), Value(int64_t{21})}));
    ci_only.Append(
        Row({Value(std::string("")).WithCollation(ci), Value(int64_t{22})}));

    DataChunk mixed(sc, 2);
    mixed.Append(Row({Value(std::string("Foo")), Value(int64_t{30})}));
    mixed.Append(
        Row({Value(std::string("Foo")).WithCollation(ci), Value(int64_t{31})}));

    return std::vector<DataChunk>{std::move(plain), std::move(ci_only),
                                  std::move(mixed)};
  };

  using Pair = std::pair<int64_t, int64_t>;
  constexpr int64_t kNullId = -1;
  auto run = [&](JoinKind kind, bool parallel, size_t max_rows) {
    PipelineContext ctx(nullptr, QueryMemoryGrant{}, parallel ? 8 : 1);
    OocHashJoinSpec spec;
    spec.kind = kind;
    spec.left_schema = spec.right_schema = sc;
    spec.left_cols = spec.right_cols = {0};
    auto jc = std::make_shared<OocHashJoinContext>(std::move(spec));
    auto psrc = MakeTestTileSource(make_probe_chunks(), "Probe");
    OocAdaptiveHashProbeSource probe(jc, std::move(psrc), {}, "Join");
    OocHashBuildSink build(jc, "Build");
    EXPECT_SUCCESS(build.Init(&ctx, 1));
    DataChunk bc(sc, build_rows.size());
    for (const Row& r : build_rows) bc.Append(r);
    EXPECT_SUCCESS(TestConsumeChunk(build, &ctx, 0, bc));
    EXPECT_SUCCESS(build.Combine(&ctx));
    EXPECT_SUCCESS(build.Finalize(&ctx).GetStatus());
    EXPECT_TRUE(jc->tuple_index_ready);
    EXPECT_TRUE(jc->build_tuples.has_value());
    EXPECT_TRUE(jc->build_rows.empty());
    EXPECT_FALSE(jc->HasUniqueBuildKeys());
    EXPECT_TRUE(probe.SupportsParallelPull());

    std::multiset<Pair> got;
    auto record = [&](const DataChunk& out, std::multiset<Pair>& dst) {
      for (size_t i = 0; i < out.Size(); ++i) {
        const Row r = out.RowAt(i);
        const int64_t lv = r[1].IsNull() ? kNullId : r[1].AsInt64();
        const int64_t rv = r[3].IsNull() ? kNullId : r[3].AsInt64();
        dst.insert({lv, rv});
      }
    };
    if (parallel) {
      EXPECT_SUCCESS(probe.OpenParallel(&ctx, 8));
      std::vector<std::multiset<Pair>> buckets(8);
      EXPECT_SUCCESS(RunParallelTasks(8, [&](size_t w) {
        DataChunk out;
        for (;;) {
          auto more = TestNextChunkParallel(probe, &ctx, w, &out, max_rows);
          EXPECT_TRUE(more.HasValue());
          if (!more.HasValue() || !more.Value()) break;
          record(out, buckets[w]);
        }
        probe.ReleaseParallelWorker(w);
      }));
      EXPECT_TRUE(jc->build_rows.empty());
      for (const auto& b : buckets) got.insert(b.begin(), b.end());
    } else {
      EXPECT_SUCCESS(probe.Open(&ctx));
      DataChunk out;
      for (;;) {
        auto more = TestNextChunk(probe, &ctx, &out, max_rows);
        EXPECT_TRUE(more.HasValue());
        if (!more.HasValue() || !more.Value()) break;
        record(out, got);
      }
    }
    return got;
  };

  const std::multiset<Pair> want_inner = {
      {10, 1}, {12, 4}, {20, 1}, {20, 2}, {21, 3},
      {22, 4}, {30, 1}, {31, 1}, {31, 2},
  };
  for (JoinKind kind : {JoinKind::kInner, JoinKind::kLeftOuter,
                        JoinKind::kRightOuter, JoinKind::kFullOuter}) {
    std::multiset<Pair> want = want_inner;
    if (kind == JoinKind::kLeftOuter || kind == JoinKind::kFullOuter) {
      want.insert({11, kNullId});
      want.insert({13, kNullId});
    }
    if (kind == JoinKind::kRightOuter || kind == JoinKind::kFullOuter) {
      want.insert({kNullId, 5});
      want.insert({kNullId, 6});
    }
    for (bool parallel : {false, true}) {
      for (size_t max_rows : {size_t{1}, size_t{64}}) {
        SCOPED_TRACE(testing::Message() << static_cast<int>(kind) << "/"
                                        << parallel << "/" << max_rows);
        EXPECT_EQ(run(kind, parallel, max_rows), want);
      }
    }
  }

  // Composite key: tile 0 promotes key 0, tile 1 promotes key 1.
  const Schema csc("c", {Column("k0", ValueType::kVarChar),
                         Column("k1", ValueType::kVarChar),
                         Column("id", ValueType::kInt64)});
  DataChunk cbuild(csc, 2);
  cbuild.Append(Row(
      {Value(std::string("Aa")), Value(std::string("Bb")), Value(int64_t{1})}));
  cbuild.Append(Row(
      {Value(std::string("aa")), Value(std::string("bb")), Value(int64_t{2})}));
  DataChunk cp0(csc, 1);
  cp0.Append(Row({Value(std::string("AA")).WithCollation(ci),
                  Value(std::string("Bb")), Value(int64_t{10})}));
  DataChunk cp1(csc, 1);
  cp1.Append(
      Row({Value(std::string("aa")), Value(std::string("BB")).WithCollation(ci),
           Value(int64_t{20})}));
  for (bool parallel : {false, true}) {
    PipelineContext ctx(nullptr, QueryMemoryGrant{}, parallel ? 8 : 1);
    OocHashJoinSpec spec;
    spec.kind = JoinKind::kInner;
    spec.left_schema = spec.right_schema = csc;
    spec.left_cols = spec.right_cols = {0, 1};
    auto jc = std::make_shared<OocHashJoinContext>(std::move(spec));
    OocAdaptiveHashProbeSource probe(
        jc, MakeTestTileSource(std::vector<DataChunk>{cp0, cp1}, "CompP"), {},
        "CompJ");
    OocHashBuildSink build(jc, "CompB");
    ASSERT_SUCCESS(build.Init(&ctx, 1));
    ASSERT_SUCCESS(TestConsumeChunk(build, &ctx, 0, cbuild));
    ASSERT_SUCCESS(build.Finalize(&ctx).GetStatus());
    std::multiset<Pair> got;
    if (parallel) {
      ASSERT_SUCCESS(probe.OpenParallel(&ctx, 8));
      std::vector<std::multiset<Pair>> buckets(8);
      ASSERT_SUCCESS(RunParallelTasks(8, [&](size_t w) {
        DataChunk out;
        for (;;) {
          auto more = TestNextChunkParallel(probe, &ctx, w, &out, 1);
          EXPECT_TRUE(more.HasValue());
          if (!more.HasValue() || !more.Value()) break;
          buckets[w].insert(
              {out.RowAt(0)[2].AsInt64(), out.RowAt(0)[5].AsInt64()});
        }
        probe.ReleaseParallelWorker(w);
      }));
      for (const auto& b : buckets) got.insert(b.begin(), b.end());
    } else {
      ASSERT_SUCCESS(probe.Open(&ctx));
      DataChunk out;
      for (;;) {
        auto more = TestNextChunk(probe, &ctx, &out, 1);
        ASSERT_TRUE(more.HasValue());
        if (!more.Value()) break;
        got.insert({out.RowAt(0)[2].AsInt64(), out.RowAt(0)[5].AsInt64()});
      }
    }
    EXPECT_EQ(got, (std::multiset<Pair>{{10, 1}, {20, 2}}));
  }
}

TEST(PipelineP3aTest, HashJoinCollationConflictBinaryProbeAndAlwaysSpillFlip) {
  const auto ci = static_cast<uint8_t>(Collation::kCaseInsensitive);
  const auto bin = static_cast<uint8_t>(Collation::kBinary);
  const Schema sc(
      "t", {Column("k", ValueType::kVarChar), Column("v", ValueType::kInt64)});

  auto drain_status =
      [&](OocAdaptiveHashProbeSource& probe, PipelineContext& ctx,
          size_t workers,
          std::multiset<std::pair<int64_t, int64_t>>* out_set) -> Status {
    if (workers > 1 && probe.SupportsParallelPull()) {
      RETURN_IF_FAIL(probe.OpenParallel(&ctx, workers));
      std::mutex mu;
      Status first_err = Status::kSuccess;
      RETURN_IF_FAIL(RunParallelTasks(workers, [&](size_t w) {
        DataChunk out;
        for (;;) {
          auto more = TestNextChunkParallel(probe, &ctx, w, &out, 8);
          if (!more.HasValue()) {
            std::scoped_lock lk(mu);
            if (first_err.ok()) first_err = more.GetStatus();
            break;
          }
          if (!more.Value()) break;
          if (out_set != nullptr) {
            std::scoped_lock lk(mu);
            for (size_t i = 0; i < out.Size(); ++i) {
              out_set->insert(
                  {out.RowAt(i)[1].AsInt64(), out.RowAt(i)[3].AsInt64()});
            }
          }
        }
        probe.ReleaseParallelWorker(w);
      }));
      return first_err;
    }
    RETURN_IF_FAIL(probe.Open(&ctx));
    DataChunk out;
    for (;;) {
      ASSIGN_OR_RETURN(bool, more, TestNextChunk(probe, &ctx, &out, 8));
      if (!more) break;
      if (out_set != nullptr) {
        for (size_t i = 0; i < out.Size(); ++i) {
          out_set->insert(
              {out.RowAt(i)[1].AsInt64(), out.RowAt(i)[3].AsInt64()});
        }
      }
    }
    return Status::kSuccess;
  };

  auto& budget = ProcessMemoryBudget::Global();
  const bool prev_spill = budget.AlwaysSpillEnabled();
  const ScopeExit restore_spill([&] { budget.SetTestAlwaysSpill(prev_spill); });

  for (bool spill : {false, true}) {
    budget.SetTestAlwaysSpill(spill);
    for (size_t workers : {size_t{1}, size_t{8}}) {
      for (bool binary_in_second_tile : {false, true}) {
        SCOPED_TRACE(testing::Message() << spill << "/" << workers << "/"
                                        << binary_in_second_tile);
        PipelineContext ctx(nullptr, QueryMemoryGrant{}, workers);
        OocHashJoinSpec spec;
        spec.kind = JoinKind::kInner;
        spec.left_schema = spec.right_schema = sc;
        spec.left_cols = spec.right_cols = {0};
        auto jc = std::make_shared<OocHashJoinContext>(std::move(spec));
        DataChunk pc(sc, 1);
        pc.Append(Row(
            {Value(std::string("FOO")).WithCollation(ci), Value(int64_t{1})}));
        OocAdaptiveHashProbeSource probe(
            jc, MakeTestTileSource(std::vector<DataChunk>{pc}, "P"), {}, "J");
        OocHashBuildSink build(jc, "B");
        ASSERT_SUCCESS(build.Init(&ctx, workers));
        if (binary_in_second_tile) {
          DataChunk b0(sc, 1);
          b0.Append(Row({Value(std::string("zzz")), Value(int64_t{9})}));
          ASSERT_SUCCESS(TestConsumeChunk(build, &ctx, 0, b0));
        }
        DataChunk b1(sc, 1);
        b1.Append(Row(
            {Value(std::string("foo")).WithCollation(bin), Value(int64_t{2})}));
        ASSERT_SUCCESS(TestConsumeChunk(build, &ctx, workers > 1 ? 1 : 0, b1));
        ASSERT_SUCCESS(build.Combine(&ctx));
        ASSERT_SUCCESS(build.Finalize(&ctx).GetStatus());

        const Status st = drain_status(probe, ctx, workers, nullptr);
        EXPECT_EQ(st.GetCode(), StatusCode::kInvalidArgument);
      }

      // Explicit binary probe against uncollated build succeeds
      // case-sensitively.
      {
        PipelineContext ctx(nullptr, QueryMemoryGrant{}, workers);
        OocHashJoinSpec spec;
        spec.kind = JoinKind::kInner;
        spec.left_schema = spec.right_schema = sc;
        spec.left_cols = spec.right_cols = {0};
        auto jc = std::make_shared<OocHashJoinContext>(std::move(spec));
        DataChunk pc(sc, 2);
        pc.Append(Row({Value(std::string("Foo")).WithCollation(bin),
                       Value(int64_t{10})}));
        pc.Append(Row({Value(std::string("FOO")).WithCollation(bin),
                       Value(int64_t{11})}));
        OocAdaptiveHashProbeSource probe(
            jc, MakeTestTileSource(std::vector<DataChunk>{pc}, "PB"), {}, "JB");
        OocHashBuildSink build(jc, "BB");
        ASSERT_SUCCESS(build.Init(&ctx, workers));
        DataChunk bc(sc, 2);
        bc.Append(Row({Value(std::string("Foo")), Value(int64_t{1})}));
        bc.Append(Row({Value(std::string("foo")), Value(int64_t{2})}));
        ASSERT_SUCCESS(TestConsumeChunk(build, &ctx, 0, bc));
        ASSERT_SUCCESS(build.Combine(&ctx));
        ASSERT_SUCCESS(build.Finalize(&ctx).GetStatus());

        std::multiset<std::pair<int64_t, int64_t>> got;
        ASSERT_SUCCESS(drain_status(probe, ctx, workers, &got));
        EXPECT_EQ(got, (std::multiset<std::pair<int64_t, int64_t>>{{10, 1}}));
      }

      // und:ci promotion + NULL + empty string under ALWAYS_SPILL and 8T.
      {
        PipelineContext ctx(nullptr, QueryMemoryGrant{}, workers);
        OocHashJoinSpec spec;
        spec.kind = JoinKind::kInner;
        spec.left_schema = spec.right_schema = sc;
        spec.left_cols = spec.right_cols = {0};
        auto jc = std::make_shared<OocHashJoinContext>(std::move(spec));
        DataChunk pc(sc, 3);
        pc.Append(Row(
            {Value(std::string("FOO")).WithCollation(ci), Value(int64_t{10})}));
        pc.Append(Row({Value(std::string("")), Value(int64_t{11})}));
        pc.Append(Row({Value(), Value(int64_t{12})}));
        OocAdaptiveHashProbeSource probe(
            jc, MakeTestTileSource(std::vector<DataChunk>{pc}, "PC"), {}, "JC");
        OocHashBuildSink build(jc, "BC");
        ASSERT_SUCCESS(build.Init(&ctx, workers));
        DataChunk bc(sc, 4);
        bc.Append(Row({Value(std::string("Foo")), Value(int64_t{1})}));
        bc.Append(Row({Value(std::string("foo")), Value(int64_t{2})}));
        bc.Append(Row({Value(std::string("")), Value(int64_t{3})}));
        bc.Append(Row({Value(), Value(int64_t{4})}));
        ASSERT_SUCCESS(TestConsumeChunk(build, &ctx, 0, bc));
        ASSERT_SUCCESS(build.Combine(&ctx));
        ASSERT_SUCCESS(build.Finalize(&ctx).GetStatus());
        EXPECT_EQ(jc->spilled, spill);

        std::multiset<std::pair<int64_t, int64_t>> got;
        ASSERT_SUCCESS(drain_status(probe, ctx, workers, &got));
        EXPECT_EQ(got, (std::multiset<std::pair<int64_t, int64_t>>{
                           {10, 1}, {10, 2}, {11, 3}}));
      }
    }
  }
  budget.SetTestAlwaysSpill(prev_spill);

  // L1a FlipSealedEquiInnerBuildSide: flipped und:ci side still promotes.
  {
    PipelineContext ctx(nullptr, QueryMemoryGrant{}, 1);
    DataChunk left_plain(sc, 2);
    left_plain.Append(Row({Value(std::string("Foo")), Value(int64_t{1})}));
    left_plain.Append(Row({Value(std::string("foo")), Value(int64_t{2})}));
    DataChunk right_ci(sc, 1);
    right_ci.Append(
        Row({Value(std::string("FOO")).WithCollation(ci), Value(int64_t{10})}));
    std::shared_ptr<PipelineSource> build_src =
        MakeTestTileSource(std::vector<DataChunk>{right_ci}, "RightCi");
    std::vector<std::shared_ptr<PipelineOperator>> build_ops;
    OocHashJoinSpec spec;
    spec.kind = JoinKind::kInner;
    spec.allow_build_side_flip = true;
    spec.left_schema = spec.right_schema = sc;
    spec.left_cols = spec.right_cols = {0};
    auto jc = std::make_shared<OocHashJoinContext>(std::move(spec));
    OocAdaptiveHashProbeSource probe(
        jc, MakeTestTileSource(std::vector<DataChunk>{left_plain}, "LeftPlain"),
        {}, "FlipJoin");
    ASSERT_TRUE(probe.FlipSealedEquiInnerBuildSide(build_src, build_ops));
    EXPECT_TRUE(jc->spec.build_left);
    EXPECT_TRUE(jc->probe_may_promote_ci);

    OocHashBuildSink build(jc, "FlipBuild");
    ASSERT_SUCCESS(build.Init(&ctx, 1));
    ASSERT_SUCCESS(build_src->Open(&ctx));
    DataChunk bchunk;
    for (;;) {
      ASSIGN_OR_ASSERT_FAIL(bool, more,
                            TestNextChunk(*build_src, &ctx, &bchunk, 16));
      if (!more) break;
      ASSERT_SUCCESS(TestConsumeChunk(build, &ctx, 0, bchunk));
    }
    ASSERT_SUCCESS(build.Combine(&ctx));
    ASSERT_SUCCESS(build.Finalize(&ctx).GetStatus());
    EXPECT_TRUE(jc->tuple_index_ready);

    std::multiset<std::pair<int64_t, int64_t>> got;
    ASSERT_SUCCESS(drain_status(probe, ctx, 1, &got));
    EXPECT_EQ(got,
              (std::multiset<std::pair<int64_t, int64_t>>{{1, 10}, {2, 10}}));
  }

  // DHJ lookup/expand uses resident tuple path and falls back on und:ci probe.
  {
    PipelineContext ctx(nullptr, QueryMemoryGrant{}, 1);
    const Schema lsc("l", {});
    OocHashJoinSpec spec;
    spec.kind = JoinKind::kInner;
    spec.left_schema = spec.right_schema = sc;
    spec.left_cols = spec.right_cols = {0};
    auto jc = std::make_shared<OocHashJoinContext>(std::move(spec));
    auto state = std::make_shared<OocDhjState>(jc, std::nullopt, 2, 2, 0);
    DataChunk p_plain(sc, 1);
    p_plain.Append(Row({Value(std::string("Foo")), Value(int64_t{10})}));
    DataChunk p_ci(sc, 1);
    p_ci.Append(
        Row({Value(std::string("FOO")).WithCollation(ci), Value(int64_t{20})}));
    auto lookup = std::make_shared<OocDhjLookupSource>(
        state,
        MakeTestTileSource(std::vector<DataChunk>{p_plain, p_ci}, "DhjP"),
        std::vector<std::shared_ptr<PipelineOperator>>{}, "DhjLookup");
    OocHashBuildSink build(jc, "DhjB");
    ASSERT_SUCCESS(build.Init(&ctx, 1));
    DataChunk bc(sc, 2);
    bc.Append(Row({Value(std::string("Foo")), Value(int64_t{1})}));
    bc.Append(Row({Value(std::string("foo")), Value(int64_t{2})}));
    ASSERT_SUCCESS(TestConsumeChunk(build, &ctx, 0, bc));
    ASSERT_SUCCESS(build.Finalize(&ctx).GetStatus());
    ASSERT_SUCCESS(lookup->Open(&ctx));
    EXPECT_FALSE(state->use_resident_tuple);

    OocDhjExpandSource expand(state, lookup, sc, sc, lsc, "DhjExpand");
    ASSERT_SUCCESS(expand.Open(&ctx));
    std::multiset<std::pair<int64_t, int64_t>> got;
    DataChunk out;
    for (;;) {
      ASSIGN_OR_ASSERT_FAIL(bool, more, TestNextChunk(expand, &ctx, &out, 16));
      if (!more) break;
      for (size_t i = 0; i < out.Size(); ++i) {
        got.insert({out.RowAt(i)[1].AsInt64(), out.RowAt(i)[3].AsInt64()});
      }
    }
    EXPECT_EQ(got, (std::multiset<std::pair<int64_t, int64_t>>{
                       {10, 1}, {20, 1}, {20, 2}}));
  }

  // DHJ over a deferred source bound to an uncollated scan enables tuple
  // lookup.
  {
    const std::string prefix = "p3a_dhj_uncoll_" + RandomString();
    std::unique_ptr<Database> db = Database::Create(prefix).MoveValue();
    const ScopeExit cleanup([&] { db->DeleteAll(); });
    auto txn = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, table, db->CreateTable(txn, sc));
    auto scan = std::make_shared<ParallelTableScanSource>(&table, sc);
    auto deferred = std::make_shared<DeferredPipelineSource>("DhjDef");
    PipelineContext ctx(&txn, QueryMemoryGrant{}, 1);
    OocHashJoinSpec spec;
    spec.kind = JoinKind::kInner;
    spec.left_schema = spec.right_schema = sc;
    spec.left_cols = spec.right_cols = {0};
    auto jc = std::make_shared<OocHashJoinContext>(std::move(spec));
    auto state = std::make_shared<OocDhjState>(jc, std::nullopt, 2, 2, 0);
    auto lookup = std::make_shared<OocDhjLookupSource>(
        state, deferred, std::vector<std::shared_ptr<PipelineOperator>>{},
        "DhjLookupDef");
    EXPECT_TRUE(jc->probe_may_promote_ci);
    OocHashBuildSink build(jc, "DhjBDef");
    ASSERT_SUCCESS(build.Init(&ctx, 1));
    DataChunk bc(sc, 1);
    bc.Append(Row({Value(std::string("Foo")), Value(int64_t{1})}));
    ASSERT_SUCCESS(TestConsumeChunk(build, &ctx, 0, bc));
    ASSERT_SUCCESS(build.Finalize(&ctx).GetStatus());
    ASSERT_SUCCESS(deferred->Bind(scan, std::nullopt));
    ASSERT_SUCCESS(lookup->Open(&ctx));
    EXPECT_FALSE(jc->probe_may_promote_ci);
    EXPECT_TRUE(state->use_resident_tuple);
    ASSERT_SUCCESS(txn.PreCommit());
  }
}

TEST(PipelineP3aTest, ScalarBnljAllJoinKindsParityAcrossLazyAndProbe) {
  const Schema ls("l", {Column("lk", ValueType::kInt64),
                        Column("lv", ValueType::kVarChar)});
  const Schema rs("r", {Column("rk", ValueType::kInt64),
                        Column("rv", ValueType::kVarChar)});

  auto output_schema_for = [&](JoinKind kind) -> Schema {
    if (IsSemiOrAntiJoinKind(kind)) return ls;
    if (kind == JoinKind::kMark) {
      return ls + Schema("m", {Column("mk", ValueType::kInt64)});
    }
    return ls + rs;
  };
  auto make_ctx = [&](JoinKind kind, Expression pred, bool mark_null_aware) {
    auto ctx = std::make_shared<OocCrossJoinContext>();
    ctx->kind = kind;
    ctx->left_width = 2;
    ctx->right_width = 2;
    ctx->left_schema = ls;
    ctx->right_schema = rs;
    ctx->combined_schema = ls + rs;
    ctx->output_schema = output_schema_for(kind);
    ctx->mark_null_aware = mark_null_aware;
    ctx->prefer_bnl = true;
    ctx->BindResidual(std::move(pred));
    return ctx;
  };
  auto sort_rows = [](std::vector<Row>* rows) {
    std::ranges::sort(*rows, [](const Row& a, const Row& b) {
      const size_t n = std::min(a.Count(), b.Count());
      for (size_t i = 0; i < n; ++i) {
        if (a[i].IsNull() != b[i].IsNull()) return !a[i].IsNull();
        if (a[i].IsNull()) continue;
        if (a[i].type != b[i].type) return a[i].type < b[i].type;
        if (a[i].type == ValueType::kInt64) {
          if (a[i].AsInt64() != b[i].AsInt64()) {
            return a[i].AsInt64() < b[i].AsInt64();
          }
        } else if (a[i].AsStringView() != b[i].AsStringView()) {
          return a[i].AsStringView() < b[i].AsStringView();
        }
      }
      return a.Count() < b.Count();
    });
  };
  auto drain_source = [&](PipelineSource& src, PipelineContext* pctx,
                          bool parallel, size_t workers,
                          size_t batch) -> StatusOr<std::vector<Row>> {
    std::vector<Row> out;
    if (parallel && src.SupportsParallelPull()) {
      RETURN_IF_FAIL(src.OpenParallel(pctx, workers));
      std::mutex mu;
      std::vector<Status> statuses(workers, Status::kSuccess);
      RunParallelTasks(workers, [&](size_t wid) {
        while (true) {
          TileArena a = MakePipelineWireArena();
          TileView t;
          auto got = src.NextTileParallel(pctx, wid, a, &t, batch);
          if (!got.HasValue()) {
            statuses[wid] = got.GetStatus();
            return;
          }
          if (!got.Value()) break;
          std::scoped_lock lk(mu);
          for (uint32_t r = 0; r < t.Size(); ++r) {
            out.push_back(t.RowAt(r));
          }
        }
      });
      for (const Status& st : statuses) RETURN_IF_FAIL(st);
    } else {
      RETURN_IF_FAIL(src.Open(pctx));
      while (true) {
        TileArena a = MakePipelineWireArena();
        TileView t;
        ASSIGN_OR_RETURN(bool, got, src.NextTile(pctx, a, &t, batch));
        if (!got) break;
        for (uint32_t r = 0; r < t.Size(); ++r) {
          out.push_back(t.RowAt(r));
        }
      }
    }
    sort_rows(&out);
    return out;
  };
  auto run_lazy = [&](JoinKind kind, const std::vector<Row>& lrows,
                      const std::vector<Row>& rrows, const Expression& pred,
                      bool mark_na, bool parallel,
                      size_t batch) -> StatusOr<std::vector<Row>> {
    PipelineContext pctx(nullptr, QueryMemoryGrant{}, parallel ? 4 : 1);
    auto ctx = make_ctx(kind, pred, mark_na);
    OocLazyCrossJoinSource src(
        ctx, {std::make_shared<RowVectorSource>(lrows), {}, ls},
        {std::make_shared<RowVectorSource>(rrows), {}, rs});
    return drain_source(src, &pctx, parallel, parallel ? 4 : 1, batch);
  };
  auto run_probe = [&](JoinKind kind, const std::vector<Row>& lrows,
                       const std::vector<Row>& rrows, const Expression& pred,
                       bool parallel,
                       size_t batch) -> StatusOr<std::vector<Row>> {
    PipelineContext pctx(nullptr, QueryMemoryGrant{}, parallel ? 4 : 1);
    auto ctx = make_ctx(kind, pred, false);
    OocCrossJoinBuildSink build(ctx);
    RETURN_IF_FAIL(build.Init(&pctx, 1));
    auto rsrc = std::make_shared<RowVectorSource>(rrows);
    RETURN_IF_FAIL(rsrc->Open(&pctx));
    while (true) {
      TileArena a = MakePipelineWireArena();
      TileView t;
      ASSIGN_OR_RETURN(bool, got, rsrc->NextTile(&pctx, a, &t, 16));
      if (!got) break;
      RETURN_IF_FAIL(build.ConsumeTile(&pctx, 0, t));
    }
    RETURN_IF_FAIL(build.Finalize(&pctx).GetStatus());
    OocCrossJoinProbeSource src(
        ctx, {std::make_shared<RowVectorSource>(lrows), {}, ls});
    return drain_source(src, &pctx, parallel, parallel ? 4 : 1, batch);
  };

  std::vector<Row> left_nonempty;
  for (int64_t i = 0; i < 40; ++i) {
    Value k = (i % 7 == 0) ? Value() : Value(i % 5);
    Value s = (i % 11 == 0) ? Value() : Value("L_" + std::to_string(i));
    left_nonempty.push_back(Row({k, s}));
  }
  const std::vector<std::vector<Row>> left_cases = {
      {}, left_nonempty, {Row({Value(), Value()})}};
  const std::vector<std::vector<Row>> right_cases = {
      {},
      {Row({Value(int64_t{2}), Value("scalar_long_string_payload")})},
      {Row({Value(int64_t{99}), Value("no_match_long_string_payload")})},
      {Row({Value(), Value()})},
      {Row({Value(int64_t{2}), Value()})},
      {Row({Value(int64_t{2}), Value("r1")}),
       Row({Value(int64_t{2}), Value("r2")})},
      {Row({Value(int64_t{2}), Value("r1")}),
       Row({Value(int64_t{4}), Value("r2")})},
  };
  using enum BinaryOperation;
  const std::vector<Expression> preds = {
      nullptr,
      ConstantValueExp(Value(int64_t{1})),
      ConstantValueExp(Value(int64_t{0})),
      ConstantValueExp(Value()),
      BinaryExpressionExp(ColumnValueExp("lk"), kEquals, ColumnValueExp("rk")),
      BinaryExpressionExp(ColumnValueExp("lk"), kLessThan,
                          ColumnValueExp("rk")),
      BinaryExpressionExp(ColumnValueExp("lv"), kEquals, ColumnValueExp("rv")),
  };
  const std::vector<std::pair<JoinKind, bool>> kinds = {
      {JoinKind::kInner, false},        {JoinKind::kLeftOuter, false},
      {JoinKind::kRightOuter, false},   {JoinKind::kFullOuter, false},
      {JoinKind::kSemi, false},         {JoinKind::kAnti, false},
      {JoinKind::kNullAwareAnti, true}, {JoinKind::kMark, false},
      {JoinKind::kMark, true},          {JoinKind::kSingle, false},
  };

  for (const auto& [kind, mark_na] : kinds) {
    for (const auto& lrows : left_cases) {
      for (const auto& rrows : right_cases) {
        for (const auto& pred : preds) {
          SCOPED_TRACE(testing::Message()
                       << "kind=" << static_cast<int>(kind)
                       << " mark_na=" << mark_na << " l=" << lrows.size()
                       << " r=" << rrows.size());
          const bool supports_lazy =
              kind != JoinKind::kRightOuter && kind != JoinKind::kFullOuter;
          const bool supports_probe =
              kind != JoinKind::kMark && kind != JoinKind::kNullAwareAnti;
          StatusOr<std::vector<Row>> oracle = std::vector<Row>{};
          {
            auto& mb = ProcessMemoryBudget::Global();
            ScopeExit restore([&] { mb.SetTestAlwaysSpill(false); });
            mb.SetTestAlwaysSpill(true);
            oracle = supports_lazy
                         ? run_lazy(kind, lrows, rrows, pred, mark_na, false, 7)
                         : run_probe(kind, lrows, rrows, pred, false, 7);
          }
          for (const bool parallel : {false, true}) {
            if (supports_lazy) {
              for (const size_t batch : {size_t{3}, size_t{64}}) {
                auto got = run_lazy(kind, lrows, rrows, pred, mark_na, parallel,
                                    batch);
                ASSERT_EQ(got.HasValue(), oracle.HasValue());
                if (oracle.HasValue()) {
                  EXPECT_EQ(got.Value(), oracle.Value());
                } else {
                  EXPECT_EQ(got.GetStatus().GetCode(),
                            oracle.GetStatus().GetCode());
                }
              }
            }
            if (supports_probe) {
              auto got = run_probe(kind, lrows, rrows, pred, parallel, 7);
              ASSERT_EQ(got.HasValue(), oracle.HasValue());
              if (oracle.HasValue()) {
                EXPECT_EQ(got.Value(), oracle.Value());
              } else {
                EXPECT_EQ(got.GetStatus().GetCode(),
                          oracle.GetStatus().GetCode());
              }
            }
          }
        }
      }
    }
  }
}

// Deferred scalar-subquery checks (`CASE WHEN cnt > 1 THEN error(...)`) land
// in the residual of the INNER join with the subquery's 1-row aggregate. The
// volatile-but-pure `error()` must not push the join off the broadcast path,
// and a check over the other side is replayed only for the rows the
// vectorized conjuncts keep.
TEST(PipelineP3aTest, ScalarBnljDeferredErrorCheckStaysVectorized) {
  using enum BinaryOperation;
  const Schema ls(
      "l", {Column("lk", ValueType::kInt64), Column("lv", ValueType::kInt64)});
  const Schema rs("r", {Column("rv", ValueType::kInt64),
                        Column("rcnt", ValueType::kInt64)});
  auto check = [](const char* col, const char* message) {
    return CaseExpressionExp(
        {{BinaryExpressionExp(ColumnValueExp(col), kGreaterThan,
                              ConstantValueExp(Value(int64_t{1}))),
          FunctionCallExp("error",
                          {ConstantValueExp(Value(std::string(message)))})}},
        ConstantValueExp(Value(true)));
  };
  const Expression range = BinaryExpressionExp(
      ColumnValueExp("lk"), kLessThanEquals, ColumnValueExp("rv"));
  const Expression scalar_check =
      BinaryExpressionExp(range, kAnd, check("rcnt", "scalar check"));
  const Expression other_check =
      BinaryExpressionExp(scalar_check, kAnd, check("lv", "other check"));
  struct Result {
    StatusOr<std::vector<Row>> rows{std::vector<Row>{}};
    uint64_t row_conversions{0};
  };
  auto run = [&](const Expression& pred, const std::vector<Row>& lrows,
                 const std::vector<Row>& rrows, bool parallel) {
    auto ctx = std::make_shared<OocCrossJoinContext>();
    ctx->kind = JoinKind::kInner;
    ctx->left_width = 2;
    ctx->right_width = 2;
    ctx->left_schema = ls;
    ctx->right_schema = rs;
    ctx->combined_schema = ls + rs;
    ctx->output_schema = ls + rs;
    ctx->prefer_bnl = true;
    ctx->BindResidual(pred);
    PipelineContext pctx(nullptr, QueryMemoryGrant{}, parallel ? 4 : 1);
    OocLazyCrossJoinSource src(
        ctx, {std::make_shared<RowVectorSource>(lrows), {}, ls},
        {std::make_shared<RowVectorSource>(rrows), {}, rs});
    OocQueryMetrics metrics;
    std::mutex mu;
    std::vector<Row> out;
    Status status = Status::kSuccess;
    auto pull = [&](auto&& next) {
      while (true) {
        TileArena a = MakePipelineWireArena();
        TileView t;
        StatusOr<bool> got(false);
        {
          OocQueryScope scope(&metrics);
          got = next(a, &t);
        }
        std::scoped_lock lk(mu);
        if (!got.HasValue()) {
          status = got.GetStatus();
          return;
        }
        if (!got.Value()) return;
        for (uint32_t r = 0; r < t.Size(); ++r) out.push_back(t.RowAt(r));
      }
    };
    Result res;
    if (parallel) {
      EXPECT_TRUE(src.SupportsParallelPull());
      {
        OocQueryScope scope(&metrics);
        status = src.OpenParallel(&pctx, 4);
      }
      if (status.ok()) {
        RunParallelTasks(4, [&](size_t wid) {
          pull([&](TileArena& a, TileView* t) {
            return src.NextTileParallel(&pctx, wid, a, t, 64);
          });
        });
      }
    } else {
      {
        OocQueryScope scope(&metrics);
        status = src.Open(&pctx);
      }
      if (status.ok()) {
        pull([&](TileArena& a, TileView* t) {
          return src.NextTile(&pctx, a, t, 64);
        });
      }
    }
    res.row_conversions = metrics.row_conversions.load();
    std::ranges::sort(out, [](const Row& a, const Row& b) {
      return std::pair(a[0].AsInt64(), a[1].AsInt64()) <
             std::pair(b[0].AsInt64(), b[1].AsInt64());
    });
    if (status.ok()) {
      res.rows = std::move(out);
    } else {
      res.rows = status;
    }
    return res;
  };
  std::vector<Row> lrows;
  std::vector<Row> expected;
  for (int64_t i = 0; i < 3000; ++i) {
    const Value lk = i % 97 == 0 ? Value() : Value(i % 500);
    lrows.push_back(Row({lk, Value(i % 2)}));
    if (!lk.IsNull() && lk.AsInt64() <= 120) {
      expected.push_back(
          Row({lk, Value(i % 2), Value(int64_t{120}), Value(int64_t{1})}));
    }
  }
  std::ranges::sort(expected, [](const Row& a, const Row& b) {
    return std::pair(a[0].AsInt64(), a[1].AsInt64()) <
           std::pair(b[0].AsInt64(), b[1].AsInt64());
  });
  const std::vector<Row> one{Row({Value(int64_t{120}), Value(int64_t{1})})};
  const std::vector<Row> two{Row({Value(int64_t{120}), Value(int64_t{2})})};
  const std::vector<Row> null_bound{Row({Value(), Value(int64_t{1})})};
  const Row out_of_range({Value(int64_t{499}), Value(int64_t{1000})});
  std::vector<Row> loud = lrows;
  loud.push_back(out_of_range);

  for (const bool parallel : {false, true}) {
    const Result range_only = run(range, lrows, one, parallel);
    const Result folded = run(scalar_check, lrows, one, parallel);
    const Result replayed = run(other_check, lrows, one, parallel);
    const Result failed = run(scalar_check, lrows, two, parallel);
    const Result rejected = run(scalar_check, {out_of_range}, two, parallel);
    const Result no_left = run(scalar_check, {}, two, parallel);
    const Result null_rhs = run(scalar_check, lrows, null_bound, parallel);
    const Result suppressed = run(other_check, loud, one, parallel);
    const Result raised =
        run(other_check, {Row({Value(int64_t{3}), Value(int64_t{1000})})}, one,
            parallel);

    ASSERT_SUCCESS(range_only.rows.GetStatus());
    EXPECT_EQ(range_only.rows.Value(), expected);
    ASSERT_SUCCESS(folded.rows.GetStatus());
    EXPECT_EQ(folded.rows.Value(), expected);
    EXPECT_EQ(folded.row_conversions, range_only.row_conversions);
    ASSERT_SUCCESS(replayed.rows.GetStatus());
    EXPECT_EQ(replayed.rows.Value(), expected);
    EXPECT_EQ(replayed.row_conversions,
              range_only.row_conversions + expected.size());
    EXPECT_FALSE(failed.rows.HasValue());
    ASSERT_SUCCESS(rejected.rows.GetStatus());
    EXPECT_TRUE(rejected.rows.Value().empty());
    ASSERT_SUCCESS(no_left.rows.GetStatus());
    EXPECT_TRUE(no_left.rows.Value().empty());
    ASSERT_SUCCESS(null_rhs.rows.GetStatus());
    EXPECT_TRUE(null_rhs.rows.Value().empty());
    EXPECT_EQ(null_rhs.row_conversions, range_only.row_conversions);
    ASSERT_SUCCESS(suppressed.rows.GetStatus());
    EXPECT_EQ(suppressed.rows.Value(), expected);
    EXPECT_FALSE(raised.rows.HasValue());
  }
}

TEST(PipelineP3aTest, ScalarBnljLeftRowR11FoldNanCollationAndErrors) {
  using enum BinaryOperation;

  // 1-row left with R11-shaped mask/CASE/safe_add predicate (serial & parallel)
  {
    const Schema ls(
        "l", {Column("v", ValueType::kInt64), Column("c", ValueType::kInt64),
              Column("m", ValueType::kInt64)});
    const Schema rs("r", {Column("d", ValueType::kInt64)});
    const Expression bit1 = BinaryExpressionExp(
        FunctionCallExp("__bit_and",
                        {ColumnValueExp("m"), ConstantValueExp(Value(1))}),
        kNotEquals, ConstantValueExp(Value(0)));
    const Expression bit2 = BinaryExpressionExp(
        FunctionCallExp("__bit_and",
                        {ColumnValueExp("m"), ConstantValueExp(Value(0 + 2))}),
        kNotEquals, ConstantValueExp(Value(0)));
    const Expression safe_cmp = BinaryExpressionExp(
        ColumnValueExp("d"), kLessThanEquals,
        FunctionCallExp("safe_add",
                        {ColumnValueExp("v"), ConstantValueExp(Value(2))}));
    const Expression ovf_or_cmp = BinaryExpressionExp(
        BinaryExpressionExp(
            ColumnValueExp("v"), kGreaterThan,
            ConstantValueExp(Value(std::numeric_limits<int64_t>::max() - 2))),
        kOr, safe_cmp);
    const Expression pred = BinaryExpressionExp(
        bit1, kOr,
        CaseExpressionExp({{bit2, ovf_or_cmp}}, ConstantValueExp(Value(0))));
    std::vector<Row> rrows;
    for (int64_t d = 0; d < 2500; ++d) rrows.push_back(Row({Value(d)}));
    for (const Row& lrow :
         {Row({Value(int64_t{100}), Value(int64_t{1}), Value(int64_t{2})}),
          Row({Value(std::numeric_limits<int64_t>::max()), Value(int64_t{1}),
               Value(int64_t{2})}),
          Row({Value(int64_t{100}), Value(int64_t{2}), Value(int64_t{1})})}) {
      for (const bool parallel : {false, true}) {
        auto ctx = std::make_shared<OocCrossJoinContext>();
        ctx->kind = JoinKind::kInner;
        ctx->left_width = 3;
        ctx->right_width = 1;
        ctx->left_schema = ls;
        ctx->right_schema = rs;
        ctx->combined_schema = ls + rs;
        ctx->output_schema = ls + rs;
        ctx->prefer_bnl = true;
        ctx->BindResidual(pred);
        PipelineContext pctx(nullptr, QueryMemoryGrant{}, parallel ? 4 : 1);
        OocLazyCrossJoinSource src(
            ctx,
            {std::make_shared<RowVectorSource>(std::vector<Row>{lrow}), {}, ls},
            {std::make_shared<RowVectorSource>(rrows), {}, rs});
        size_t count = 0;
        if (parallel) {
          ASSERT_SUCCESS(src.OpenParallel(&pctx, 4));
          std::atomic<size_t> total{0};
          RunParallelTasks(4, [&](size_t wid) {
            while (true) {
              TileArena a = MakePipelineWireArena();
              TileView t;
              auto got = src.NextTileParallel(&pctx, wid, a, &t, 128);
              ASSERT_TRUE(got.HasValue());
              if (!got.Value()) break;
              total.fetch_add(t.Size());
            }
          });
          count = total.load();
        } else {
          ASSERT_SUCCESS(src.Open(&pctx));
          while (true) {
            TileArena a = MakePipelineWireArena();
            TileView t;
            ASSIGN_OR_ASSERT_FAIL(bool, got, src.NextTile(&pctx, a, &t, 128));
            if (!got) break;
            count += t.Size();
          }
        }
        const size_t expected = (lrow[2].AsInt64() == 1 ||
                                 lrow[0].AsInt64() > 9223372036854775805LL)
                                    ? 2500U
                                    : 103U;
        EXPECT_EQ(count, expected);
      }
    }
  }

  // Empty left must not open right on OocLazyCrossJoinSource even if right
  // errors or returns >1 rows.
  {
    struct NeverOpenSource final : PipelineSource {
      std::atomic<int>* opens;
      explicit NeverOpenSource(std::atomic<int>* o) : opens(o) {}
      Status Open(PipelineContext*) override {
        opens->fetch_add(1);
        return StatusError(StatusCode::kInvalidArgument, "should not open");
      }
      StatusOr<bool> NextTile(PipelineContext*, TileArena&, TileView*,
                              size_t) override {
        return false;
      }
      std::string Describe() const override { return "NeverOpen"; }
    };
    const Schema s("s", {Column("x", ValueType::kInt64)});
    for (const JoinKind kind :
         {JoinKind::kInner, JoinKind::kLeftOuter, JoinKind::kSingle,
          JoinKind::kSemi, JoinKind::kAnti}) {
      for (const bool parallel : {false, true}) {
        std::atomic<int> opens{0};
        auto ctx = std::make_shared<OocCrossJoinContext>();
        ctx->kind = kind;
        ctx->left_width = 1;
        ctx->right_width = 1;
        ctx->left_schema = s;
        ctx->right_schema = s;
        ctx->combined_schema = s + s;
        ctx->output_schema = IsSemiOrAntiJoinKind(kind) ? s : (s + s);
        ctx->BindResidual(ConstantValueExp(Value(int64_t{1})));
        PipelineContext pctx(nullptr, QueryMemoryGrant{}, parallel ? 2 : 1);
        OocLazyCrossJoinSource src(
            ctx, {std::make_shared<RowVectorSource>(std::vector<Row>{}), {}, s},
            {std::make_shared<NeverOpenSource>(&opens), {}, s});
        if (parallel && src.SupportsParallelPull()) {
          ASSERT_SUCCESS(src.OpenParallel(&pctx, 2));
          RunParallelTasks(2, [&](size_t wid) {
            TileArena a = MakePipelineWireArena();
            TileView t;
            auto got = src.NextTileParallel(&pctx, wid, a, &t, 16);
            EXPECT_TRUE(got.HasValue());
            EXPECT_FALSE(got.Value());
          });
        } else {
          ASSERT_SUCCESS(src.Open(&pctx));
          TileArena a = MakePipelineWireArena();
          TileView t;
          auto got = src.NextTile(&pctx, a, &t, 16);
          EXPECT_TRUE(got.HasValue());
          EXPECT_FALSE(got.Value());
        }
        EXPECT_EQ(opens.load(), 0);
      }
    }
  }

  // IEEE NaN, -0.0/+0.0, and NOT(x < y) semantics.
  {
    const Schema ls("l", {Column("x", ValueType::kDouble)});
    const Schema rs("r", {Column("y", ValueType::kDouble)});
    const double nan = std::numeric_limits<double>::quiet_NaN();
    const std::vector<Row> lrows{Row({Value(nan)}), Row({Value(-0.0)}),
                                 Row({Value(0.0)}), Row({Value(2.0)})};
    const std::vector<Row> rrows{Row({Value(-0.0)})};
    const Expression eq =
        BinaryExpressionExp(ColumnValueExp("x"), kEquals, ColumnValueExp("y"));
    const Expression not_lt =
        UnaryExpressionExp(BinaryExpressionExp(ColumnValueExp("x"), kLessThan,
                                               ColumnValueExp("y")),
                           UnaryOperation::kNot);
    for (const Expression& pred : {eq, not_lt}) {
      auto run_one = [&](bool spill) {
        auto& mb = ProcessMemoryBudget::Global();
        ScopeExit restore([&] { mb.SetTestAlwaysSpill(false); });
        mb.SetTestAlwaysSpill(spill);
        auto ctx = std::make_shared<OocCrossJoinContext>();
        ctx->kind = JoinKind::kInner;
        ctx->left_width = 1;
        ctx->right_width = 1;
        ctx->left_schema = ls;
        ctx->right_schema = rs;
        ctx->combined_schema = ls + rs;
        ctx->output_schema = ls + rs;
        ctx->BindResidual(pred);
        PipelineContext pctx(nullptr, QueryMemoryGrant{}, 1);
        OocLazyCrossJoinSource src(
            ctx, {std::make_shared<RowVectorSource>(lrows), {}, ls},
            {std::make_shared<RowVectorSource>(rrows), {}, rs});
        EXPECT_EQ(src.Open(&pctx), Status::kSuccess);
        size_t cnt = 0;
        while (true) {
          TileArena a = MakePipelineWireArena();
          TileView t;
          auto got = src.NextTile(&pctx, a, &t, 16);
          EXPECT_TRUE(got.HasValue());
          if (!got.HasValue() || !got.Value()) break;
          cnt += t.Size();
        }
        return cnt;
      };
      EXPECT_EQ(run_one(false), run_one(true));
    }
  }

  // Error suppression: (1/y = 1) AND FALSE suppressed in INNER, throws in LEFT;
  // (1/x = y) with x=0, y=NULL throws in NULL_AWARE_ANTI and INNER.
  {
    const Schema ls("l", {Column("x", ValueType::kInt64)});
    const Schema rs("r", {Column("y", ValueType::kInt64)});
    const Expression div_y = BinaryExpressionExp(
        ConstantValueExp(Value(int64_t{1})), kDivide, ColumnValueExp("y"));
    const Expression pred_suppress = BinaryExpressionExp(
        BinaryExpressionExp(div_y, kEquals,
                            ConstantValueExp(Value(int64_t{1}))),
        kAnd, ConstantValueExp(Value(int64_t{0})));
    auto eval_status = [&](JoinKind kind, const std::vector<Row>& lrows,
                           const std::vector<Row>& rrows,
                           const Expression& pred) -> Status {
      auto ctx = std::make_shared<OocCrossJoinContext>();
      ctx->kind = kind;
      ctx->left_width = 1;
      ctx->right_width = 1;
      ctx->left_schema = ls;
      ctx->right_schema = rs;
      ctx->combined_schema = ls + rs;
      ctx->output_schema = IsSemiOrAntiJoinKind(kind) ? ls : (ls + rs);
      ctx->BindResidual(pred);
      PipelineContext pctx(nullptr, QueryMemoryGrant{}, 1);
      OocLazyCrossJoinSource src(
          ctx, {std::make_shared<RowVectorSource>(lrows), {}, ls},
          {std::make_shared<RowVectorSource>(rrows), {}, rs});
      RETURN_IF_FAIL(src.Open(&pctx));
      while (true) {
        TileArena a = MakePipelineWireArena();
        TileView t;
        auto got = src.NextTile(&pctx, a, &t, 16);
        if (!got.HasValue()) return got.GetStatus();
        if (!got.Value()) break;
      }
      return Status::kSuccess;
    };
    const std::vector<Row> l1{Row({Value(int64_t{1})})};
    const std::vector<Row> r0{Row({Value(int64_t{0})})};
    EXPECT_EQ(eval_status(JoinKind::kInner, l1, r0, pred_suppress),
              Status::kSuccess);
    EXPECT_NE(eval_status(JoinKind::kLeftOuter, l1, r0, pred_suppress),
              Status::kSuccess);
    EXPECT_EQ(eval_status(JoinKind::kLeftOuter, {}, r0, pred_suppress),
              Status::kSuccess);

    const Expression div_x_eq_y = BinaryExpressionExp(
        BinaryExpressionExp(ConstantValueExp(Value(int64_t{1})), kDivide,
                            ColumnValueExp("x")),
        kEquals, ColumnValueExp("y"));
    const std::vector<Row> lx0{Row({Value(int64_t{0})})};
    const std::vector<Row> rnull{Row({Value()})};
    EXPECT_NE(eval_status(JoinKind::kNullAwareAnti, lx0, rnull, div_x_eq_y),
              Status::kSuccess);
    EXPECT_NE(eval_status(JoinKind::kInner, lx0, rnull, div_x_eq_y),
              Status::kSuccess);
  }

  // Collation parity: und:ci matches case-insensitively and preserves NULL
  // collation conflict vs explicit binary.
  {
    const uint8_t ci = static_cast<uint8_t>(Collation::kCaseInsensitive);
    const uint8_t bin = static_cast<uint8_t>(Collation::kBinary);
    auto make_col = [](std::string name, uint8_t coll) {
      Column c(std::move(name), ValueType::kVarChar);
      c.SetCollation(coll);
      return c;
    };
    const Schema ls("l", {make_col("a", ci)});
    const Schema rs("r", {make_col("b", ci)});
    const Expression eq =
        BinaryExpressionExp(ColumnValueExp("a"), kEquals, ColumnValueExp("b"));
    const std::vector<Row> lrows{
        Row({Value(std::string("Alice")).WithCollation(ci)}),
        Row({Value(std::string("bob")).WithCollation(ci)})};
    const std::vector<Row> rrows{
        Row({Value(std::string("ALICE")).WithCollation(ci)})};
    auto ctx = std::make_shared<OocCrossJoinContext>();
    ctx->kind = JoinKind::kInner;
    ctx->left_width = 1;
    ctx->right_width = 1;
    ctx->left_schema = ls;
    ctx->right_schema = rs;
    ctx->combined_schema = ls + rs;
    ctx->output_schema = ls + rs;
    ctx->BindResidual(eq);
    PipelineContext pctx(nullptr, QueryMemoryGrant{}, 1);
    OocLazyCrossJoinSource src(
        ctx, {std::make_shared<RowVectorSource>(lrows), {}, ls},
        {std::make_shared<RowVectorSource>(rrows), {}, rs});
    ASSERT_SUCCESS(src.Open(&pctx));
    size_t matched = 0;
    while (true) {
      TileArena a = MakePipelineWireArena();
      TileView t;
      ASSIGN_OR_ASSERT_FAIL(bool, got, src.NextTile(&pctx, a, &t, 16));
      if (!got) break;
      matched += t.Size();
    }
    EXPECT_EQ(matched, 1U);

    // und:ci vs binary column matches baseline AlwaysSpill behavior.
    const Schema rs_bin("r", {make_col("b", bin)});
    for (const std::vector<Row>& rr :
         {std::vector<Row>{
              Row({Value(std::string("ALICE")).WithCollation(bin)})},
          std::vector<Row>{Row({Value()})}}) {
      auto run_coll = [&](bool spill) -> Status {
        auto& mb = ProcessMemoryBudget::Global();
        ScopeExit restore([&] { mb.SetTestAlwaysSpill(false); });
        mb.SetTestAlwaysSpill(spill);
        auto c2 = std::make_shared<OocCrossJoinContext>();
        c2->kind = JoinKind::kInner;
        c2->left_width = 1;
        c2->right_width = 1;
        c2->left_schema = ls;
        c2->right_schema = rs_bin;
        c2->combined_schema = ls + rs_bin;
        c2->output_schema = ls + rs_bin;
        c2->BindResidual(eq);
        PipelineContext pc2(nullptr, QueryMemoryGrant{}, 1);
        OocLazyCrossJoinSource s2(
            c2, {std::make_shared<RowVectorSource>(lrows), {}, ls},
            {std::make_shared<RowVectorSource>(rr), {}, rs_bin});
        RETURN_IF_FAIL(s2.Open(&pc2));
        while (true) {
          TileArena a = MakePipelineWireArena();
          TileView t;
          auto got = s2.NextTile(&pc2, a, &t, 16);
          if (!got.HasValue()) return got.GetStatus();
          if (!got.Value()) break;
        }
        return Status::kSuccess;
      };
      EXPECT_EQ(run_coll(false).GetCode(), run_coll(true).GetCode());
    }
  }

  // kNullRowIndex and duplicate selection entries preserve scalar broadcast and
  // partial-match LEFT/MARK/ANTI semantics.
  {
    const Schema ls("l", {Column("x", ValueType::kInt64)});
    const Schema rs("r", {Column("y", ValueType::kInt64)});
    struct NullDupSelSource final : PipelineSource {
      Schema s;
      bool done{false};
      explicit NullDupSelSource(Schema sc) : s(std::move(sc)) {}
      Status Open(PipelineContext*) override {
        done = false;
        return Status::kSuccess;
      }
      StatusOr<bool> NextTile(PipelineContext*, TileArena& arena, TileView* out,
                              size_t) override {
        if (done) return false;
        done = true;
        TileBuilder b;
        b.Reset(arena, s, 2, false, true);
        RETURN_IF_FAIL(b.AppendRow(Row({Value(int64_t{10})})));
        RETURN_IF_FAIL(b.AppendRow(Row({Value(int64_t{20})})));
        RETURN_IF_FAIL(b.Finish(out));
        ASSIGN_OR_RETURN(uint32_t*, sel,
                         arena.AllocTypedPadded<uint32_t>(4, false));
        sel[0] = 0;
        sel[1] = kNullRowIndex;
        sel[2] = 0;
        sel[3] = 1;
        out->SetSelection(sel, 4);
        return true;
      }
      std::string Describe() const override { return "NullDupSel"; }
    };
    const Expression eq =
        BinaryExpressionExp(ColumnValueExp("x"), kEquals, ColumnValueExp("y"));
    for (const JoinKind kind : {JoinKind::kInner, JoinKind::kLeftOuter,
                                JoinKind::kAnti, JoinKind::kMark}) {
      auto run_sel = [&](bool spill) -> std::vector<Row> {
        auto& mb = ProcessMemoryBudget::Global();
        ScopeExit restore([&] { mb.SetTestAlwaysSpill(false); });
        mb.SetTestAlwaysSpill(spill);
        auto ctx = std::make_shared<OocCrossJoinContext>();
        ctx->kind = kind;
        ctx->left_width = 1;
        ctx->right_width = 1;
        ctx->left_schema = ls;
        ctx->right_schema = rs;
        ctx->combined_schema = ls + rs;
        ctx->output_schema =
            kind == JoinKind::kAnti
                ? ls
                : (kind == JoinKind::kMark
                       ? ls + Schema("m", {Column("mk", ValueType::kInt64)})
                       : ls + rs);
        ctx->BindResidual(eq);
        PipelineContext pctx(nullptr, QueryMemoryGrant{}, 1);
        OocLazyCrossJoinSource src(
            ctx, {std::make_shared<NullDupSelSource>(ls), {}, ls},
            {std::make_shared<RowVectorSource>(
                 std::vector<Row>{Row({Value(int64_t{10})})}),
             {},
             rs});
        EXPECT_EQ(src.Open(&pctx), Status::kSuccess);
        std::vector<Row> rows;
        while (true) {
          TileArena a = MakePipelineWireArena();
          TileView t;
          auto got = src.NextTile(&pctx, a, &t, 16);
          EXPECT_TRUE(got.HasValue());
          if (!got.HasValue() || !got.Value()) break;
          for (uint32_t i = 0; i < t.Size(); ++i) rows.push_back(t.RowAt(i));
        }
        return rows;
      };
      EXPECT_EQ(run_sel(false), run_sel(true));
    }
  }

  // Parallel RIGHT/FULL 1-row unmatched right row emission is exact (once on
  // 0 matches / empty left, zero times on >=1 match) and supports re-open.
  {
    const Schema ls("l", {Column("lk", ValueType::kInt64)});
    const Schema rs("r", {Column("rk", ValueType::kInt64)});
    const Expression eq = BinaryExpressionExp(ColumnValueExp("lk"), kEquals,
                                              ColumnValueExp("rk"));
    for (const JoinKind kind : {JoinKind::kRightOuter, JoinKind::kFullOuter}) {
      for (const int64_t rval : {int64_t{999}, int64_t{15}}) {
        for (const bool empty_left : {false, true}) {
          std::vector<Row> lrows;
          if (!empty_left) {
            for (int64_t i = 0; i < 64; ++i) lrows.push_back(Row({Value(i)}));
          }
          auto ctx = std::make_shared<OocCrossJoinContext>();
          ctx->kind = kind;
          ctx->left_width = 1;
          ctx->right_width = 1;
          ctx->left_schema = ls;
          ctx->right_schema = rs;
          ctx->combined_schema = ls + rs;
          ctx->output_schema = ls + rs;
          ctx->BindResidual(eq);
          PipelineContext pctx(nullptr, QueryMemoryGrant{}, 4);
          OocCrossJoinBuildSink build(ctx);
          ASSERT_SUCCESS(build.Init(&pctx, 1));
          auto rsrc = std::make_shared<RowVectorSource>(
              std::vector<Row>{Row({Value(rval)})});
          ASSERT_SUCCESS(rsrc->Open(&pctx));
          TileArena ba = MakePipelineWireArena();
          TileView bt;
          ASSIGN_OR_ASSERT_FAIL(bool, bgot, rsrc->NextTile(&pctx, ba, &bt, 4));
          ASSERT_TRUE(bgot);
          ASSERT_SUCCESS(build.ConsumeTile(&pctx, 0, bt));
          ASSERT_SUCCESS(build.Finalize(&pctx).GetStatus());
          struct ReopenableRowSource final : PipelineSource {
            std::vector<Row> rows;
            std::shared_ptr<RowVectorSource> cur;
            explicit ReopenableRowSource(std::vector<Row> r)
                : rows(std::move(r)),
                  cur(std::make_shared<RowVectorSource>(rows)) {}
            bool SupportsParallelPull() const noexcept override { return true; }
            Status Open(PipelineContext* c) override {
              cur = std::make_shared<RowVectorSource>(rows);
              return cur->Open(c);
            }
            Status OpenParallel(PipelineContext* c, size_t n) override {
              cur = std::make_shared<RowVectorSource>(rows);
              return cur->OpenParallel(c, n);
            }
            StatusOr<bool> NextTile(PipelineContext* c, TileArena& a,
                                    TileView* o, size_t m) override {
              return cur->NextTile(c, a, o, m);
            }
            StatusOr<bool> NextTileParallel(PipelineContext* c, size_t w,
                                            TileArena& a, TileView* o,
                                            size_t m) override {
              return cur->NextTileParallel(c, w, a, o, m);
            }
            std::string Describe() const override { return "Reopenable"; }
          };
          OocCrossJoinProbeSource probe(
              ctx, {std::make_shared<ReopenableRowSource>(lrows), {}, ls});
          ASSERT_TRUE(probe.SupportsParallelPull());
          for (int round = 0; round < 2; ++round) {
            ASSERT_SUCCESS(probe.OpenParallel(&pctx, 4));
            std::atomic<size_t> total{0};
            std::atomic<size_t> unmatched_right{0};
            RunParallelTasks(4, [&](size_t wid) {
              while (true) {
                TileArena a = MakePipelineWireArena();
                TileView t;
                auto got = probe.NextTileParallel(&pctx, wid, a, &t, 8);
                ASSERT_TRUE(got.HasValue());
                if (!got.Value()) break;
                for (uint32_t r = 0; r < t.Size(); ++r) {
                  total.fetch_add(1);
                  const Row row = t.RowAt(r);
                  if (row[0].IsNull() && !row[1].IsNull() &&
                      row[1].AsInt64() == rval) {
                    unmatched_right.fetch_add(1);
                  }
                }
              }
            });
            const bool expect_match = !empty_left && rval == 15;
            EXPECT_EQ(unmatched_right.load(), expect_match ? 0U : 1U);
            if (kind == JoinKind::kRightOuter) {
              EXPECT_EQ(total.load(), 1U);
            } else {
              EXPECT_EQ(total.load(), lrows.size() + (expect_match ? 0U : 1U));
            }
          }
        }
      }
    }
  }
}

TEST(PipelineP3aTest, ConsumeTryGrowAvoidsFalseSpillAndRespectsGuards) {
  auto& mb = ProcessMemoryBudget::Global();
  const ScopeExit reset_mb([&] { mb.ResetForTest(0); });
  mb.ResetForTest(/*limit_bytes=*/size_t{256} << 20, 0, 0,
                  /*check_rss_pressure=*/false);
  const pipeline_p3b_test::TestKnobsGuard no_override(0, false);

  const Schema in_sc(
      "t", {Column("k", ValueType::kInt64), Column("v", ValueType::kInt64)});
  const Schema out_sc(
      "g", {Column("k", ValueType::kInt64), Column("c", ValueType::kInt64),
            Column("s", ValueType::kInt64)});
  constexpr size_t kInitGrant = size_t{256} << 10;
  constexpr int64_t kGroups = 8192;

  enum class Mode {
    kGrowOk1T,
    kGrowOk4T,
    kGrowDeniedCap,
    kNoAutoGrow,
    kOpOverride,
    kAlwaysSpill,
  };
  for (const Mode mode :
       {Mode::kGrowOk1T, Mode::kGrowOk4T, Mode::kGrowDeniedCap,
        Mode::kNoAutoGrow, Mode::kOpOverride, Mode::kAlwaysSpill}) {
    SCOPED_TRACE(static_cast<int>(mode));
    const size_t workers = (mode == Mode::kGrowOk4T) ? 4U : 1U;
    const std::string cap_str = std::to_string(kInitGrant);
    std::optional<ScopedEnvVar> cap_guard;
    if (mode == Mode::kGrowDeniedCap) {
      cap_guard.emplace("TINYLAMB_QUERY_MEMORY_BYTES", cap_str.c_str());
    }
    std::optional<pipeline_p3b_test::TestKnobsGuard> knob_guard;
    if (mode == Mode::kOpOverride) {
      knob_guard.emplace(kInitGrant, false);
    } else if (mode == Mode::kAlwaysSpill) {
      knob_guard.emplace(0, true);
    }
    const size_t acquire_bytes =
        (mode == Mode::kOpOverride) ? (size_t{16} << 20) : kInitGrant;
    QueryMemoryCoordinator coord(&mb);
    ASSIGN_OR_ASSERT_FAIL(QueryMemoryGrant, grant,
                          coord.AcquireGrant(acquire_bytes, kInitGrant, 50));
    if (mode != Mode::kNoAutoGrow) {
      grant.EnableAutoGrow(true);
    }
    PipelineContext ctx(nullptr, std::move(grant), workers);
    OocGroupAggSink sink(
        in_sc, {ColumnValueExp("k")},
        std::vector<Expression>{
            AggregateExpressionExp(AggregationType::kCount,
                                   ColumnValueExp("*")),
            AggregateExpressionExp(AggregationType::kSum, ColumnValueExp("v"))},
        out_sc);

    ASSERT_SUCCESS(sink.Init(&ctx, workers));
    const size_t before_grant = ctx.grant.GrantedBytes();
    if (workers == 1U) {
      DataChunk chunk(in_sc, 1024);
      for (int64_t k = 0; k < kGroups; ++k) {
        chunk.Append(Row({Value(k * 1009), Value(k)}));
        if (chunk.Size() == 1024 || k + 1 == kGroups) {
          ASSERT_SUCCESS(TestConsumeChunk(sink, &ctx, 0, chunk));
          chunk.Reset(in_sc, 1024);
        }
      }
    } else {
      ASSERT_SUCCESS(RunParallelTasks(workers, [&](size_t wid) {
        OocQueryScope scope(&ctx.ooc_metrics, &ctx.grant);
        DataChunk chunk(in_sc, 1024);
        for (int64_t k = 0; k < kGroups; ++k) {
          chunk.Append(
              Row({Value(k * 1009), Value(k + static_cast<int64_t>(wid))}));
          if (chunk.Size() == 1024 || k + 1 == kGroups) {
            ASSERT_SUCCESS(TestConsumeChunk(sink, &ctx, wid, chunk));
            chunk.Reset(in_sc, 1024);
          }
        }
      }));
    }
    ASSERT_SUCCESS(sink.Combine(&ctx));
    const uint64_t spill_after_combine = ctx.spill_store.Stats().bytes_written;
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<PipelineSource>, src,
                          sink.Finalize(&ctx));
    const uint64_t spill_after_finalize = ctx.spill_store.Stats().bytes_written;

    if (mode == Mode::kGrowOk1T || mode == Mode::kGrowOk4T) {
      EXPECT_GT(ctx.grant.GrantedBytes(), before_grant);
      EXPECT_EQ(spill_after_combine, 0U);
      EXPECT_EQ(spill_after_finalize, 0U);
    } else if (mode == Mode::kGrowDeniedCap || mode == Mode::kNoAutoGrow ||
               mode == Mode::kOpOverride) {
      EXPECT_EQ(ctx.grant.GrantedBytes(), before_grant);
      EXPECT_GT(spill_after_combine, 0U);
    } else {
      // Single-worker Combine() returns without finalizing the partitioner;
      // with Zstd outer framing these 8192 rows stay buffered until Finalize().
      EXPECT_GT(spill_after_finalize, 0U);
    }

    ASSERT_SUCCESS(src->Open(&ctx));
    std::vector<bool> seen(kGroups, false);
    for (;;) {
      DataChunk out;
      ASSIGN_OR_ASSERT_FAIL(bool, more, TestNextChunk(*src, &ctx, &out, 513));
      if (!more) break;
      for (size_t r = 0; r < out.Size(); ++r) {
        const Row row = out.RowAt(r);
        ASSERT_EQ(row[0].AsInt64() % 1009, 0);
        const int64_t k = row[0].AsInt64() / 1009;
        ASSERT_GE(k, 0);
        ASSERT_LT(k, kGroups);
        EXPECT_FALSE(seen[k]);
        seen[k] = true;
        EXPECT_EQ(row[1].AsInt64(), static_cast<int64_t>(workers));
        const int64_t expected_sum =
            k * static_cast<int64_t>(workers) +
            static_cast<int64_t>(workers * (workers - 1) / 2);
        EXPECT_EQ(row[2].AsInt64(), expected_sum);
      }
    }
    EXPECT_EQ(std::ranges::count(seen, true), kGroups);
    src.reset();
    EXPECT_EQ(ctx.grant.UsedBytes(), 0U);
  }

  // ExactF64Sum::Wide allocations stay accounted and accurate when growing.
  {
    const Schema dsc(
        "t", {Column("k", ValueType::kInt64), Column("v", ValueType::kDouble)});
    constexpr int64_t kWideGroups = 2048;
    const size_t wide_init =
        std::max<size_t>(kInitGrant, ExactF64Sum::WideBufferBytes() * 64);
    QueryMemoryCoordinator coord(&mb);
    ASSIGN_OR_ASSERT_FAIL(QueryMemoryGrant, grant,
                          coord.AcquireGrant(wide_init, wide_init, 50));
    grant.EnableAutoGrow(true);
    PipelineContext ctx(nullptr, std::move(grant), 1);
    OocQueryScope scope(&ctx.ooc_metrics, &ctx.grant);
    OocGroupAggSink sink(dsc, {ColumnValueExp("k")},
                         std::vector<Expression>{AggregateExpressionExp(
                             AggregationType::kSum, ColumnValueExp("v"))},
                         dsc);

    ASSERT_SUCCESS(sink.Init(&ctx, 1));
    const size_t before_grant = ctx.grant.GrantedBytes();
    DataChunk chunk(dsc, 1024);
    for (int64_t k = 0; k < kWideGroups; ++k) {
      chunk.Append(Row({Value(k * 1009), Value(1e20)}));
      chunk.Append(Row({Value(k * 1009), Value(1.0)}));
      chunk.Append(Row({Value(k * 1009), Value(-1e20)}));
      if (chunk.Size() >= 1000 || k + 1 == kWideGroups) {
        ASSERT_SUCCESS(TestConsumeChunk(sink, &ctx, 0, chunk));
        chunk.Reset(dsc, 1024);
      }
    }
    ASSERT_SUCCESS(sink.Combine(&ctx));
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<PipelineSource>, src,
                          sink.Finalize(&ctx));

    EXPECT_GT(ctx.grant.GrantedBytes(), before_grant);
    EXPECT_EQ(ctx.spill_store.Stats().bytes_written, 0U);
    ASSERT_SUCCESS(src->Open(&ctx));
    std::vector<bool> seen(kWideGroups, false);
    for (;;) {
      DataChunk out;
      ASSIGN_OR_ASSERT_FAIL(bool, more, TestNextChunk(*src, &ctx, &out, 257));
      if (!more) break;
      for (size_t r = 0; r < out.Size(); ++r) {
        const Row row = out.RowAt(r);
        const int64_t k = row[0].AsInt64() / 1009;
        ASSERT_GE(k, 0);
        ASSERT_LT(k, kWideGroups);
        EXPECT_FALSE(seen[k]);
        seen[k] = true;
        EXPECT_DOUBLE_EQ(row[1].AsDouble(), 1.0);
      }
    }
    EXPECT_EQ(std::ranges::count(seen, true), kWideGroups);
    src.reset();
    EXPECT_EQ(ctx.grant.UsedBytes(), 0U);
  }
}

TEST(PipelineP3aTest, FinalizeGroupJoinParallelColumnarSemantics) {
  struct VecSrc final : PipelineSource {
    VecSrc(std::vector<Row> r, Schema s)
        : rows_(std::move(r)), schema_(std::move(s)) {}
    Status Open(PipelineContext*) override {
      idx_ = 0;
      return Status::kSuccess;
    }
    StatusOr<bool> NextTile(PipelineContext*, TileArena& arena, TileView* out,
                            size_t max_rows) override {
      if (idx_ >= rows_.size()) return false;
      out->Reset();
      const size_t take = std::min(max_rows, rows_.size() - idx_);
      DataChunk tmp(schema_, take);
      for (size_t i = 0; i < take; ++i) tmp.Append(rows_[idx_++]);
      RETURN_IF_FAIL(TileViewFromDataChunk(tmp, arena, out));
      return true;
    }
    [[nodiscard]] bool SupportsParallelPull() const noexcept override {
      return true;
    }
    Status OpenParallel(PipelineContext*, size_t wc) override {
      wc_ = std::max<size_t>(1, wc);
      next_.assign(wc_, 0);
      for (size_t w = 0; w < wc_; ++w) next_[w] = w;
      return Status::kSuccess;
    }
    StatusOr<bool> NextTileParallel(PipelineContext*, size_t wid,
                                    TileArena& arena, TileView* out,
                                    size_t max_rows) override {
      if (wid >= next_.size() || next_[wid] >= rows_.size()) return false;
      out->Reset();
      DataChunk tmp(schema_, max_rows);
      size_t emitted = 0;
      while (emitted < max_rows && next_[wid] < rows_.size()) {
        tmp.Append(rows_[next_[wid]]);
        next_[wid] += wc_;
        ++emitted;
      }
      if (emitted == 0) return false;
      RETURN_IF_FAIL(TileViewFromDataChunk(tmp, arena, out));
      return true;
    }
    [[nodiscard]] std::string Describe() const override { return "VecSrc"; }
    std::vector<Row> rows_;
    Schema schema_;
    size_t idx_{0};
    size_t wc_{1};
    std::vector<size_t> next_;
  };

  auto run_gj = [](JoinKind kind, bool build_left, const Schema& left_sc,
                   const Schema& right_sc, const std::vector<slot_t>& lcols,
                   const std::vector<slot_t>& rcols,
                   const std::vector<Row>& left_rows,
                   const std::vector<Row>& right_rows,
                   const std::vector<Expression>& group_keys,
                   const std::vector<slot_t>& build_key_cols,
                   const std::vector<Expression>& aggs, const Schema& agg_sc,
                   size_t workers, uint64_t* fast_rows,
                   size_t* groups_emitted) -> std::vector<Row> {
    std::vector<Row> result;
    QueryMemoryCoordinator coord(&ProcessMemoryBudget::Global());
    constexpr size_t kGrant = size_t{64} << 20;
    auto grant_or = coord.AcquireGrant(kGrant, size_t{1} << 20, 50);
    EXPECT_TRUE(grant_or.HasValue());
    PipelineContext ctx(nullptr, grant_or.MoveValue(), workers);
    ctx.effective_dop = workers;
    OocQueryScope root_scope(&ctx.ooc_metrics, &ctx.grant);
    {
      OocHashJoinSpec spec;
      spec.left_cols = lcols;
      spec.right_cols = rcols;
      spec.left_schema = left_sc;
      spec.right_schema = right_sc;
      spec.kind = kind;
      spec.build_left = build_left;
      auto jc = std::make_shared<OocHashJoinContext>(std::move(spec));
      const Schema& build_sc = build_left ? left_sc : right_sc;
      const auto& build_rows = build_left ? left_rows : right_rows;
      const Schema& probe_sc = build_left ? right_sc : left_sc;
      const auto& probe_rows = build_left ? right_rows : left_rows;
      {
        OocHashBuildSink build(jc);
        EXPECT_SUCCESS(build.Init(&ctx, 1));
        DataChunk bchunk(build_sc, 1024);
        for (size_t i = 0; i < build_rows.size(); ++i) {
          bchunk.Append(build_rows[i]);
          if (bchunk.Size() == 1024 || i + 1 == build_rows.size()) {
            EXPECT_SUCCESS(TestConsumeChunk(build, &ctx, 0, bchunk));
            bchunk.Reset(build_sc, 1024);
          }
        }
        EXPECT_SUCCESS(build.Combine(&ctx));
        EXPECT_TRUE(build.Finalize(&ctx).HasValue());
      }
      auto psrc = std::make_shared<VecSrc>(probe_rows, probe_sc);
      auto probe = std::make_shared<OocAdaptiveHashProbeSource>(
          jc, psrc, std::vector<std::shared_ptr<PipelineOperator>>{},
          "GjParProbe");
      probe->EnableBuildRowIdEmission(true);
      std::vector<Column> joined_cols;
      for (size_t i = 0; i < left_sc.ColumnCount(); ++i)
        joined_cols.push_back(left_sc.GetColumn(i));
      for (size_t i = 0; i < right_sc.ColumnCount(); ++i)
        joined_cols.push_back(right_sc.GetColumn(i));
      const Schema joined_sc("j", joined_cols);
      const bool allow_null_pad =
          kind == JoinKind::kFullOuter ||
          (kind == JoinKind::kLeftOuter && !build_left) ||
          (kind == JoinKind::kRightOuter && build_left);
      OocGroupAggSink agg(joined_sc, group_keys, aggs, agg_sc, "GjParAgg");
      agg.SetGroupJoinSource(jc, probe, build_key_cols,
                             kind == JoinKind::kInner, allow_null_pad);
      EXPECT_SUCCESS(agg.Init(&ctx, workers));
      if (workers > 1) {
        EXPECT_SUCCESS(probe->OpenParallel(&ctx, workers));
        EXPECT_SUCCESS(RunParallelTasks(workers, [&](size_t wid) {
          OocQueryScope wscope(&ctx.ooc_metrics, &ctx.grant);
          DataChunk batch(joined_sc, 128);
          for (;;) {
            auto has = TestNextChunkParallel(*probe, &ctx, wid, &batch, 128);
            EXPECT_TRUE(has.HasValue());
            if (!has.HasValue() || !has.Value()) break;
            EXPECT_SUCCESS(TestConsumeChunk(agg, &ctx, wid, batch));
            batch.Reset();
          }
        }));
      } else {
        EXPECT_SUCCESS(probe->Open(&ctx));
        DataChunk batch(joined_sc, 128);
        for (;;) {
          auto has = TestNextChunk(*probe, &ctx, &batch, 128);
          EXPECT_TRUE(has.HasValue());
          if (!has.HasValue() || !has.Value()) break;
          EXPECT_SUCCESS(TestConsumeChunk(agg, &ctx, 0, batch));
          batch.Reset();
        }
      }
      EXPECT_SUCCESS(agg.Combine(&ctx));
      auto out_or = agg.Finalize(&ctx);
      EXPECT_TRUE(out_or.HasValue()) << out_or.GetStatus().GetMessage();
      if (fast_rows != nullptr) *fast_rows = agg.GroupJoinFastRows();
      if (groups_emitted != nullptr) {
        *groups_emitted = agg.GroupJoinGroupsEmitted();
      }
      auto out_src = out_or.MoveValue();
      // Drop jc and probe before reading output to ensure copied key lifetime.
      probe.reset();
      jc.reset();
      EXPECT_SUCCESS(out_src->Open(&ctx));
      DataChunk obatch(agg_sc, 257);
      for (;;) {
        auto has = TestNextChunk(*out_src, &ctx, &obatch, 257);
        EXPECT_TRUE(has.HasValue());
        if (!has.HasValue() || !has.Value()) break;
        for (size_t r = 0; r < obatch.Size(); ++r) {
          result.push_back(obatch.RowAt(r));
        }
        obatch.Reset();
      }
    }
    EXPECT_EQ(ctx.grant.UsedBytes(), 0U);
    return result;
  };

  auto& mb = ProcessMemoryBudget::Global();
  const ScopeExit reset_mb([&] { mb.ResetForTest(0); });
  const bool env_always_spill = mb.AlwaysSpillEnabled();
  mb.ResetForTest(/*limit_bytes=*/size_t{256} << 20, 0, 0,
                  /*check_rss_pressure=*/false);
  mb.SetTestAlwaysSpill(env_always_spill);

  // 5000 build rows exercise both parallel merge and parallel columnar emit,
  // including unmatched LEFT groups, NULL probe values, ExactF64Sum wide
  // cancellation, and long (>12B) ANY_VALUE strings across 4 workers.
  constexpr int64_t kBuildRows = 5000;
  const Schema dim_sc("d", {Column("id", ValueType::kInt64)});
  const Schema fact_sc(
      "f",
      {Column("did", ValueType::kInt64), Column("vi", ValueType::kInt64),
       Column("vd", ValueType::kDouble), Column("vs", ValueType::kVarChar)});
  const Schema agg_sc(
      "a",
      {Column("id", ValueType::kInt64), Column("c_star", ValueType::kInt64),
       Column("c_vi", ValueType::kInt64), Column("s_vi", ValueType::kInt64),
       Column("s_vd", ValueType::kDouble),
       Column("any_s", ValueType::kVarChar)});
  const std::vector<Expression> aggs{
      AggregateExpressionExp(AggregationType::kCount, nullptr),
      AggregateExpressionExp(AggregationType::kCount, ColumnValueExp("vi")),
      AggregateExpressionExp(AggregationType::kSum, ColumnValueExp("vi")),
      AggregateExpressionExp(AggregationType::kSum, ColumnValueExp("vd")),
      AggregateExpressionExp(AggregationType::kAnyValue, ColumnValueExp("vs"))};
  std::vector<Row> dim_rows;
  dim_rows.reserve(kBuildRows);
  for (int64_t i = 0; i < kBuildRows; ++i) {
    dim_rows.push_back(Row({Value(i)}));
  }
  std::vector<Row> fact_rows;
  for (int64_t i = 0; i < kBuildRows; ++i) {
    if (i % 3 == 0) continue;  // unmatched LEFT group
    const std::string tag =
        (i % 2 == 0) ? ("long-arena-payload-" + std::to_string(i)) : "short";
    fact_rows.push_back(Row({Value(i), Value(i), Value(1e20), Value()}));
    fact_rows.push_back(
        Row({Value(i), Value(), Value(1.0), Value(std::string(tag))}));
    fact_rows.push_back(
        Row({Value(i), Value(2 * i), Value(-1e20), Value(std::string(tag))}));
  }

  for (const bool force_spill : {false, true}) {
    if (!force_spill && env_always_spill) continue;
    SCOPED_TRACE(force_spill ? "always_spill" : "in_memory");
    const pipeline_p3b_test::TestKnobsGuard knobs(0, force_spill);
    uint64_t fast = 0;
    size_t emitted = 0;
    auto out = run_gj(JoinKind::kLeftOuter, true, dim_sc, fact_sc, {0}, {0},
                      dim_rows, fact_rows, {ColumnValueExp("id")}, {0}, aggs,
                      agg_sc, 4, &fast, &emitted);

    ASSERT_EQ(out.size(), static_cast<size_t>(kBuildRows));
    if (!force_spill) {
      EXPECT_GT(fast, 0U);
      EXPECT_EQ(emitted, static_cast<size_t>(kBuildRows));
    }
    std::ranges::sort(out, [](const Row& a, const Row& b) {
      return a[0].AsInt64() < b[0].AsInt64();
    });
    for (int64_t i = 0; i < kBuildRows; ++i) {
      const Row& r = out[static_cast<size_t>(i)];
      ASSERT_EQ(r[0].AsInt64(), i);
      if (i % 3 == 0) {
        EXPECT_EQ(r[1].AsInt64(), 1);
        EXPECT_EQ(r[2].AsInt64(), 0);
        EXPECT_TRUE(r[3].IsNull());
        EXPECT_TRUE(r[4].IsNull());
        EXPECT_TRUE(r[5].IsNull());
      } else {
        EXPECT_EQ(r[1].AsInt64(), 3);
        EXPECT_EQ(r[2].AsInt64(), 2);
        EXPECT_EQ(r[3].AsInt64(), 3 * i);
        EXPECT_DOUBLE_EQ(r[4].AsDouble(), 1.0);
        const std::string expected_tag =
            (i % 2 == 0) ? ("long-arena-payload-" + std::to_string(i))
                         : "short";
        EXPECT_EQ(r[5].value.varchar_value, expected_tag);
      }
    }
  }

  // NULL-pad slot (probe-preserved LEFT OUTER) + und:ci long build keys across
  // multiple workers.
  {
    Column ci_col("k", ValueType::kVarChar);
    ci_col.SetCollation(static_cast<uint8_t>(Collation::kCaseInsensitive));
    const Schema cd_sc("cd", {ci_col});
    Column pci_col("pk", ValueType::kVarChar);
    pci_col.SetCollation(static_cast<uint8_t>(Collation::kCaseInsensitive));
    const Schema cf_sc("cf", {pci_col, Column("v", ValueType::kInt64)});
    const Schema ca_sc("ca", {ci_col, Column("s", ValueType::kInt64)});
    auto ci_val = [](const std::string& s) {
      Value v{std::string(s)};
      v.SetCollation(static_cast<uint8_t>(Collation::kCaseInsensitive));
      return v;
    };
    std::vector<Row> b_rows;
    std::vector<Row> p_rows;
    for (int i = 0; i < 64; ++i) {
      const std::string base = "RegionKeyPrefix_" + std::to_string(i);
      std::string upper = base;
      std::ranges::transform(upper, upper.begin(), [](unsigned char c) {
        return static_cast<char>(c >= 'a' && c <= 'z' ? c - 'a' + 'A' : c);
      });
      b_rows.push_back(Row({ci_val(base)}));
      p_rows.push_back(Row({ci_val(upper), Value(int64_t{i})}));
      p_rows.push_back(Row({ci_val(base), Value(int64_t{100 + i})}));
    }
    p_rows.push_back(
        Row({ci_val("NoSuchBuildKey_Unmatched"), Value(int64_t{7})}));
    p_rows.push_back(Row({Value(), Value(int64_t{13})}));

    auto out = run_gj(
        JoinKind::kLeftOuter, /*build_left=*/false, cf_sc, cd_sc, {0}, {0},
        p_rows, b_rows, {ColumnValueExp("k")}, {0},
        {AggregateExpressionExp(AggregationType::kSum, ColumnValueExp("v"))},
        ca_sc, 4, nullptr, nullptr);

    ASSERT_EQ(out.size(), 65U);
    int64_t null_sum = 0;
    bool saw_null = false;
    std::map<std::string, int64_t> by_key;
    for (const Row& r : out) {
      if (r[0].IsNull()) {
        EXPECT_FALSE(saw_null);
        saw_null = true;
        null_sum = r[1].AsInt64();
      } else {
        by_key[std::string(r[0].value.varchar_value)] = r[1].AsInt64();
      }
    }
    EXPECT_TRUE(saw_null);
    EXPECT_EQ(null_sum, 20);
    for (int i = 0; i < 64; ++i) {
      EXPECT_EQ(by_key["RegionKeyPrefix_" + std::to_string(i)], 100 + 2 * i);
    }
  }
}

TEST(PipelineP3aTest, ParallelLSTableScanMultiWorkerConcurrentWritesNoAbort) {
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create("p3a_lstable_mvcc_" + RandomString()));
  const ScopeExit cleanup([&] { db->DeleteAll(); });
  const Schema schema(
      "t", {Column("k", ValueType::kInt64), Column("v", ValueType::kInt64)});
  constexpr size_t kInitialRows = 2048;
  constexpr size_t kWorkers = 4;
  std::vector<RowPosition> positions;
  positions.reserve(kInitialRows);
  Table table;
  {
    auto seed = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, created, db->CreateTable(seed, schema));
    table = std::move(created);
    for (size_t i = 0; i < kInitialRows; ++i) {
      ASSIGN_OR_ASSERT_FAIL(
          RowPosition, pos,
          table.Insert(seed.txn_, Row({Value(static_cast<int64_t>(i)),
                                       Value(static_cast<int64_t>(i * 10))})));
      positions.push_back(pos);
    }
    ASSERT_SUCCESS(seed.PreCommit());
  }

  // Deterministic multi-worker check: worker 0 stops mid-block (cursor > 0),
  // workers 1..3 have not started yet, foreign writers commit INSERT/UPDATE/
  // DELETE and hold an uncommitted intent, then all workers drain concurrently.
  {
    auto reader = db->BeginReadOnlyContext();
    const auto store = BuildLSTableStore(reader.txn_, table);
    ASSERT_NE(store, nullptr);
    ASSERT_FALSE(store->is_block_lazy);
    ASSERT_GT(store->blocks.front().row_count, 16U);
    const relational_detail::ColumnarSnapshotGuard snap{
        table.LayoutGeneration(), table.FirstPageId()};
    ASSERT_TRUE(snap.AllVisible(table, reader.txn_));

    PipelineContext rctx(&reader, QueryMemoryGrant{}, kWorkers);
    ParallelTableScanSource scan(&table, schema);
    ASSERT_SUCCESS(scan.OpenParallel(&rctx, kWorkers));

    std::vector<std::atomic<int>> counts(kInitialRows);
    for (auto& c : counts) c.store(0, std::memory_order_relaxed);
    DataChunk first_batch;
    ASSIGN_OR_ASSERT_FAIL(
        bool, got_first,
        TestNextChunkParallel(scan, &rctx, 0, &first_batch, 16));
    ASSERT_TRUE(got_first);
    ASSERT_EQ(first_batch.Size(), 16U);
    for (size_t r = 0; r < first_batch.Size(); ++r) {
      const int64_t k = first_batch.RowAt(r)[0].AsInt64();
      const int64_t v = first_batch.RowAt(r)[1].AsInt64();
      ASSERT_GE(k, 0);
      ASSERT_LT(static_cast<size_t>(k), kInitialRows);
      EXPECT_EQ(v, k * 10);
      counts[static_cast<size_t>(k)].fetch_add(1, std::memory_order_relaxed);
    }

    auto writer = db->BeginContext();
    for (int64_t i = 0; i < 256; ++i) {
      ASSERT_SUCCESS(
          table
              .Insert(writer.txn_,
                      Row({Value(static_cast<int64_t>(kInitialRows) + i),
                           Value(-999)}))
              .GetStatus());
    }
    ASSERT_SUCCESS(table
                       .Update(writer.txn_, positions[17],
                               Row({Value(int64_t{17}), Value(int64_t{-1})}))
                       .GetStatus());
    ASSERT_SUCCESS(table.Delete(writer.txn_, positions[kInitialRows - 1]));
    ASSERT_SUCCESS(writer.PreCommit());

    auto pending = db->BeginContext();
    ASSERT_SUCCESS(
        table.Insert(pending.txn_, Row({Value(int64_t{999999}), Value(-2)}))
            .GetStatus());

    std::atomic<size_t> failures{0};
    std::atomic<size_t> bad_values{0};
    ASSERT_SUCCESS(RunParallelTasks(kWorkers, [&](size_t wid) {
      DataChunk batch;
      for (;;) {
        auto more = TestNextChunkParallel(scan, &rctx, wid, &batch, 37);
        if (!more.HasValue()) {
          failures.fetch_add(1, std::memory_order_relaxed);
          return;
        }
        if (!more.Value()) break;
        for (size_t r = 0; r < batch.Size(); ++r) {
          const int64_t k = batch.RowAt(r)[0].AsInt64();
          const int64_t v = batch.RowAt(r)[1].AsInt64();
          if (k < 0 || static_cast<size_t>(k) >= kInitialRows || v != k * 10) {
            bad_values.fetch_add(1, std::memory_order_relaxed);
            continue;
          }
          counts[static_cast<size_t>(k)].fetch_add(1,
                                                   std::memory_order_relaxed);
        }
      }
    }));

    EXPECT_EQ(failures.load(), 0U);
    EXPECT_EQ(bad_values.load(), 0U);
    size_t exact_once = 0;
    for (size_t i = 0; i < kInitialRows; ++i) {
      if (counts[i].load(std::memory_order_relaxed) == 1) ++exact_once;
    }
    EXPECT_EQ(exact_once, kInitialRows);
    ASSERT_SUCCESS(scan.Reset(&rctx));
    ASSERT_SUCCESS(pending.Abort());
    ASSERT_SUCCESS(reader.Abort());
  }

  // Concurrent multi-worker stress across clean append-only snapshots
  // (including mid-block cursor == 1024 on 1024-row batches).
  constexpr int kTrials = 10;
  for (int trial = 0; trial < kTrials; ++trial) {
    ASSIGN_OR_ASSERT_FAIL(
        std::unique_ptr<Database>, sdb,
        Database::Create("p3a_lstable_stress_" + std::to_string(trial) + "_" +
                         RandomString()));
    const ScopeExit sclean([&] { sdb->DeleteAll(); });
    constexpr size_t kBase = 1536;
    Table stbl;
    {
      auto seed = sdb->BeginContext();
      ASSIGN_OR_ASSERT_FAIL(Table, created, sdb->CreateTable(seed, schema));
      stbl = std::move(created);
      for (size_t i = 0; i < kBase; ++i) {
        ASSERT_SUCCESS(
            stbl.Insert(seed.txn_, Row({Value(static_cast<int64_t>(i)),
                                        Value(static_cast<int64_t>(i * 3))}))
                .GetStatus());
      }
      ASSERT_SUCCESS(seed.PreCommit());
    }
    auto reader = sdb->BeginReadOnlyContext();
    const auto store = BuildLSTableStore(reader.txn_, stbl);
    ASSERT_NE(store, nullptr);
    ASSERT_FALSE(store->is_block_lazy);
    PipelineContext rctx(&reader, QueryMemoryGrant{}, kWorkers);
    ParallelTableScanSource scan(&stbl, schema);
    ASSERT_SUCCESS(scan.OpenParallel(&rctx, kWorkers));

    std::vector<std::atomic<int>> counts(kBase);
    for (auto& c : counts) c.store(0, std::memory_order_relaxed);
    std::atomic<size_t> scan_errors{0};
    std::atomic<size_t> bad_rows{0};
    ASSERT_SUCCESS(RunParallelTasks(kWorkers + 1, [&](size_t tid) {
      if (tid == kWorkers) {
        for (int b = 0; b < 4; ++b) {
          auto wctx = sdb->BeginContext();
          for (int j = 0; j < 64; ++j) {
            const int64_t k = static_cast<int64_t>(kBase) + b * 64 + j;
            if (!stbl.Insert(wctx.txn_, Row({Value(k), Value(-1)}))
                     .HasValue()) {
              break;
            }
          }
          (void)wctx.PreCommit();
        }
        return;
      }
      DataChunk batch;
      for (;;) {
        auto more =
            TestNextChunkParallel(scan, &rctx, tid, &batch, kDefaultVectorSize);
        if (!more.HasValue()) {
          scan_errors.fetch_add(1, std::memory_order_relaxed);
          return;
        }
        if (!more.Value()) break;
        for (size_t r = 0; r < batch.Size(); ++r) {
          const int64_t k = batch.RowAt(r)[0].AsInt64();
          const int64_t v = batch.RowAt(r)[1].AsInt64();
          if (k < 0 || static_cast<size_t>(k) >= kBase || v != k * 3) {
            bad_rows.fetch_add(1, std::memory_order_relaxed);
            continue;
          }
          counts[static_cast<size_t>(k)].fetch_add(1,
                                                   std::memory_order_relaxed);
        }
      }
    }));

    EXPECT_EQ(scan_errors.load(), 0U);
    EXPECT_EQ(bad_rows.load(), 0U);
    size_t exact = 0;
    for (size_t i = 0; i < kBase; ++i) {
      if (counts[i].load(std::memory_order_relaxed) == 1) ++exact;
    }
    EXPECT_EQ(exact, kBase);
    ASSERT_SUCCESS(scan.Reset(&rctx));
    ASSERT_SUCCESS(reader.Abort());
  }

  // Sliced single-block eager LSTable scan (!lstable_slices_.empty(),
  // n_blocks < 64 && total_rows >= 32768) survives concurrent commits across
  // both started and unstarted workers.
  {
    ASSIGN_OR_ASSERT_FAIL(
        std::unique_ptr<Database>, ldb,
        Database::Create("p3a_lstable_sliced_" + RandomString()));
    const ScopeExit lclean([&] { ldb->DeleteAll(); });
    const Schema key_schema("s", {Column("k", ValueType::kInt64)});
    constexpr size_t kSliceRows = 32768;
    {
      auto seed = ldb->BeginContext();
      ASSIGN_OR_ASSERT_FAIL(Table, st, ldb->CreateTable(seed, key_schema));
      for (size_t i = 0; i < kSliceRows; ++i) {
        ASSERT_SUCCESS(
            st.Insert(seed.txn_, Row({Value(static_cast<int64_t>(i))}))
                .GetStatus());
      }
      ASSERT_SUCCESS(seed.PreCommit());
    }
    {
      auto compact = ldb->BeginContext();
      ASSERT_SUCCESS(ldb->CompactTableToTlcs(compact, "s"));
      ASSERT_SUCCESS(compact.PreCommit());
    }
    auto reader = ldb->BeginReadOnlyContext();
    ASSIGN_OR_ASSERT_FAIL(Table, st, ldb->GetTable(reader, "s"));
    const auto store =
        GetOrBuildLSTableStore(reader.txn_, st, /*allow_lazy_build=*/true,
                               /*projection=*/nullptr,
                               /*allow_block_lazy=*/false);
    ASSERT_NE(store, nullptr);
    ASSERT_FALSE(store->is_block_lazy);
    ASSERT_LT(store->blocks.size(), 64U);
    PipelineContext rctx(&reader, QueryMemoryGrant{}, kWorkers);
    ParallelTableScanSource scan(&st, key_schema);
    ASSERT_SUCCESS(scan.OpenParallel(&rctx, kWorkers));

    std::vector<std::atomic<int>> counts(kSliceRows);
    for (auto& c : counts) c.store(0, std::memory_order_relaxed);
    DataChunk first_batch;
    ASSIGN_OR_ASSERT_FAIL(
        bool, got_first,
        TestNextChunkParallel(scan, &rctx, 0, &first_batch, 16));
    ASSERT_TRUE(got_first);
    for (size_t r = 0; r < first_batch.Size(); ++r) {
      const int64_t k = first_batch.RowAt(r)[0].AsInt64();
      ASSERT_GE(k, 0);
      ASSERT_LT(static_cast<size_t>(k), kSliceRows);
      counts[static_cast<size_t>(k)].fetch_add(1, std::memory_order_relaxed);
    }

    auto writer = ldb->BeginContext();
    for (int64_t i = 0; i < 64; ++i) {
      ASSERT_SUCCESS(
          st.Insert(writer.txn_,
                    Row({Value(static_cast<int64_t>(kSliceRows) + i)}))
              .GetStatus());
    }
    ASSERT_SUCCESS(writer.PreCommit());

    std::atomic<size_t> errors{0};
    std::atomic<size_t> bad{0};
    ASSERT_SUCCESS(RunParallelTasks(kWorkers, [&](size_t wid) {
      DataChunk batch;
      for (;;) {
        auto more =
            TestNextChunkParallel(scan, &rctx, wid, &batch, kDefaultVectorSize);
        if (!more.HasValue()) {
          errors.fetch_add(1, std::memory_order_relaxed);
          return;
        }
        if (!more.Value()) break;
        for (size_t r = 0; r < batch.Size(); ++r) {
          const int64_t k = batch.RowAt(r)[0].AsInt64();
          if (k < 0 || static_cast<size_t>(k) >= kSliceRows) {
            bad.fetch_add(1, std::memory_order_relaxed);
            continue;
          }
          counts[static_cast<size_t>(k)].fetch_add(1,
                                                   std::memory_order_relaxed);
        }
      }
    }));

    EXPECT_EQ(errors.load(), 0U);
    EXPECT_EQ(bad.load(), 0U);
    size_t exact_once = 0;
    for (size_t i = 0; i < kSliceRows; ++i) {
      if (counts[i].load(std::memory_order_relaxed) == 1) ++exact_once;
    }
    EXPECT_EQ(exact_once, kSliceRows);
    ASSERT_SUCCESS(scan.Reset(&rctx));
    ASSERT_SUCCESS(reader.Abort());
  }
}

TEST(PipelineP3aTest,
     ParallelLSTableScanRejectsInvalidContinuationAndGuardsDdl) {
  const Schema schema("t", {Column("k", ValueType::kInt64)});
  constexpr size_t kRows = 256;

  auto make_db = [&](const std::string& tag, std::unique_ptr<Database>* db_out,
                     Table* tbl_out) {
    ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                          Database::Create(tag + "_" + RandomString()));
    auto seed = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->CreateTable(seed, schema));
    for (size_t i = 0; i < kRows; ++i) {
      ASSERT_SUCCESS(
          tbl.Insert(seed.txn_, Row({Value(static_cast<int64_t>(i))}))
              .GetStatus());
    }
    ASSERT_SUCCESS(seed.PreCommit());
    *db_out = std::move(db);
    *tbl_out = std::move(tbl);
  };

  // Read-write transaction with own write mid-block stays fail-closed.
  {
    std::unique_ptr<Database> db;
    Table tbl;
    make_db("p3a_lstable_rw_own", &db, &tbl);
    ASSERT_NE(db, nullptr);
    const ScopeExit cleanup([&] { db->DeleteAll(); });
    auto rw = db->BeginContext();
    ASSERT_NE(BuildLSTableStore(rw.txn_, tbl), nullptr);
    PipelineContext ctx(&rw, QueryMemoryGrant{}, 1);
    ParallelTableScanSource scan(&tbl, schema);
    ASSERT_SUCCESS(scan.OpenParallel(&ctx, 1));
    DataChunk batch;
    ASSIGN_OR_ASSERT_FAIL(bool, first,
                          TestNextChunkParallel(scan, &ctx, 0, &batch, 7));
    ASSERT_TRUE(first);
    ASSERT_EQ(batch.Size(), 7U);

    ASSERT_SUCCESS(
        tbl.Insert(rw.txn_, Row({Value(int64_t{9999})})).GetStatus());
    EXPECT_EQ(
        TestNextChunkParallel(scan, &ctx, 0, &batch, 7).GetStatus().GetCode(),
        StatusCode::kConflicts);
    ASSERT_SUCCESS(scan.Reset(&ctx));
    ASSERT_SUCCESS(rw.Abort());
  }

  // Read-write transaction with foreign write mid-block also stays fail-closed
  // because TransactionWriteSet::empty() is non-atomic.
  {
    std::unique_ptr<Database> db;
    Table tbl;
    make_db("p3a_lstable_rw_foreign", &db, &tbl);
    ASSERT_NE(db, nullptr);
    const ScopeExit cleanup([&] { db->DeleteAll(); });
    auto rw = db->BeginContext();
    ASSERT_NE(BuildLSTableStore(rw.txn_, tbl), nullptr);
    PipelineContext ctx(&rw, QueryMemoryGrant{}, 1);
    ParallelTableScanSource scan(&tbl, schema);
    ASSERT_SUCCESS(scan.OpenParallel(&ctx, 1));
    DataChunk batch;
    ASSIGN_OR_ASSERT_FAIL(bool, first,
                          TestNextChunkParallel(scan, &ctx, 0, &batch, 7));
    ASSERT_TRUE(first);

    auto writer = db->BeginContext();
    ASSERT_SUCCESS(
        tbl.Insert(writer.txn_, Row({Value(int64_t{9999})})).GetStatus());
    ASSERT_SUCCESS(writer.PreCommit());
    EXPECT_EQ(
        TestNextChunkParallel(scan, &ctx, 0, &batch, 7).GetStatus().GetCode(),
        StatusCode::kConflicts);
    ASSERT_SUCCESS(scan.Reset(&ctx));
    ASSERT_SUCCESS(rw.Abort());
  }

  // Swapped or finished read-only transaction fails closed after a write.
  {
    std::unique_ptr<Database> db;
    Table tbl;
    make_db("p3a_lstable_ro_badtxn", &db, &tbl);
    ASSERT_NE(db, nullptr);
    const ScopeExit cleanup([&] { db->DeleteAll(); });
    auto ro1 = db->BeginReadOnlyContext();
    auto ro2 = db->BeginReadOnlyContext();
    ASSERT_NE(BuildLSTableStore(ro1.txn_, tbl), nullptr);
    PipelineContext ctx1(&ro1, QueryMemoryGrant{}, 1);
    PipelineContext ctx2(&ro2, QueryMemoryGrant{}, 1);
    ParallelTableScanSource scan(&tbl, schema);
    ASSERT_SUCCESS(scan.OpenParallel(&ctx1, 1));
    DataChunk batch;
    ASSIGN_OR_ASSERT_FAIL(bool, first,
                          TestNextChunkParallel(scan, &ctx1, 0, &batch, 7));
    ASSERT_TRUE(first);

    auto writer = db->BeginContext();
    ASSERT_SUCCESS(
        tbl.Insert(writer.txn_, Row({Value(int64_t{9999})})).GetStatus());
    ASSERT_SUCCESS(writer.PreCommit());
    EXPECT_EQ(
        TestNextChunkParallel(scan, &ctx2, 0, &batch, 7).GetStatus().GetCode(),
        StatusCode::kConflicts);

    ASSERT_SUCCESS(ro1.Abort());
    EXPECT_EQ(
        TestNextChunkParallel(scan, &ctx1, 0, &batch, 7).GetStatus().GetCode(),
        StatusCode::kConflicts);
    ASSERT_SUCCESS(scan.Reset(&ctx1));
    ASSERT_SUCCESS(ro2.Abort());
  }

  // TableLease blocks DROP TABLE quiescence until the scan resets; same-txn
  // DROP fails with kConflicts.
  {
    std::unique_ptr<Database> db;
    Table tbl;
    make_db("p3a_lstable_drop", &db, &tbl);
    ASSERT_NE(db, nullptr);
    const ScopeExit cleanup([&] { db->DeleteAll(); });
    auto ro = db->BeginReadOnlyContext();
    ASSERT_NE(BuildLSTableStore(ro.txn_, tbl), nullptr);
    PipelineContext ctx(&ro, QueryMemoryGrant{}, 1);
    ParallelTableScanSource scan(&tbl, schema);
    ASSERT_SUCCESS(scan.OpenParallel(&ctx, 1));
    DataChunk batch;
    ASSIGN_OR_ASSERT_FAIL(bool, first,
                          TestNextChunkParallel(scan, &ctx, 0, &batch, 7));
    ASSERT_TRUE(first);

    auto dropper = db->BeginContext();
    const auto inc = tbl.IncarnationState();
    ASSERT_NE(inc, nullptr);
    EXPECT_FALSE(inc->WaitForQuiescence(dropper.txn_.ID(),
                                        /*non_blocking=*/true));
    ASSERT_TRUE(inc->BeginDrop(dropper.txn_.ID()));
    size_t seen = batch.Size();
    for (;;) {
      ASSIGN_OR_ASSERT_FAIL(bool, more,
                            TestNextChunkParallel(scan, &ctx, 0, &batch, 37));
      if (!more) break;
      seen += batch.Size();
    }
    EXPECT_EQ(seen, kRows);
    inc->AbortDrop();
    ASSERT_SUCCESS(scan.Reset(&ctx));
    ASSERT_SUCCESS(ro.Abort());

    auto same_txn = db->BeginContext();
    PipelineContext same_ctx(&same_txn, QueryMemoryGrant{}, 1);
    ASSERT_SUCCESS(scan.OpenParallel(&same_ctx, 1));
    EXPECT_EQ(db->DropTable(same_txn, "t").GetCode(), StatusCode::kConflicts);
    ASSERT_SUCCESS(scan.Reset(&same_ctx));
    ASSERT_SUCCESS(same_txn.Abort());

    ASSERT_SUCCESS(db->DropTable(dropper, "t"));
    ASSERT_SUCCESS(dropper.PreCommit());
  }

  // Concurrent TRUNCATE TABLE (DELETE all rows) commits cleanly while a
  // read-only scan still finishes its exact pinned snapshot.
  {
    std::unique_ptr<Database> db;
    Table tbl;
    make_db("p3a_lstable_truncate", &db, &tbl);
    ASSERT_NE(db, nullptr);
    const ScopeExit cleanup([&] { db->DeleteAll(); });
    auto ro = db->BeginReadOnlyContext();
    ASSERT_NE(BuildLSTableStore(ro.txn_, tbl), nullptr);
    PipelineContext ctx(&ro, QueryMemoryGrant{}, 1);
    ParallelTableScanSource scan(&tbl, schema);
    ASSERT_SUCCESS(scan.OpenParallel(&ctx, 1));
    DataChunk batch;
    ASSIGN_OR_ASSERT_FAIL(bool, first,
                          TestNextChunkParallel(scan, &ctx, 0, &batch, 7));
    ASSERT_TRUE(first);
    size_t seen = batch.Size();

    SqlEngine engine(*db);
    auto trunc = db->BeginContext();
    auto trunc_res = engine.Execute(trunc, "TRUNCATE TABLE t");
    ASSERT_TRUE(trunc_res.HasValue()) << engine.LastError();
    trunc_res.Value().Drain();
    ASSERT_SUCCESS(trunc.PreCommit());

    for (;;) {
      ASSIGN_OR_ASSERT_FAIL(bool, more,
                            TestNextChunkParallel(scan, &ctx, 0, &batch, 37));
      if (!more) break;
      seen += batch.Size();
    }
    EXPECT_EQ(seen, kRows);
    ASSERT_SUCCESS(scan.Reset(&ctx));
    ASSERT_SUCCESS(ro.Abort());

    auto after = db->BeginReadOnlyContext();
    auto check_res = engine.Execute(after, "SELECT COUNT(*) FROM t");
    ASSERT_TRUE(check_res.HasValue()) << engine.LastError();
    const std::vector<Row> rows = check_res.Value().Collect();
    ASSERT_EQ(rows.size(), 1U);
    EXPECT_EQ(rows[0][0], Value(int64_t{0}));
    ASSERT_SUCCESS(after.Abort());
  }
}

TEST(PipelineP3aTest, ParallelLSTableScanLazyBlocksDirectTileAndMvcc) {
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create("p3a_lazy_direct_" + RandomString()));
  const ScopeExit cleanup([&] { db->DeleteAll(); });
  const Schema schema(
      "lazy_t",
      {Column("id", ValueType::kInt64), Column("dt", ValueType::kDate),
       Column("grp", ValueType::kInt64), Column("rle_k", ValueType::kInt64),
       Column("val", ValueType::kDouble), Column("tag", ValueType::kVarChar),
       Column("note", ValueType::kVarChar), Column("flag", ValueType::kInt64),
       Column("all_null_d", ValueType::kDouble)});
  constexpr int64_t kRows = 72000;
  constexpr std::array<const char*, 4> kTags{"alpha", "beta", "gamma", "delta"};
  auto make_row = [&](int64_t i) {
    Value dt = Value::DateFromDays(10000 + (i / 100));
    Value grp = (i % 17 == 0) ? Value() : Value(i % 64);
    Value rle_k = Value(i / 256);
    Value val;
    if (i % 13 == 0) {
      val = Value();
    } else if (i % 97 == 1) {
      val = Value(-0.0);
    } else if (i % 97 == 2) {
      val = Value(0.0);
    } else if (i % 97 == 3) {
      val = Value(std::numeric_limits<double>::quiet_NaN());
    } else if (i % 97 == 4) {
      val = Value(std::numeric_limits<double>::infinity());
    } else if (i % 97 == 5) {
      val = Value(-std::numeric_limits<double>::infinity());
    } else {
      val = Value(static_cast<double>((i % 200) - 100) * 0.25);
    }
    Value tag = (i % 19 == 0)
                    ? Value()
                    : Value(kTags[static_cast<size_t>(i % kTags.size())]);
    Value note = (i % 23 == 0)
                     ? Value()
                     : Value("long_out_of_line_payload_" + std::to_string(i));
    Value flag = (i % 11 == 0) ? Value() : Value(int64_t{i & 1});
    return Row({Value(i), std::move(dt), std::move(grp), std::move(rle_k),
                std::move(val), std::move(tag), std::move(note),
                std::move(flag), Value()});
  };
  {
    auto seed = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->CreateTable(seed, schema));
    for (int64_t i = 0; i < kRows; ++i) {
      ASSERT_SUCCESS(tbl.Insert(seed.txn_, make_row(i)).GetStatus());
    }
    ASSERT_SUCCESS(seed.PreCommit());
  }
  {
    auto compact = db->BeginContext();
    ASSERT_SUCCESS(db->CompactTableToTlcs(compact, "lazy_t"));
    ASSERT_SUCCESS(compact.PreCommit());
  }

  auto evict_caches = [](Table& tbl) {
    tbl.SetLSTableStore(nullptr);
    if (tbl.GetBackingTlcsStore() != nullptr) {
      (void)tbl.GetBackingTlcsStore()->EvictDecodedCacheForTest(SIZE_MAX);
    }
    (void)tbl.EvictIdleColumnarHeadroom(SIZE_MAX);
  };
  auto values_bit_equal = [](const Value& a, const Value& b) {
    if (a.IsNull() != b.IsNull() || a.type != b.type) return false;
    if (a.IsNull()) return true;
    if (a.type == ValueType::kDouble) {
      const double da = a.AsDouble();
      const double dbv = b.AsDouble();
      if (std::isnan(da) && std::isnan(dbv)) return true;
      return std::bit_cast<uint64_t>(da) == std::bit_cast<uint64_t>(dbv);
    }
    return a == b;
  };
  auto assert_rows_equal = [&](const Row& a, const Row& b, int64_t id) {
    ASSERT_EQ(a.Count(), b.Count()) << "id=" << id;
    for (size_t c = 0; c < a.Count(); ++c) {
      EXPECT_TRUE(values_bit_equal(a[c], b[c]))
          << "id=" << id << " col=" << c << " actual=" << a[c]
          << " expected=" << b[c];
    }
  };

  // 1. Selective filter with narrowed emit_slots_ (drops filter column dt)
  // keeps blocks lazy, prunes early blocks, and matches full-scan parity
  // including NULLs, -0.0, +0.0, NaN, +-Inf, dict/out-of-line VARCHAR, and
  // all-NULL DOUBLE.
  {
    auto ro = db->BeginReadOnlyContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->GetTable(ro, "lazy_t"));
    evict_caches(tbl);
    const auto lazy_store = GetOrBuildLSTableStore(
        ro.txn_, tbl, /*allow_lazy_build=*/true, /*projection=*/nullptr,
        /*allow_block_lazy=*/true);
    ASSERT_NE(lazy_store, nullptr);
    ASSERT_TRUE(lazy_store->is_block_lazy);
    const uint64_t gen = tbl.LayoutGeneration();
    const Expression pred = BinaryExpressionExp(
        ColumnValueExp("dt"), BinaryOperation::kGreaterThanEquals,
        ConstantValueExp(Value::DateFromDays(10680)));
    std::vector<Expression> clauses{pred};
    auto filter = relational_detail::CompileScanFilter(
        clauses, schema, nullptr, /*compile_residual=*/false);
    PipelineContext ctx(&ro, QueryMemoryGrant{}, 1);
    ParallelTableScanSource scan(&tbl, schema);
    scan.SetCapturePositions(false);
    scan.SetRowFilter(std::move(clauses), std::move(filter), {});
    ASSERT_TRUE(
        scan.BindOutputColumns({0, 2, 3, 4, 5, 6, 7, 8}, schema.ColumnCount()));
    ASSERT_SUCCESS(scan.OpenParallel(&ctx, 1));

    const auto dt_entry = tbl.GetCachedLSTableColumn(1, gen);
    ASSERT_NE(dt_entry, nullptr);
    ASSERT_TRUE(dt_entry->is_block_lazy);

    std::unordered_map<int64_t, Row> actual;
    TileArena arena(nullptr, TileArenaBilling::kExternallyAccounted);
    TileView tile;
    for (;;) {
      arena.Reset();
      ASSIGN_OR_ASSERT_FAIL(bool, got,
                            scan.NextTileParallel(&ctx, 0, arena, &tile, 1024));
      if (!got) break;
      ASSERT_TRUE(tile.Valid());
      ASSERT_EQ(tile.ColumnCount(), 8U);
      for (uint32_t r = 0; r < tile.Size(); ++r) {
        Row row = tile.RowAt(r);
        actual.emplace(row[0].AsInt64(), std::move(row));
      }
    }
    const auto val_entry = tbl.GetCachedLSTableColumn(4, gen);
    ASSERT_NE(val_entry, nullptr);
    EXPECT_TRUE(val_entry->is_block_lazy);
    EXPECT_GT(val_entry->LazyDecodedBlockCount(), 0U);
    EXPECT_LT(val_entry->LazyDecodedBlockCount(), val_entry->blocks.size());

    ASSERT_EQ(actual.size(), static_cast<size_t>(kRows - 68000));
    for (int64_t i = 68000; i < kRows; ++i) {
      const auto it = actual.find(i);
      ASSERT_NE(it, actual.end()) << "missing id=" << i;
      const Row full = make_row(i);
      Row expected({full[0], full[2], full[3], full[4], full[5], full[6],
                    full[7], full[8]});
      assert_rows_equal(it->second, expected, i);
    }
    ASSERT_SUCCESS(scan.Reset(&ctx));
    ASSERT_SUCCESS(ro.Abort());
  }

  // 2. Runtime filters (primary int + extra int + varchar) + uncovered peek +
  // capture_positions on lazy store, plus exact row-set parity.
  {
    auto ro = db->BeginReadOnlyContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->GetTable(ro, "lazy_t"));
    evict_caches(tbl);
    std::vector<IntegerPeekCompare> peeks{
        {.column = 1,
         .op = BinaryOperation::kGreaterThanEquals,
         .constant = 10680}};
    PipelineContext ctx(&ro, QueryMemoryGrant{}, 1);
    ParallelTableScanSource scan(&tbl, schema, std::nullopt, std::move(peeks));
    scan.SetCapturePositions(true);
    const auto rf_grp = RuntimeFilterBuilder::FromKeys({3, 19});
    const auto rf_flag = RuntimeFilterBuilder::FromKeys({1});
    StringRuntimeFilterBuilder vrf_b(/*case_insensitive=*/false);
    vrf_b.Observe("beta");
    vrf_b.Observe("delta");
    ASSERT_TRUE(scan.AttachRuntimeFilter(rf_grp, 2, ValueType::kInt64));
    ASSERT_TRUE(scan.AttachRuntimeFilter(rf_flag, 7, ValueType::kInt64));
    ASSERT_TRUE(
        scan.AttachRuntimeFilter(vrf_b.Build(), 5, ValueType::kVarChar));
    ASSERT_SUCCESS(scan.OpenParallel(&ctx, 1));

    std::unordered_map<int64_t, Row> actual;
    DataChunk batch;
    for (;;) {
      ASSIGN_OR_ASSERT_FAIL(bool, got,
                            TestNextChunkParallel(scan, &ctx, 0, &batch, 512));
      if (!got) break;
      for (size_t r = 0; r < batch.Size(); ++r) {
        EXPECT_NE(batch.PositionAt(r).page_id, RowPosition{}.page_id);
        Row row = batch.RowAt(r);
        actual.emplace(row[0].AsInt64(), std::move(row));
      }
    }
    size_t expected_cnt = 0;
    for (int64_t i = 68000; i < kRows; ++i) {
      if (i % 17 == 0 || i % 11 == 0 || i % 19 == 0) continue;
      if ((i % 64 != 3 && i % 64 != 19) || (i & 1) != 1) continue;
      const std::string_view tag = kTags[static_cast<size_t>(i % kTags.size())];
      if (tag != "beta" && tag != "delta") continue;
      ++expected_cnt;
      const auto it = actual.find(i);
      ASSERT_NE(it, actual.end()) << "missing id=" << i;
      assert_rows_equal(it->second, make_row(i), i);
    }
    EXPECT_EQ(actual.size(), expected_cnt);
    ASSERT_SUCCESS(scan.Reset(&ctx));
    ASSERT_SUCCESS(ro.Abort());
  }

  // 3. Multi-worker read-only MVCC continuation across concurrent foreign
  // INSERT/UPDATE/DELETE when lazy store is paused mid-block (and later blocks
  // are still undecoded).
  {
    auto ro = db->BeginReadOnlyContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->GetTable(ro, "lazy_t"));
    evict_caches(tbl);
    std::vector<IntegerPeekCompare> peeks{
        {.column = 0,
         .op = BinaryOperation::kGreaterThanEquals,
         .constant = 0}};
    constexpr size_t kWorkers = 4;
    PipelineContext rctx(&ro, QueryMemoryGrant{}, kWorkers);
    ParallelTableScanSource scan(&tbl, schema, std::nullopt, std::move(peeks));
    ASSERT_SUCCESS(scan.OpenParallel(&rctx, kWorkers));

    std::vector<std::atomic<int>> seen(static_cast<size_t>(kRows));
    for (auto& s : seen) s.store(0, std::memory_order_relaxed);
    DataChunk first;
    ASSIGN_OR_ASSERT_FAIL(bool, got_first,
                          TestNextChunkParallel(scan, &rctx, 0, &first, 37));
    ASSERT_TRUE(got_first);
    RowPosition first_pos = first.PositionAt(0);
    for (size_t r = 0; r < first.Size(); ++r) {
      const int64_t id = first.RowAt(r)[0].AsInt64();
      ASSERT_GE(id, 0);
      ASSERT_LT(id, kRows);
      seen[static_cast<size_t>(id)].fetch_add(1, std::memory_order_relaxed);
    }

    auto writer = db->BeginContext();
    ASSERT_SUCCESS(tbl.Insert(writer.txn_, make_row(kRows)).GetStatus());
    ASSERT_SUCCESS(tbl.Delete(writer.txn_, first_pos));
    ASSERT_SUCCESS(writer.PreCommit());

    std::atomic<size_t> errors{0};
    std::atomic<size_t> bad{0};
    ASSERT_SUCCESS(RunParallelTasks(kWorkers, [&](size_t wid) {
      DataChunk batch;
      for (;;) {
        auto res = TestNextChunkParallel(scan, &rctx, wid, &batch, 1024);
        if (!res.HasValue()) {
          errors.fetch_add(1, std::memory_order_relaxed);
          return;
        }
        if (!res.Value()) break;
        for (size_t r = 0; r < batch.Size(); ++r) {
          const int64_t id = batch.RowAt(r)[0].AsInt64();
          if (id < 0 || id >= kRows) {
            bad.fetch_add(1, std::memory_order_relaxed);
            continue;
          }
          seen[static_cast<size_t>(id)].fetch_add(1, std::memory_order_relaxed);
        }
      }
    }));
    EXPECT_EQ(errors.load(), 0U);
    EXPECT_EQ(bad.load(), 0U);
    size_t exact_once = 0;
    for (int64_t i = 0; i < kRows; ++i) {
      if (seen[static_cast<size_t>(i)].load(std::memory_order_relaxed) == 1) {
        ++exact_once;
      }
    }
    EXPECT_EQ(exact_once, static_cast<size_t>(kRows));
    ASSERT_SUCCESS(scan.Reset(&rctx));
    ASSERT_SUCCESS(ro.Abort());
  }

  // 4. Tile lifetime after source/context/store drop under tight columnar cap
  // forcing transient LSTableLazyDecodedBlock allocations.
  {
    ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, tdb,
                          Database::Create("p3a_lazy_pin_" + RandomString()));
    const ScopeExit tclean([&] { tdb->DeleteAll(); });
    {
      auto seed = tdb->BeginContext();
      ASSIGN_OR_ASSERT_FAIL(Table, tbl, tdb->CreateTable(seed, schema));
      for (int64_t i = 0; i < kRows; ++i) {
        ASSERT_SUCCESS(tbl.Insert(seed.txn_, make_row(i)).GetStatus());
      }
      ASSERT_SUCCESS(seed.PreCommit());
    }
    {
      auto compact = tdb->BeginContext();
      ASSERT_SUCCESS(tdb->CompactTableToTlcs(compact, "lazy_t"));
      ASSERT_SUCCESS(compact.PreCommit());
    }
    TileArena held_arena(nullptr, TileArenaBilling::kExternallyAccounted);
    TileView held_tile;
    {
      auto ro = tdb->BeginReadOnlyContext();
      ASSIGN_OR_ASSERT_FAIL(Table, tbl, tdb->GetTable(ro, "lazy_t"));
      evict_caches(tbl);
      const auto& budget_const = ProcessMemoryBudget::Global();
      auto& budget = ProcessMemoryBudget::Global();
      const size_t prev_cap = budget.ColumnarPoolLimit();
      const ScopeExit restore_cap(
          [&] { budget.SetColumnarPoolLimitForTest(prev_cap); });
      const std::vector<slot_t> proj{0, 1, 4, 5};
      const auto lazy_store =
          GetOrBuildLSTableStore(ro.txn_, tbl, /*allow_lazy_build=*/true, &proj,
                                 /*allow_block_lazy=*/true);
      ASSERT_NE(lazy_store, nullptr);
      ASSERT_TRUE(lazy_store->is_block_lazy);
      budget.SetColumnarPoolLimitForTest(budget_const.ColumnarUsed() + 64U);

      std::vector<IntegerPeekCompare> peeks{
          {.column = 0,
           .op = BinaryOperation::kGreaterThanEquals,
           .constant = 68000}};
      Schema proj_schema("lazy_t", {schema.GetColumn(0), schema.GetColumn(1),
                                    schema.GetColumn(4), schema.GetColumn(5)});
      auto ctx = std::make_unique<PipelineContext>(&ro, QueryMemoryGrant{}, 1);
      auto scan = std::make_unique<ParallelTableScanSource>(
          &tbl, proj_schema, proj, std::move(peeks));
      ASSERT_SUCCESS(scan->OpenParallel(ctx.get(), 1));
      ASSIGN_OR_ASSERT_FAIL(
          bool, got,
          scan->NextTileParallel(ctx.get(), 0, held_arena, &held_tile, 256));
      ASSERT_TRUE(got);
      ASSERT_GT(held_tile.Size(), 0U);
      ASSERT_TRUE(held_tile.Valid());
      ASSERT_SUCCESS(scan->Reset(ctx.get()));
      scan.reset();
      ctx.reset();
      evict_caches(tbl);
      ASSERT_SUCCESS(ro.Abort());
    }
    EXPECT_TRUE(held_tile.Valid());
    for (uint32_t r = 0; r < held_tile.Size(); ++r) {
      const Row row = held_tile.RowAt(r);
      const int64_t id = row[0].AsInt64();
      ASSERT_GE(id, 68000);
      ASSERT_LT(id, kRows);
      const Row full = make_row(id);
      assert_rows_equal(row, Row({full[0], full[1], full[4], full[5]}), id);
    }
  }

  // 5. Read-write transaction with own write mid-block stays fail-closed on
  // lazy store.
  {
    ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, rdb,
                          Database::Create("p3a_lazy_rw_" + RandomString()));
    const ScopeExit rclean([&] { rdb->DeleteAll(); });
    {
      auto seed = rdb->BeginContext();
      ASSIGN_OR_ASSERT_FAIL(Table, tbl, rdb->CreateTable(seed, schema));
      for (int64_t i = 0; i < kRows; ++i) {
        ASSERT_SUCCESS(tbl.Insert(seed.txn_, make_row(i)).GetStatus());
      }
      ASSERT_SUCCESS(seed.PreCommit());
    }
    {
      auto compact = rdb->BeginContext();
      ASSERT_SUCCESS(rdb->CompactTableToTlcs(compact, "lazy_t"));
      ASSERT_SUCCESS(compact.PreCommit());
    }
    auto rw = rdb->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, rdb->GetTable(rw, "lazy_t"));
    evict_caches(tbl);
    std::vector<IntegerPeekCompare> peeks{
        {.column = 0,
         .op = BinaryOperation::kGreaterThanEquals,
         .constant = 0}};
    PipelineContext ctx(&rw, QueryMemoryGrant{}, 1);
    ParallelTableScanSource scan(&tbl, schema, std::nullopt, std::move(peeks));
    ASSERT_SUCCESS(scan.OpenParallel(&ctx, 1));
    DataChunk first;
    ASSIGN_OR_ASSERT_FAIL(bool, got,
                          TestNextChunkParallel(scan, &ctx, 0, &first, 17));
    ASSERT_TRUE(got);
    ASSERT_SUCCESS(tbl.Insert(rw.txn_, make_row(kRows)).GetStatus());
    EXPECT_EQ(
        TestNextChunkParallel(scan, &ctx, 0, &first, 17).GetStatus().GetCode(),
        StatusCode::kConflicts);
    ASSERT_SUCCESS(scan.Reset(&ctx));
    ASSERT_SUCCESS(rw.Abort());
  }
}

TEST(PipelineP3aTest,
     ParallelLSTableScanDirectTileEncodingsZoneMapsAndLifetime) {
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create("p3a_direct_enc_" + RandomString()));
  const ScopeExit cleanup([&] { db->DeleteAll(); });

  // 1. Multi-slice null transition (borrowed flat -> owned with lazy null
  // bitmap), DOUBLE edge cases (-0.0, +0.0, NaN, +-Inf, all-NaN, all-+Inf,
  // all--Inf), ZoneMap envelopes, wide/narrow dict VARCHAR, and borrowed tile
  // lifetime after source/context/store drop.
  const Schema schema(
      "enc_t",
      {Column("id", ValueType::kInt64), Column("k", ValueType::kInt64),
       Column("dt", ValueType::kDate), Column("d_mix", ValueType::kDouble),
       Column("d_nan", ValueType::kDouble),
       Column("d_pinf", ValueType::kDouble),
       Column("d_ninf", ValueType::kDouble), Column("d_z", ValueType::kDouble),
       Column("tag_narrow", ValueType::kVarChar),
       Column("tag_wide", ValueType::kVarChar)});
  constexpr int64_t kRows = 2048;
  auto make_row = [](int64_t i) {
    const bool late_null = (i >= 1024 && (i % 7 == 0));
    Value k = late_null ? Value() : Value(i * 3 - 500);
    Value dt = late_null ? Value() : Value::DateFromDays(9000 + (i % 500));
    Value d_mix;
    if (late_null) {
      d_mix = Value();
    } else if (i % 53 == 0) {
      d_mix = Value(std::numeric_limits<double>::quiet_NaN());
    } else if (i % 53 == 1) {
      d_mix = Value(-0.0);
    } else if (i % 53 == 2) {
      d_mix = Value(0.0);
    } else if (i % 53 == 3) {
      d_mix = Value(std::numeric_limits<double>::infinity());
    } else if (i % 53 == 4) {
      d_mix = Value(-std::numeric_limits<double>::infinity());
    } else {
      d_mix = Value(static_cast<double>((i % 401) - 200) * 0.125);
    }
    Value d_nan = Value(std::numeric_limits<double>::quiet_NaN());
    Value d_pinf = Value(std::numeric_limits<double>::infinity());
    Value d_ninf = Value(-std::numeric_limits<double>::infinity());
    Value d_z = Value((i & 1) == 0 ? -0.0 : 0.0);
    Value tag_narrow =
        late_null ? Value() : Value("n_" + std::to_string(i % 5));
    Value tag_wide = late_null
                         ? Value()
                         : Value("wide_dict_entry_" + std::to_string(i % 320));
    return Row({Value(i), std::move(k), std::move(dt), std::move(d_mix),
                std::move(d_nan), std::move(d_pinf), std::move(d_ninf),
                std::move(d_z), std::move(tag_narrow), std::move(tag_wide)});
  };
  {
    auto seed = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->CreateTable(seed, schema));
    for (int64_t i = 0; i < kRows; ++i) {
      ASSERT_SUCCESS(tbl.Insert(seed.txn_, make_row(i)).GetStatus());
    }
    ASSERT_SUCCESS(seed.PreCommit());
  }

  auto bit_eq = [](const Value& a, const Value& b) {
    if (a.IsNull() != b.IsNull() || a.type != b.type) return false;
    if (a.IsNull()) return true;
    if (a.type == ValueType::kDouble) {
      const double da = a.AsDouble();
      const double dbv = b.AsDouble();
      if (std::isnan(da) && std::isnan(dbv)) return true;
      return std::bit_cast<uint64_t>(da) == std::bit_cast<uint64_t>(dbv);
    }
    return a == b;
  };

  for (const bool compacted : {false, true}) {
    if (compacted) {
      auto c = db->BeginContext();
      ASSERT_SUCCESS(db->CompactTableToTlcs(c, "enc_t"));
      ASSERT_SUCCESS(c.PreCommit());
    }
    // Dense unfiltered pull (exercises AppendBorrowedFlatInt/Double + kDict +
    // lazy null bitmap + tile lifetime after source drop).
    TileArena held_arena(nullptr, TileArenaBilling::kExternallyAccounted);
    TileView held_tile;
    {
      auto ro = db->BeginReadOnlyContext();
      ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->GetTable(ro, "enc_t"));
      const auto store =
          GetOrBuildLSTableStore(ro.txn_, tbl, /*allow_lazy_build=*/true,
                                 /*projection=*/nullptr,
                                 /*allow_block_lazy=*/false);
      ASSERT_NE(store, nullptr);
      auto ctx = std::make_unique<PipelineContext>(&ro, QueryMemoryGrant{}, 1);
      auto scan = std::make_unique<ParallelTableScanSource>(&tbl, schema);
      scan->SetCapturePositions(false);
      ASSERT_SUCCESS(scan->OpenParallel(ctx.get(), 1));

      std::unordered_map<int64_t, Row> actual;
      TileArena arena(nullptr, TileArenaBilling::kExternallyAccounted);
      TileView tile;
      bool saved = false;
      for (;;) {
        TileArena& use_arena = saved ? arena : held_arena;
        TileView& use_tile = saved ? tile : held_tile;
        if (saved) use_arena.Reset();
        ASSIGN_OR_ASSERT_FAIL(
            bool, got,
            scan->NextTileParallel(ctx.get(), 0, use_arena, &use_tile, 256));
        if (!got) break;
        ASSERT_TRUE(use_tile.Valid());
        ASSERT_NE(use_tile.ZoneMapAt(3), nullptr);
        ASSERT_NE(use_tile.ZoneMapAt(4), nullptr);
        EXPECT_TRUE(use_tile.ZoneMapAt(4)->HasNan());
        ASSERT_NE(use_tile.ZoneMapAt(5), nullptr);
        EXPECT_FALSE(use_tile.ZoneMapAt(5)->HasNan());
        ASSERT_NE(use_tile.ZoneMapAt(6), nullptr);
        EXPECT_FALSE(use_tile.ZoneMapAt(6)->HasNan());
        for (uint32_t r = 0; r < use_tile.Size(); ++r) {
          Row row = use_tile.RowAt(r);
          actual.emplace(row[0].AsInt64(), std::move(row));
        }
        saved = true;
      }
      ASSERT_EQ(actual.size(), static_cast<size_t>(kRows));
      for (int64_t i = 0; i < kRows; ++i) {
        const Row exp = make_row(i);
        const Row& got_row = actual.at(i);
        for (size_t c = 0; c < exp.Count(); ++c) {
          EXPECT_TRUE(bit_eq(got_row[c], exp[c]))
              << "compacted=" << compacted << " id=" << i << " col=" << c;
        }
      }
      ASSERT_SUCCESS(scan->Reset(ctx.get()));
      scan.reset();
      ctx.reset();
      tbl.SetLSTableStore(nullptr);
      if (tbl.GetBackingTlcsStore() != nullptr) {
        (void)tbl.GetBackingTlcsStore()->EvictDecodedCacheForTest(SIZE_MAX);
      }
      (void)tbl.EvictIdleColumnarHeadroom(SIZE_MAX);
      ASSERT_SUCCESS(ro.Abort());
    }
    EXPECT_TRUE(held_tile.Valid());
    for (uint32_t r = 0; r < held_tile.Size(); ++r) {
      const Row got_row = held_tile.RowAt(r);
      const Row exp = make_row(got_row[0].AsInt64());
      for (size_t c = 0; c < exp.Count(); ++c) {
        EXPECT_TRUE(bit_eq(got_row[c], exp[c])) << "held col=" << c;
      }
    }

    // Filtered gather spanning non-null and nullable slices in a single batch
    // (exercises AppendIntsGather, AppendDoublesGather,
    // AppendDictCodesU8Gather, and lazy null bitmap promotion).
    {
      auto ro = db->BeginReadOnlyContext();
      ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->GetTable(ro, "enc_t"));
      const Expression pred = BinaryExpressionExp(
          BinaryExpressionExp(ColumnValueExp("id"),
                              BinaryOperation::kGreaterThanEquals,
                              ConstantValueExp(Value(int64_t{900}))),
          BinaryOperation::kAnd,
          BinaryExpressionExp(ColumnValueExp("id"), BinaryOperation::kLessThan,
                              ConstantValueExp(Value(int64_t{1200}))));
      std::vector<Expression> clauses{pred};
      auto filter = relational_detail::CompileScanFilter(
          clauses, schema, nullptr, /*compile_residual=*/false);
      PipelineContext ctx(&ro, QueryMemoryGrant{}, 1);
      ParallelTableScanSource scan(&tbl, schema);
      scan.SetRowFilter(std::move(clauses), std::move(filter), {});
      ASSERT_SUCCESS(scan.OpenParallel(&ctx, 1));

      std::unordered_map<int64_t, Row> actual;
      TileArena arena(nullptr, TileArenaBilling::kExternallyAccounted);
      TileView tile;
      for (;;) {
        arena.Reset();
        ASSIGN_OR_ASSERT_FAIL(
            bool, got, scan.NextTileParallel(&ctx, 0, arena, &tile, 1024));
        if (!got) break;
        ASSERT_TRUE(tile.Valid());
        for (uint32_t r = 0; r < tile.Size(); ++r) {
          Row row = tile.RowAt(r);
          actual.emplace(row[0].AsInt64(), std::move(row));
        }
      }
      ASSERT_EQ(actual.size(), 300U);
      for (int64_t i = 900; i < 1200; ++i) {
        const Row exp = make_row(i);
        const Row& got_row = actual.at(i);
        for (size_t c = 0; c < exp.Count(); ++c) {
          EXPECT_TRUE(bit_eq(got_row[c], exp[c]))
              << "gather compacted=" << compacted << " id=" << i
              << " col=" << c;
        }
      }
      ASSERT_SUCCESS(scan.Reset(&ctx));
      ASSERT_SUCCESS(ro.Abort());
    }
  }

  // 2. Fallback types (UINT64, BOOL, NUMERIC, TIME, TIMESTAMP, DATETIME, JSON,
  // VARCHAR COLLATE 'und:ci') remain exact end-to-end via SQL.
  {
    SqlEngine engine(*db);
    auto w = db->BeginContext();
    auto exec_ok = [&](TransactionContext& tc,
                       std::string_view sql) -> std::vector<Row> {
      auto r = engine.Execute(tc, sql);
      if (!r.HasValue()) {
        ADD_FAILURE() << sql << ": " << engine.LastError();
        return {};
      }
      return r.Value().Collect();
    };
    exec_ok(w,
            "CREATE TABLE fb_t (id INT64, u UINT64, b BOOL, n NUMERIC(18, 2), "
            "s_ci STRING COLLATE 'und:ci', s_bin STRING, j JSON, "
            "tm TIME, ts TIMESTAMP, dt DATETIME)");
    exec_ok(w,
            "INSERT INTO fb_t VALUES "
            "(1, 18446744073709551615, true, NUMERIC '12.34', 'AbC', 'x', "
            "JSON '{\"a\":1}', TIME '01:02:03', "
            "TIMESTAMP '2024-01-01 00:00:00+00', "
            "DATETIME '2024-01-01 00:00:00'), "
            "(2, 0, false, NUMERIC '-0.05', 'abc', 'y', JSON 'null', "
            "TIME '23:59:59', TIMESTAMP '2024-06-01 12:30:00+00', "
            "DATETIME '2024-06-01 12:30:00'), "
            "(3, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL)");
    ASSERT_SUCCESS(w.PreCommit());

    auto ro = db->BeginReadOnlyContext();
    const auto rows =
        exec_ok(ro,
                "SELECT id, u, b, n, s_ci, s_bin, tm, ts, dt FROM fb_t "
                "WHERE s_ci = 'ABC' OR u IS NULL ORDER BY id");
    ASSERT_EQ(rows.size(), 3U);
    EXPECT_EQ(rows[0][0], Value(int64_t{1}));
    EXPECT_TRUE(rows[0][1].IsUnsigned());
    EXPECT_EQ(rows[1][0], Value(int64_t{2}));
    EXPECT_EQ(rows[2][0], Value(int64_t{3}));
    EXPECT_TRUE(rows[2][1].IsNull());
    ASSERT_SUCCESS(ro.Abort());
  }
}

TEST(PipelineP3aTest, TypedTileCallPreservesVectorConstantTag) {
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create("p3a_vec_const_" + RandomString()));
  const ScopeExit cleanup([&] { db->DeleteAll(); });
  SqlEngine engine(*db);
  auto exec_ok = [&](TransactionContext& tc,
                     std::string_view sql) -> std::vector<Row> {
    auto r = engine.Execute(tc, sql);
    if (!r.HasValue()) {
      ADD_FAILURE() << sql << ": " << engine.LastError();
      return {};
    }
    return r.Value().Collect();
  };

  auto w = db->BeginContext();
  exec_ok(w, "CREATE TABLE tv (id INT64, v VECTOR(2))");
  exec_ok(w, "INSERT INTO tv VALUES (1, CAST('[1,0]' AS VECTOR(2)))");
  ASSERT_SUCCESS(w.PreCommit());

  auto ro = db->BeginReadOnlyContext();
  const auto tbl_rows =
      exec_ok(ro,
              "SELECT id, JSON_ARRAY(id, CAST('[1,0]' AS VECTOR(2))), "
              "CAST('[1,0]' AS VECTOR(2)), JSON_ARRAY(id, CAST('hi' AS BYTES)) "
              "FROM tv");
  const auto const_rows =
      exec_ok(ro,
              "SELECT JSON_ARRAY(1, CAST('[1,0]' AS VECTOR(2))), "
              "CAST('[1,0]' AS VECTOR(2))");
  ASSERT_SUCCESS(ro.Abort());

  ASSERT_EQ(tbl_rows.size(), 1U);
  EXPECT_EQ(tbl_rows[0][0], Value(int64_t{1}));
  EXPECT_TRUE(tbl_rows[0][1].IsJson());
  EXPECT_EQ(tbl_rows[0][1].AsStringView(), "[1,\"[1,0]\"]");
  EXPECT_TRUE(tbl_rows[0][2].IsVector());
  EXPECT_TRUE(tbl_rows[0][3].IsJson());
  EXPECT_EQ(tbl_rows[0][3].AsStringView(), "[1,\"aGk=\"]");

  ASSERT_EQ(const_rows.size(), 1U);
  EXPECT_TRUE(const_rows[0][0].IsJson());
  EXPECT_EQ(const_rows[0][0].AsStringView(), "[1,\"[1,0]\"]");
  EXPECT_TRUE(const_rows[0][1].IsVector());
}

TEST(PipelineP3aTest, JoinPartitionChainEmptyBuildPreservesThrowingOps) {
  const Schema a_schema(
      "a", {Column("k", ValueType::kInt64), Column("va", ValueType::kInt64)});
  const Schema b_schema(
      "b", {Column("kb", ValueType::kInt64), Column("vb", ValueType::kInt64)});
  const Schema c_schema(
      "c", {Column("kc", ValueType::kInt64), Column("vc", ValueType::kInt64)});
  const Schema s0_out = a_schema + b_schema;
  const Schema s1_out = s0_out + c_schema;
  const Schema agg_out("agg", {Column("k", ValueType::kInt64),
                               Column("cnt", ValueType::kInt64)});

  auto make_div_zero_filter = [](const Schema& schema, const std::string& col) {
    const Expression div_zero =
        BinaryExpressionExp(ColumnValueExp(col), BinaryOperation::kDivide,
                            ConstantValueExp(Value(int64_t{0})));
    const Expression pred =
        BinaryExpressionExp(div_zero, BinaryOperation::kEquals,
                            ConstantValueExp(Value(int64_t{1})));
    return std::make_shared<FilterOp>(pred, schema);
  };
  auto make_safe_filter = [](const Schema& schema, const std::string& col) {
    const Expression pred =
        BinaryExpressionExp(ColumnValueExp(col), BinaryOperation::kGreaterThan,
                            ConstantValueExp(Value(int64_t{0})));
    return std::make_shared<FilterOp>(pred, schema);
  };

  const bool prev_always_spill =
      ProcessMemoryBudget::Global().AlwaysSpillEnabled();
  ProcessMemoryBudget::Global().SetTestAlwaysSpill(true);
  const ScopeExit restore_spill([prev_always_spill] {
    ProcessMemoryBudget::Global().SetTestAlwaysSpill(prev_always_spill);
  });

  // 1. len == 1: empty inner build with throwing vs safe probe_ops.
  for (const bool throwing : {false, true}) {
    auto probe_counter = std::make_shared<RuntimeFactCounter>();
    auto probe_src = std::make_shared<RowVectorSource>(
        std::vector<Row>{Row({Value(int64_t{1}), Value(int64_t{10})})});
    probe_src->SetRuntimeFactCounter(probe_counter);
    auto build_src = std::make_shared<EmptyPipelineSource>();
    OocHashJoinSpec spec;
    spec.kind = JoinKind::kInner;
    spec.left_schema = a_schema;
    spec.right_schema = b_schema;
    spec.left_cols = {0};
    spec.right_cols = {0};
    auto jc = std::make_shared<OocHashJoinContext>(std::move(spec));
    std::vector<std::shared_ptr<PipelineOperator>> probe_ops{
        throwing ? make_div_zero_filter(a_schema, "k")
                 : make_safe_filter(a_schema, "k")};
    auto probe = std::make_shared<OocAdaptiveHashProbeSource>(
        jc, probe_src, std::move(probe_ops), "J0");
    auto agg_sink = std::make_shared<OocGroupAggSink>(
        s0_out, std::vector<Expression>{ColumnValueExp("k")},
        std::vector<Expression>{
            AggregateExpressionExp(AggregationType::kCount, nullptr)},
        agg_out, "GroupAgg");

    PipelineGraph g;
    g.capture_explain = true;
    g.output_schema = agg_out;
    g.stages.push_back(PipelineStage{
        .id = 0,
        .name = "B0",
        .source = build_src,
        .operators = {},
        .sink = std::make_shared<OocHashBuildSink>(jc, "B0"),
    });
    g.stages.push_back(PipelineStage{
        .id = 1,
        .name = "P",
        .source = probe,
        .operators = {},
        .sink = std::move(agg_sink),
    });

    PipelineExecutor exec(nullptr, std::move(g));
    const std::vector<Row> rows = DrainExecutor(&exec);
    const std::string exp = exec.ExplainPipeline();
    EXPECT_NE(exp.find("partition_chains=1/"), std::string::npos) << exp;
    EXPECT_TRUE(rows.empty());
    if (throwing) {
      EXPECT_FALSE(exec.GetStatus().ok()) << "len=1 throwing probe_ops";
    } else {
      EXPECT_EQ(exec.GetStatus(), Status::kSuccess);
      EXPECT_NE(exp.find("partition_chains=1/0"), std::string::npos) << exp;
      EXPECT_FALSE(probe_counter->started.load(std::memory_order_acquire));
    }
  }

  // 2. len == 2: empty inner build with throwing build_ops[1], throwing
  // probe_ops[1], or safe ops across all steps.
  enum class Case2 { kSafeShortCircuit, kThrowingBuild1, kThrowingProbe1 };
  for (const Case2 tc : {Case2::kSafeShortCircuit, Case2::kThrowingBuild1,
                         Case2::kThrowingProbe1}) {
    auto probe_counter = std::make_shared<RuntimeFactCounter>();
    auto build1_counter = std::make_shared<RuntimeFactCounter>();
    auto probe_src = std::make_shared<RowVectorSource>(
        std::vector<Row>{Row({Value(int64_t{1}), Value(int64_t{10})})});
    probe_src->SetRuntimeFactCounter(probe_counter);
    auto b0_rows =
        tc == Case2::kThrowingProbe1
            ? std::vector<Row>{Row({Value(int64_t{1}), Value(int64_t{20})})}
            : std::vector<Row>{};
    auto b1_rows =
        tc == Case2::kThrowingBuild1
            ? std::vector<Row>{Row({Value(int64_t{1}), Value(int64_t{30})})}
            : std::vector<Row>{};
    auto build0_src = std::make_shared<RowVectorSource>(std::move(b0_rows));
    auto build1_src = std::make_shared<RowVectorSource>(std::move(b1_rows));
    build1_src->SetRuntimeFactCounter(build1_counter);

    OocHashJoinSpec spec0;
    spec0.kind = JoinKind::kInner;
    spec0.left_schema = a_schema;
    spec0.right_schema = b_schema;
    spec0.left_cols = {0};
    spec0.right_cols = {0};
    auto jc0 = std::make_shared<OocHashJoinContext>(std::move(spec0));

    OocHashJoinSpec spec1;
    spec1.kind = JoinKind::kInner;
    spec1.left_schema = s0_out;
    spec1.right_schema = c_schema;
    spec1.left_cols = {0};
    spec1.right_cols = {0};
    auto jc1 = std::make_shared<OocHashJoinContext>(std::move(spec1));

    std::vector<std::shared_ptr<PipelineOperator>> build1_ops;
    if (tc == Case2::kThrowingBuild1) {
      build1_ops.push_back(make_div_zero_filter(c_schema, "kc"));
    } else {
      build1_ops.push_back(make_safe_filter(c_schema, "kc"));
    }
    std::vector<std::shared_ptr<PipelineOperator>> probe1_ops;
    if (tc == Case2::kThrowingProbe1) {
      probe1_ops.push_back(make_div_zero_filter(s0_out, "k"));
    } else {
      probe1_ops.push_back(make_safe_filter(s0_out, "k"));
    }

    auto p0 = std::make_shared<OocAdaptiveHashProbeSource>(
        jc0, probe_src, std::vector<std::shared_ptr<PipelineOperator>>{}, "J0");
    auto p1 = std::make_shared<OocAdaptiveHashProbeSource>(
        jc1, p0, std::move(probe1_ops), "J1");

    PipelineGraph g;
    g.capture_explain = true;
    g.output_schema = s1_out;
    g.stages.push_back(PipelineStage{
        .id = 0,
        .name = "B0",
        .source = build0_src,
        .operators = {},
        .sink = std::make_shared<OocHashBuildSink>(jc0, "B0"),
    });
    g.stages.push_back(PipelineStage{
        .id = 1,
        .name = "B1",
        .source = build1_src,
        .operators = std::move(build1_ops),
        .sink = std::make_shared<OocHashBuildSink>(jc1, "B1"),
        .output_binding = nullptr,
    });
    g.stages.push_back(PipelineStage{
        .id = 2,
        .name = "P",
        .source = p1,
        .operators = {},
    });

    PipelineExecutor exec(nullptr, std::move(g));
    const std::vector<Row> rows = DrainExecutor(&exec);
    const std::string exp = exec.ExplainPipeline();
    EXPECT_NE(exp.find("partition_chains=1/"), std::string::npos) << exp;
    EXPECT_TRUE(rows.empty());
    if (tc == Case2::kSafeShortCircuit) {
      EXPECT_EQ(exec.GetStatus(), Status::kSuccess);
      EXPECT_NE(exp.find("partition_chains=1/0"), std::string::npos) << exp;
      EXPECT_FALSE(build1_counter->started.load(std::memory_order_acquire));
      EXPECT_FALSE(probe_counter->started.load(std::memory_order_acquire));
    } else {
      EXPECT_FALSE(exec.GetStatus().ok()) << "tc=" << static_cast<int>(tc);
      if (tc == Case2::kThrowingProbe1) {
        EXPECT_NE(exp.find("partition_chains=1/1"), std::string::npos) << exp;
      }
    }
  }
}

TEST(PipelineP3aTest, PaxIntBetweenPushdownCoversAllSchemesEdgesAndFallback) {
  using namespace pax_detail;
  constexpr int64_t kMin = std::numeric_limits<int64_t>::min();
  constexpr int64_t kMax = std::numeric_limits<int64_t>::max();
  using enum BinaryOperation;

  auto make_pred = [](const char* col, BinaryOperation op, const Value& v) {
    return BinaryExpressionExp(ColumnValueExp(col), op, ConstantValueExp(v));
  };
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create("pax_between_unit_" + RandomString()));
  const ScopeExit cleanup([&] { db->DeleteAll(); });
  auto tx = db->BeginContext();
  const Schema int_schema("t", {Column("x", ValueType::kInt64)});
  const Schema date_schema("dt", {Column("d", ValueType::kDate)});
  ASSIGN_OR_ASSERT_FAIL(Table, int_tbl, db->CreateTable(tx, int_schema));
  ASSIGN_OR_ASSERT_FAIL(Table, date_tbl, db->CreateTable(tx, date_schema));

  auto check_block = [&](const Table& tbl, const LSTablePageBlock& blk,
                         const std::vector<int64_t>& vals,
                         const std::vector<uint8_t>& nulls,
                         const Schema& schema,
                         const std::vector<Expression>& preds, uint32_t r0,
                         size_t take, const char* label) {
    auto compiled =
        relational_detail::CompileScanFilter(preds, schema, nullptr, false);
    ParallelTableScanSource scan(&tbl, schema);
    scan.SetRowFilter(preds, std::move(compiled), {});
    std::vector<uint32_t> got;
    ASSERT_TRUE(scan.TryFilterLSTableBlockSimpleForTest(blk, r0, take, &got))
        << label;

    std::vector<uint32_t> want;
    for (size_t r = 0; r < take; ++r) {
      const size_t idx = r0 + r;
      const Value cell = (!nulls.empty() && nulls[idx] != 0U)
                             ? Value()
                             : (schema.GetColumn(0).Type() == ValueType::kDate
                                    ? Value::DateFromDays(vals[idx])
                                    : Value(vals[idx]));
      const Row row({cell});
      bool keep = true;
      for (const Expression& p : preds) {
        ASSIGN_OR_ASSERT_FAIL(Value, res, p->TryEvaluate(row, schema));
        if (res.IsNull() || !res.Truthy()) {
          keep = false;
          break;
        }
      }
      if (keep) want.push_back(static_cast<uint32_t>(r));
    }
    EXPECT_EQ(got, want) << label << " r0=" << r0 << " take=" << take;
  };
  auto check_both_storage =
      [&](const Table& tbl, const PaxNativeBlock& pax_blk,
          const std::vector<int64_t>& vals, const std::vector<uint8_t>& nulls,
          const Schema& schema, const std::vector<Expression>& preds,
          uint32_t r0, size_t take, const char* label) {
        auto owned = std::make_shared<PaxNativeBlock>(pax_blk);
        LSTablePageBlock mem_blk;
        mem_blk.row_count = pax_blk.total_rows;
        mem_blk.columns.resize(1);
        mem_blk.columns[0].type = schema.GetColumn(0).Type();
        mem_blk.columns[0].has_null = !nulls.empty();
        mem_blk.columns[0].nulls = nulls;
        mem_blk.columns[0].pax_native = owned;
        check_block(tbl, mem_blk, vals, nulls, schema, preds, r0, take, label);

        std::vector<uint8_t> raw;
        ASSERT_TRUE(SerializePaxNativeBlock(pax_blk, &raw)) << label;
        LSTablePageBlock wire_blk;
        wire_blk.row_count = pax_blk.total_rows;
        wire_blk.columns.resize(1);
        wire_blk.columns[0].type = schema.GetColumn(0).Type();
        wire_blk.columns[0].has_null = !nulls.empty();
        wire_blk.columns[0].nulls = nulls;
        wire_blk.columns[0].pax_native_bytes = raw;
        check_block(tbl, wire_blk, vals, nulls, schema, preds, r0, take, label);
      };

  const std::vector<std::vector<Expression>> int_cases = {
      {make_pred("x", kGreaterThanEquals, Value(int64_t{10})),
       make_pred("x", kLessThanEquals, Value(int64_t{50}))},
      {make_pred("x", kLessThanEquals, Value(int64_t{50})),
       make_pred("x", kGreaterThanEquals, Value(int64_t{10}))},
      {make_pred("x", kGreaterThan, Value(int64_t{10})),
       make_pred("x", kLessThan, Value(int64_t{50}))},
      {make_pred("x", kGreaterThan, Value(int64_t{10})),
       make_pred("x", kLessThanEquals, Value(int64_t{11}))},
      {make_pred("x", kGreaterThanEquals, Value(int64_t{10})),
       make_pred("x", kLessThan, Value(int64_t{11}))},
      {make_pred("x", kGreaterThan, Value(int64_t{10})),
       make_pred("x", kLessThan, Value(int64_t{11}))},
      {make_pred("x", kGreaterThanEquals, Value(int64_t{50})),
       make_pred("x", kLessThanEquals, Value(int64_t{10}))},
      {make_pred("x", kGreaterThanEquals, Value(int64_t{10})),
       make_pred("x", kLessThanEquals, Value(int64_t{10}))},
      {make_pred("x", kGreaterThanEquals, Value(kMin)),
       make_pred("x", kLessThanEquals, Value(kMax))},
      {make_pred("x", kGreaterThan, Value(kMin)),
       make_pred("x", kLessThan, Value(kMax))},
      {make_pred("x", kGreaterThan, Value(kMax)),
       make_pred("x", kLessThanEquals, Value(int64_t{10}))},
      {make_pred("x", kGreaterThanEquals, Value(int64_t{10})),
       make_pred("x", kLessThan, Value(kMin))},
      {make_pred("x", kGreaterThanEquals, Value(int64_t{10})),
       make_pred("x", kGreaterThanEquals, Value(int64_t{20})),
       make_pred("x", kLessThanEquals, Value(int64_t{50}))},
  };

  // Multi-sub-region block covering kConst, kRle, kForBp (non-wrapping and
  // wrapping across INT64_MIN/INT64_MAX), kDict (<=16 and >16), and kOpDict.
  const std::vector<int64_t> v_const(16, 10);
  const std::vector<int64_t> v_rle = {5,  5,  5,  5,  10, 10, 10, 11,
                                      11, 50, 50, 50, 51, 51, -3, -3};
  const std::vector<int64_t> v_for_narrow = {5,  10, 11, 20, 25,
                                             49, 50, 51, 80, 99};
  const std::vector<int64_t> v_for = {kMin, kMin + 1, -100, 0,  10,       11,
                                      25,   50,       51,   99, kMax - 1, kMax};
  const std::vector<int64_t> v_dict16 = {10, 11, 50, -5, 10, 11, 100, 50};
  std::vector<int64_t> v_dict24;
  for (int64_t i = 0; i < 24; ++i) v_dict24.push_back(i * 3 - 5);
  const std::vector<int64_t> v_opdict = {9, 10, 11, 49, 50, 51, kMin, kMax};

  std::vector<int64_t> all_vals;
  const std::vector<const std::vector<int64_t>*> segs = {
      &v_const, &v_rle, &v_for_narrow, &v_for, &v_dict16, &v_dict24, &v_opdict};
  for (const auto* seg : segs) {
    all_vals.insert(all_vals.end(), seg->begin(), seg->end());
  }
  std::vector<uint8_t> nulls(all_vals.size(), 0U);
  for (size_t i = 0; i < nulls.size(); i += 7) nulls[i] = 1U;

  const auto e_const = EncConstI64(10);
  const auto e_rle = EncRleI64(v_rle);
  const auto e_for_narrow = EncForBp(v_for_narrow);
  const auto e_for = EncForBp(v_for);
  const auto e_dict16 = EncDictI64(v_dict16);
  const auto e_dict24 = EncDictI64(v_dict24);
  const auto e_opdict = EncOpDictI64(v_opdict);
  ASSERT_EQ(e_rle.scheme, PaxChunk::Scheme::kRle);
  ASSERT_EQ(e_for_narrow.scheme, PaxChunk::Scheme::kForBp);
  ASSERT_EQ(e_for.scheme, PaxChunk::Scheme::kForBp);
  ASSERT_EQ(e_dict16.scheme, PaxChunk::Scheme::kDict);
  ASSERT_EQ(e_dict24.scheme, PaxChunk::Scheme::kDict);
  ASSERT_EQ(e_opdict.scheme, PaxChunk::Scheme::kOpDict);

  const PaxNativeBlock mixed_blk{
      .type = ValueType::kInt64,
      .total_rows = static_cast<uint32_t>(all_vals.size()),
      .subs = {
          {PaxChunk::Scheme::kConst, e_const.param,
           static_cast<uint32_t>(v_const.size()), e_const.buf},
          {e_rle.scheme, e_rle.param, static_cast<uint32_t>(v_rle.size()),
           e_rle.buf},
          {e_for_narrow.scheme, e_for_narrow.param,
           static_cast<uint32_t>(v_for_narrow.size()), e_for_narrow.buf},
          {e_for.scheme, e_for.param, static_cast<uint32_t>(v_for.size()),
           e_for.buf},
          {e_dict16.scheme, e_dict16.param,
           static_cast<uint32_t>(v_dict16.size()), e_dict16.buf},
          {e_dict24.scheme, e_dict24.param,
           static_cast<uint32_t>(v_dict24.size()), e_dict24.buf},
          {e_opdict.scheme, e_opdict.param,
           static_cast<uint32_t>(v_opdict.size()), e_opdict.buf},
      }};
  for (const auto& preds : int_cases) {
    check_both_storage(int_tbl, mixed_blk, all_vals, nulls, int_schema, preds,
                       0, all_vals.size(), "mixed_full");
    // Partial window straddling kConst, kRle, kForBp, kDict, and kOpDict.
    check_both_storage(int_tbl, mixed_blk, all_vals, nulls, int_schema, preds,
                       9, all_vals.size() - 13, "mixed_partial");
    check_both_storage(int_tbl, mixed_blk, all_vals, {}, int_schema, preds, 9,
                       all_vals.size() - 13, "mixed_partial_nonull");
  }

  // Fallback schemes: kPlain, kBitWeave, kDeltaFp return false from
  // EvalPaxSubRegionIntBetween and must fall back cleanly with exact parity.
  const std::vector<int64_t> fb_vals = {-20, 5, 10, 11, 25, 50, 51, 90};
  std::vector<uint8_t> fb_nulls = {0, 1, 0, 0, 1, 0, 0, 0};
  std::vector<char> plain_buf;
  for (const int64_t v : fb_vals)
    AppendLE64(plain_buf, static_cast<uint64_t>(v));
  const auto e_bw = EncBitWeaveI64(fb_vals);
  const auto e_dfp = EncDeltaFp(fb_vals);
  for (const auto& sub : std::vector<PaxNativeSubRegion>{
           {PaxChunk::Scheme::kPlain, 0, static_cast<uint32_t>(fb_vals.size()),
            plain_buf},
           {e_bw.scheme, e_bw.param, static_cast<uint32_t>(fb_vals.size()),
            e_bw.buf},
           {e_dfp.scheme, e_dfp.param, static_cast<uint32_t>(fb_vals.size()),
            e_dfp.buf}}) {
    const PaxNativeBlock fb_blk{
        .type = ValueType::kInt64,
        .total_rows = static_cast<uint32_t>(fb_vals.size()),
        .subs = {sub}};
    check_both_storage(int_tbl, fb_blk, fb_vals, fb_nulls, int_schema,
                       int_cases[0], 0, fb_vals.size(), "fallback_scheme");
    check_both_storage(int_tbl, fb_blk, fb_vals, fb_nulls, int_schema,
                       int_cases[2], 2, 5, "fallback_scheme_partial");
  }

  // Truncated/invalid PAX sub-region must fail closed (return false) rather
  // than falling through to `cb.for_base == 0`.
  {
    const PaxNativeBlock bad_blk{
        .type = ValueType::kInt64,
        .total_rows = 4,
        .subs = {{PaxChunk::Scheme::kConst, 0, 4, {'x', 'y'}}}};
    std::vector<uint8_t> raw;
    ASSERT_TRUE(SerializePaxNativeBlock(bad_blk, &raw));
    LSTablePageBlock blk;
    blk.row_count = 4;
    blk.columns.resize(1);
    blk.columns[0].type = ValueType::kInt64;
    blk.columns[0].pax_native_bytes = raw;
    for (const size_t case_idx : {size_t{0}, size_t{10}}) {
      auto compiled = relational_detail::CompileScanFilter(
          int_cases[case_idx], int_schema, nullptr, false);
      ParallelTableScanSource scan(&int_tbl, int_schema);
      scan.SetRowFilter(int_cases[case_idx], std::move(compiled), {});
      std::vector<uint32_t> got;
      EXPECT_FALSE(scan.TryFilterLSTableBlockSimpleForTest(blk, 0, 4, &got))
          << "case_idx=" << case_idx;
    }
  }

  // DATE column with date_string_payload lower/upper bounds on kForBp.
  const std::vector<int64_t> d_vals = {18000, 18005, 18010, 18015,
                                       18020, 18025, 18030, 18035};
  const std::vector<uint8_t> d_nulls = {0, 0, 1, 0, 0, 1, 0, 0};
  const auto e_dfor = EncForBp(d_vals);
  const PaxNativeBlock d_blk{
      .type = ValueType::kDate,
      .total_rows = static_cast<uint32_t>(d_vals.size()),
      .subs = {{e_dfor.scheme, e_dfor.param,
                static_cast<uint32_t>(d_vals.size()), e_dfor.buf}}};
  const std::vector<Expression> date_preds = {
      make_pred("d", kGreaterThanEquals, Value::DateFromDays(18005)),
      make_pred("d", kLessThanEquals, Value::DateFromDays(18025))};
  check_both_storage(date_tbl, d_blk, d_vals, d_nulls, date_schema, date_preds,
                     0, d_vals.size(), "date_between");
  ASSERT_SUCCESS(tx.Abort());
}

TEST(PipelineP3aTest, PaxIntBetweenSqlParityAndUnsignedNotBetween) {
  ScopedEnvVar encoding("TINYLAMB_FORCE_SCHEME", "FORBP");
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create("pax_between_sql_" + RandomString()));
  const ScopeExit cleanup([&] { db->DeleteAll(); });
  SqlEngine engine(*db);

  auto exec_ok = [&](TransactionContext& tc, std::string_view sql) {
    auto r = engine.Execute(tc, sql);
    if (!r.HasValue()) {
      ADD_FAILURE() << sql << ": " << engine.LastError();
      return std::vector<Row>{};
    }
    return r.Value().Collect();
  };
  auto w = db->BeginContext();
  (void)exec_ok(w, "CREATE TABLE t (id INT64, v INT64, u UINT64)");

  struct RowData {
    int64_t id;
    std::optional<int64_t> v;
    std::optional<uint64_t> u;
  };
  std::vector<RowData> data;
  constexpr int64_t kMin = std::numeric_limits<int64_t>::min();
  constexpr int64_t kMax = std::numeric_limits<int64_t>::max();
  constexpr uint64_t kUMax = std::numeric_limits<uint64_t>::max();
  int64_t next_id = 0;
  for (int i = 0; i < 64; ++i) {
    const std::optional<int64_t> v =
        (i % 9 == 0) ? std::nullopt : std::optional<int64_t>((i / 4) * 5 - 15);
    const std::optional<uint64_t> u =
        (i % 11 == 0) ? std::nullopt : std::optional<uint64_t>(i * 7U);
    data.push_back({next_id++, v, u});
  }
  data.push_back({next_id++, kMin, uint64_t{0}});
  data.push_back({next_id++, kMax, kUMax});
  data.push_back({next_id++, int64_t{7}, uint64_t{10}});
  data.push_back({next_id++, int64_t{7}, uint64_t{100}});
  data.push_back({next_id++, std::nullopt, std::nullopt});

  std::string ins = "INSERT INTO t (id, v, u) VALUES ";
  for (size_t i = 0; i < data.size(); ++i) {
    if (i > 0) ins += ", ";
    ins += "(" + std::to_string(data[i].id) + ", ";
    ins += data[i].v.has_value() ? std::to_string(*data[i].v) : "NULL";
    ins += ", ";
    ins += data[i].u.has_value() ? std::to_string(*data[i].u) : "NULL";
    ins += ")";
  }
  (void)exec_ok(w, ins);
  ASSERT_SUCCESS(w.PreCommit());
  {
    auto compact = db->BeginContext();
    ASSERT_SUCCESS(db->CompactTableToTlcs(compact, "t"));
    ASSERT_SUCCESS(compact.PreCommit());
  }

  auto ro = db->BeginReadOnlyContext();
  auto expect_ids = [&](const std::string& sql, auto&& keep) {
    std::vector<int64_t> want;
    for (const RowData& r : data) {
      if (keep(r)) want.push_back(r.id);
    }
    ASSIGN_OR_ASSERT_FAIL(QueryResult, res, engine.Execute(ro, sql));
    const std::vector<Row> rows = res.Collect();
    std::vector<int64_t> got;
    got.reserve(rows.size());
    for (const Row& row : rows) got.push_back(row[0].value.int_value);
    EXPECT_EQ(got, want) << sql;
  };

  expect_ids("SELECT id FROM t WHERE v BETWEEN -10 AND 50 ORDER BY id",
             [](const RowData& r) {
               return r.v.has_value() && *r.v >= -10 && *r.v <= 50;
             });
  expect_ids("SELECT id FROM t WHERE v BETWEEN 50 AND -10 ORDER BY id",
             [](const RowData&) { return false; });
  expect_ids("SELECT id FROM t WHERE v BETWEEN 7 AND 7 ORDER BY id",
             [](const RowData& r) { return r.v.has_value() && *r.v == 7; });
  expect_ids(
      "SELECT id FROM t WHERE v BETWEEN -9223372036854775808 AND "
      "9223372036854775807 ORDER BY id",
      [](const RowData& r) { return r.v.has_value(); });
  expect_ids("SELECT id FROM t WHERE v >= -10 AND v <= 50 ORDER BY id",
             [](const RowData& r) {
               return r.v.has_value() && *r.v >= -10 && *r.v <= 50;
             });
  expect_ids("SELECT id FROM t WHERE v > -10 AND v < 50 ORDER BY id",
             [](const RowData& r) {
               return r.v.has_value() && *r.v > -10 && *r.v < 50;
             });
  expect_ids("SELECT id FROM t WHERE v NOT BETWEEN -10 AND 50 ORDER BY id",
             [](const RowData& r) {
               return r.v.has_value() && (*r.v < -10 || *r.v > 50);
             });
  expect_ids(
      "SELECT id FROM t WHERE u BETWEEN 0 AND 18446744073709551615 ORDER BY id",
      [](const RowData& r) { return r.u.has_value(); });
  expect_ids("SELECT id FROM t WHERE u NOT BETWEEN 10 AND 100 ORDER BY id",
             [](const RowData& r) {
               return r.u.has_value() && (*r.u < 10 || *r.u > 100);
             });
  ASSERT_SUCCESS(ro.Abort());
}

TEST(PipelineP3aTest, E23K20GroupedConditionalAggDispatchParity) {
  const std::string db_name = "e23_k20_dispatch_" + RandomString();
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create(db_name));
  SqlEngine engine(*db);

  auto exec_rows = [&](TransactionContext& tc,
                       const std::string& sql) -> std::vector<Row> {
    auto r = engine.Execute(tc, sql);
    if (!r.HasValue()) {
      ADD_FAILURE() << sql << ": " << engine.LastError();
      return {};
    }
    return r.Value().Collect();
  };

  auto w = db->BeginContext();
  (void)exec_rows(w,
                  "CREATE TABLE sales ("
                  "g INT64, d_day STRING, d_ci STRING COLLATE 'und:ci', "
                  "d_int INT64, d_date DATE, p_i64 INT64, p_f64 DOUBLE)");
  // Cover: all 7 days (Q59), NULL discriminant, NULL value, unmatched day,
  // matched-only-NULL vs matched-NULL+unmatched, -0.0, +0.0, NaN, cancellation,
  // und:ci mixed case, and duplicate rows across TLCS dictionary encoding.
  std::string ins =
      "INSERT INTO sales VALUES "
      "(1, 'Sunday', 'sunday', 1, DATE '2024-01-01', 10, 1.5), "
      "(1, 'Monday', 'MONDAY', 2, DATE '2024-01-02', 20, 2.5), "
      "(1, 'Tuesday', 'tUeSdAy', 1, DATE '2024-01-01', NULL, NULL), "
      "(1, 'Wednesday', 'Wednesday', 3, DATE '2024-01-03', 40, 1e16), "
      "(1, 'Wednesday', 'wednesday', 3, DATE '2024-01-03', 5, 1.0), "
      "(1, 'Wednesday', 'WEDNESDAY', 3, DATE '2024-01-03', -5, -1e16), "
      "(1, 'Thursday', 'thursday', 2, DATE '2024-01-02', 50, -0.0), "
      "(1, 'Friday', 'friday', 2, DATE '2024-01-02', 60, 0.0), "
      "(1, 'Saturday', 'saturday', 1, DATE '2024-01-01', 70, 7.0), "
      "(1, NULL, NULL, NULL, NULL, 999, 999.0), "
      "(1, 'Other', 'other', 99, DATE '2024-01-09', 888, 888.0), "
      "(2, 'Monday', 'monday', 2, DATE '2024-01-02', NULL, NULL), "
      "(3, 'Other', 'other', 99, DATE '2024-01-09', 1, 1.0), "
      "(4, 'Thursday', 'thursday', 2, DATE '2024-01-02', 3, -0.0), "
      "(4, 'Friday', 'friday', 2, DATE '2024-01-02', 4, 0.0)";
  for (int rep = 0; rep < 3; ++rep) {
    ins += ", (5, 'Monday', 'MONDAY', 1, DATE '2024-01-01', 10, 0.25)";
    ins += ", (5, 'Tuesday', 'tuesday', 2, DATE '2024-01-02', 20, 0.5)";
  }
  ins +=
      ", (6, 'Monday', 'monday', 1, DATE '2024-01-01', 1, "
      "IEEE_DIVIDE(0.0, 0.0))";
  ins +=
      ", (7, 'Monday', 'monday', 1, DATE '2024-01-01', 1, "
      "IEEE_DIVIDE(1.0, 0.0))";
  ins +=
      ", (7, 'Tuesday', 'tuesday', 2, DATE '2024-01-02', 1, "
      "IEEE_DIVIDE(-1.0, 0.0))";
  (void)exec_rows(w, ins);
  ASSERT_SUCCESS(w.PreCommit());
  {
    auto compact = db->BeginContext();
    ASSERT_SUCCESS(db->CompactTableToTlcs(compact, "sales"));
    ASSERT_SUCCESS(compact.PreCommit());
  }

  auto ro = db->BeginReadOnlyContext();
  auto explain_text = [&](const std::string& sql) -> std::string {
    const auto rows = exec_rows(ro, "EXPLAIN ANALYZE " + sql);
    std::string out;
    for (const Row& r : rows) {
      if (r.Count() > 0 && !r[0].IsNull()) {
        out += r[0].AsString();
        out += '\n';
      }
    }
    return out;
  };
  // 1. Grouped 7-day Q59 shape (ELSE NULL).
  const std::string q59_sql =
      "SELECT g, "
      "SUM(CASE WHEN d_day = 'Sunday' THEN p_f64 END), "
      "SUM(CASE WHEN d_day = 'Monday' THEN p_f64 END), "
      "SUM(CASE WHEN d_day = 'Tuesday' THEN p_f64 END), "
      "SUM(CASE WHEN d_day = 'Wednesday' THEN p_f64 END), "
      "SUM(CASE WHEN d_day = 'Thursday' THEN p_f64 END), "
      "SUM(CASE WHEN d_day = 'Friday' THEN p_f64 END), "
      "SUM(CASE WHEN d_day = 'Saturday' THEN p_f64 END) "
      "FROM sales GROUP BY g ORDER BY g";
  const auto q59 = exec_rows(ro, q59_sql);
  EXPECT_NE(explain_text(q59_sql).find("cond_agg_batches="), std::string::npos);
  ASSERT_EQ(q59.size(), 7U);
  EXPECT_EQ(q59[0][0].AsInt64(), 1);
  EXPECT_DOUBLE_EQ(q59[0][1].AsDouble(), 1.5);
  EXPECT_DOUBLE_EQ(q59[0][2].AsDouble(), 2.5);
  EXPECT_TRUE(q59[0][3].IsNull());
  EXPECT_DOUBLE_EQ(q59[0][4].AsDouble(), 1.0);  // exact cancellation
  EXPECT_DOUBLE_EQ(q59[0][5].AsDouble(), 0.0);
  EXPECT_TRUE(std::signbit(q59[0][5].AsDouble()));  // -0.0 preserved
  EXPECT_DOUBLE_EQ(q59[0][6].AsDouble(), 0.0);
  EXPECT_FALSE(std::signbit(q59[0][6].AsDouble()));  // +0.0 preserved
  EXPECT_DOUBLE_EQ(q59[0][7].AsDouble(), 7.0);
  EXPECT_EQ(q59[1][0].AsInt64(), 2);
  EXPECT_TRUE(q59[1][2].IsNull());  // matched NULL only -> NULL
  EXPECT_EQ(q59[2][0].AsInt64(), 3);
  EXPECT_TRUE(q59[2][2].IsNull());  // unmatched only with ELSE NULL -> NULL
  EXPECT_EQ(q59[4][0].AsInt64(), 5);
  EXPECT_DOUBLE_EQ(q59[4][2].AsDouble(), 0.75);
  EXPECT_DOUBLE_EQ(q59[4][3].AsDouble(), 1.5);
  EXPECT_EQ(q59[5][0].AsInt64(), 6);
  EXPECT_TRUE(std::isnan(q59[5][2].AsDouble()));
  EXPECT_EQ(q59[6][0].AsInt64(), 7);
  EXPECT_TRUE(std::isinf(q59[6][2].AsDouble()));
  EXPECT_GT(q59[6][2].AsDouble(), 0.0);
  EXPECT_TRUE(std::isinf(q59[6][3].AsDouble()));
  EXPECT_LT(q59[6][3].AsDouble(), 0.0);

  // 2. ELSE 0 / ELSE 0.0 vs ELSE NULL (incl. AVG and matched-NULL cases).
  const auto else_rows =
      exec_rows(ro,
                "SELECT g, "
                "SUM(CASE WHEN d_day = 'Monday' THEN p_i64 ELSE 0 END), "
                "SUM(CASE WHEN d_day = 'Monday' THEN p_i64 END), "
                "AVG(CASE WHEN d_day = 'Monday' THEN p_i64 ELSE 0 END), "
                "SUM(CASE WHEN d_day = 'Thursday' THEN p_f64 ELSE 0.0 END), "
                "SUM(CASE WHEN d_day = 'Tuesday' THEN p_i64 ELSE 0 END) "
                "FROM sales WHERE g IN (1, 2, 3, 4) GROUP BY g ORDER BY g");
  ASSERT_EQ(else_rows.size(), 4U);
  // g=1: Monday=20 (11 rows total -> avg = 20/11); Tuesday matched NULL + 10
  // unmatched -> 0; Thursday matched -0.0 + 10 unmatched (+0.0) -> +0.0.
  EXPECT_EQ(else_rows[0][1].AsInt64(), 20);
  EXPECT_EQ(else_rows[0][2].AsInt64(), 20);
  EXPECT_NEAR(else_rows[0][3].AsDouble(), 20.0 / 11.0, 1e-12);
  EXPECT_DOUBLE_EQ(else_rows[0][4].AsDouble(), 0.0);
  EXPECT_FALSE(std::signbit(else_rows[0][4].AsDouble()));
  EXPECT_EQ(else_rows[0][5].AsInt64(), 0);
  // g=2: single row (Monday, NULL) -> ELSE 0 is never taken -> NULL!
  EXPECT_TRUE(else_rows[1][1].IsNull());
  EXPECT_TRUE(else_rows[1][2].IsNull());
  // g=3: single row (Other, 1) -> unmatched -> ELSE 0 yields 0; ELSE NULL ->
  // NULL.
  EXPECT_EQ(else_rows[2][1].AsInt64(), 0);
  EXPECT_TRUE(else_rows[2][2].IsNull());
  EXPECT_DOUBLE_EQ(else_rows[2][3].AsDouble(), 0.0);

  // 3. Ungrouped (ng == 0) incl. exact cancellation, plain K5b SUM(DOUBLE)
  // alongside dispatch group, and empty input.
  const std::string ungrouped_sql =
      "SELECT "
      "SUM(p_f64), "
      "SUM(CASE WHEN d_day = 'Wednesday' THEN p_f64 END), "
      "SUM(CASE WHEN d_day = 'Thursday' THEN p_f64 END), "
      "SUM(CASE WHEN d_day = 'Monday' THEN p_i64 ELSE 0 END), "
      "COUNT(CASE WHEN d_day = 'Friday' THEN 1 END) "
      "FROM sales WHERE g IN (1, 2, 3, 4, 5)";
  const auto ungrouped = exec_rows(ro, ungrouped_sql);
  EXPECT_NE(explain_text(ungrouped_sql).find("cond_agg_batches="),
            std::string::npos);
  ASSERT_EQ(ungrouped.size(), 1U);
  EXPECT_DOUBLE_EQ(ungrouped[0][0].AsDouble(), 1902.25);
  EXPECT_DOUBLE_EQ(ungrouped[0][1].AsDouble(), 1.0);
  EXPECT_DOUBLE_EQ(ungrouped[0][2].AsDouble(), 0.0);
  EXPECT_TRUE(std::signbit(ungrouped[0][2].AsDouble()));
  EXPECT_EQ(ungrouped[0][3].AsInt64(), 50);
  EXPECT_EQ(ungrouped[0][4].AsInt64(), 2);

  const auto empty =
      exec_rows(ro,
                "SELECT "
                "SUM(CASE WHEN d_day = 'Monday' THEN p_i64 ELSE 0 END), "
                "SUM(CASE WHEN d_day = 'Tuesday' THEN p_f64 END), "
                "COUNT(CASE WHEN d_day = 'Monday' THEN 1 END) "
                "FROM sales WHERE g = 9999");
  ASSERT_EQ(empty.size(), 1U);
  EXPECT_TRUE(empty[0][0].IsNull());
  EXPECT_TRUE(empty[0][1].IsNull());
  EXPECT_EQ(empty[0][2].AsInt64(), 0);

  // 4. und:ci collation end-to-end parity. (LambProjectionStage::Match
  // currently rejects und:ci, so this exercises the canonical fallback path;
  // E23 und:ci rejection & BuildDiscriminantDictLut folding are covered in
  // StageOptTest.E23DiscriminantDispatchOverlapCollationAndDictLut.)
  const auto ci_rows =
      exec_rows(ro,
                "SELECT g, "
                "SUM(CASE WHEN d_ci = 'Monday' THEN p_i64 END), "
                "SUM(CASE WHEN d_ci = 'TUESDAY' THEN p_i64 END), "
                "COUNT(CASE WHEN d_ci = 'wednesday' THEN 1 END) "
                "FROM sales WHERE g IN (1, 5) GROUP BY g ORDER BY g");
  ASSERT_EQ(ci_rows.size(), 2U);
  EXPECT_EQ(ci_rows[0][1].AsInt64(), 20);
  EXPECT_TRUE(ci_rows[0][2].IsNull());
  EXPECT_EQ(ci_rows[0][3].AsInt64(), 3);
  EXPECT_EQ(ci_rows[1][1].AsInt64(), 30);
  EXPECT_EQ(ci_rows[1][2].AsInt64(), 60);
  EXPECT_EQ(ci_rows[1][3].AsInt64(), 0);

  // 5. Overlapping constants across 2 separate aggregates (must reject E23
  // dispatch and still return exact doubled sum).
  const std::string overlap_sql =
      "SELECT g, "
      "SUM(CASE WHEN d_day = 'Monday' THEN p_i64 END), "
      "SUM(CASE WHEN d_day = 'Monday' THEN p_i64 ELSE 0 END) "
      "FROM sales WHERE g IN (1, 5) GROUP BY g ORDER BY g";
  const auto overlap_rows = exec_rows(ro, overlap_sql);
  EXPECT_EQ(explain_text(overlap_sql).find("cond_agg_batches="),
            std::string::npos);
  ASSERT_EQ(overlap_rows.size(), 2U);
  EXPECT_EQ(overlap_rows[0][1].AsInt64(), 20);
  EXPECT_EQ(overlap_rows[0][2].AsInt64(), 20);
  EXPECT_EQ(overlap_rows[1][1].AsInt64(), 30);
  EXPECT_EQ(overlap_rows[1][2].AsInt64(), 30);

  // 6. INT64 and DATE discriminants.
  const auto id_rows =
      exec_rows(ro,
                "SELECT g, "
                "SUM(CASE WHEN d_int = 1 THEN p_i64 END), "
                "SUM(CASE WHEN d_int = 2 THEN p_i64 END), "
                "SUM(CASE WHEN d_date = DATE '2024-01-01' THEN p_i64 END), "
                "SUM(CASE WHEN d_date = DATE '2024-01-02' THEN p_i64 END) "
                "FROM sales WHERE g IN (1, 5) GROUP BY g ORDER BY g");
  ASSERT_EQ(id_rows.size(), 2U);
  EXPECT_EQ(id_rows[0][1].AsInt64(), 80);
  EXPECT_EQ(id_rows[0][2].AsInt64(), 130);
  EXPECT_EQ(id_rows[0][3].AsInt64(), 80);
  EXPECT_EQ(id_rows[0][4].AsInt64(), 130);
  EXPECT_EQ(id_rows[1][1].AsInt64(), 30);
  EXPECT_EQ(id_rows[1][2].AsInt64(), 60);
  EXPECT_EQ(id_rows[1][3].AsInt64(), 30);
  EXPECT_EQ(id_rows[1][4].AsInt64(), 60);

  ASSERT_SUCCESS(ro.Abort());
}

TEST(PipelineP3aTest, S11TryFactorAffineSumGuardedNonNullParity) {
  const Schema in_schema("in", {Column("a", ValueType::kInt64)});
  const Schema out_schema(
      "out", {Column("s", ValueType::kInt64), Column("c", ValueType::kInt64)});
  const Expression affine = BinaryExpressionExp(
      BinaryExpressionExp(ColumnValueExp("a"), BinaryOperation::kMultiply,
                          ConstantValueExp(Value(int64_t{3}))),
      BinaryOperation::kAdd, ConstantValueExp(Value(int64_t{7})));
  const std::vector<Expression> aggs{
      AggregateExpressionExp(AggregationType::kSum, affine),
      AggregateExpressionExp(AggregationType::kCount, nullptr)};
  const auto affine_item = LambProjectionStage::Match(0, affine, in_schema);
  ASSERT_TRUE(affine_item.has_value());
  const std::vector<LambProjectionStage::Item> child_items{*affine_item};
  auto run_once = [&](bool ast_mode,
                      std::string* explain_out =
                          nullptr) -> StatusOr<std::pair<int64_t, int64_t>> {
    std::optional<ScopedEnvVar> ast;
    if (ast_mode) ast.emplace("TINYLAMB_JIT_TIER", "ast");
    PipelineContext ctx(nullptr, QueryMemoryGrant(), 1);
    OocGroupAggSink sink(in_schema, {}, aggs, out_schema);
    sink.BindReduction({0}, {0}, nullptr, child_items);
    RETURN_IF_FAIL(sink.Init(&ctx, 1));

    // Tile 1: ZoneMap satisfies ValueCount()+NullCount()==phys_rows (123+5=128)
    // while conservatively over-reporting NullCount()>0 on a non-null tile.
    DataChunk c1(in_schema, 128);
    for (int64_t i = 0; i < 128; ++i) c1.Append(Row({Value(i)}));
    TileArena a1;
    TileView t1;
    RETURN_IF_FAIL(TileViewFromDataChunk(c1, a1, &t1));
    ZoneMap zm1;
    zm1.AddIntRange(0, 127, 123);
    zm1.AddNulls(5);
    t1.SetZoneMaps({&zm1});
    RETURN_IF_FAIL(sink.ConsumeTile(&ctx, 0, t1));

    // Tile 2: ZoneMap reports NullCount()>0 (112+16=128) and tile has NULLs;
    // must not reuse a null_free=true cache entry from Tile 1.
    DataChunk c2(in_schema, 128);
    for (int64_t i = 0; i < 128; ++i) {
      c2.Append(Row({(i % 8 == 0) ? Value() : Value(i)}));
    }
    TileArena a2;
    TileView t2;
    RETURN_IF_FAIL(TileViewFromDataChunk(c2, a2, &t2));
    ZoneMap zm2;
    zm2.AddIntRange(0, 127, 112);
    zm2.AddNulls(16);
    t2.SetZoneMaps({&zm2});
    RETURN_IF_FAIL(sink.ConsumeTile(&ctx, 0, t2));

    // Tile 3: selection contains kNullRowIndex (must not assert non-null).
    std::vector<uint32_t> sel;
    sel.reserve(65);
    for (uint32_t i = 0; i < 64; ++i) sel.push_back(i);
    sel.push_back(kNullRowIndex);
    TileArena a3;
    TileView t3;
    RETURN_IF_FAIL(TileViewFromDataChunk(c1, a3, &t3));
    t3.SetSelection(sel.data(), static_cast<uint32_t>(sel.size()));
    t3.SetZoneMaps({&zm1});
    RETURN_IF_FAIL(sink.ConsumeTile(&ctx, 0, t3));

    RETURN_IF_FAIL(sink.Combine(&ctx));
    ASSIGN_OR_RETURN(std::shared_ptr<PipelineSource>, src, sink.Finalize(&ctx));
    RETURN_IF_FAIL(src->Open(&ctx));
    DataChunk out;
    ASSIGN_OR_RETURN(bool, more, TestNextChunk(*src, &ctx, &out));
    if (!more || out.Size() != 1U) return Status::kCorrupt;
    if (explain_out != nullptr) {
      std::ostringstream oss;
      sink.DumpExplain(oss, 0);
      *explain_out = oss.str();
    }
    return std::make_pair(out.RowAt(0)[0].AsInt64(), out.RowAt(0)[1].AsInt64());
  };

  using Pair = std::pair<int64_t, int64_t>;
  std::string explain;
  ASSIGN_OR_ASSERT_FAIL(Pair, got, run_once(/*ast_mode=*/false, &explain));
  ASSIGN_OR_ASSERT_FAIL(Pair, ref, run_once(/*ast_mode=*/true));

  int64_t expected_sum = 0;
  for (int64_t i = 0; i < 128; ++i) {
    expected_sum += i * 3 + 7;
    if (i % 8 != 0) {
      expected_sum += i * 3 + 7;
    }
  }
  for (int64_t i = 0; i < 64; ++i) {
    expected_sum += i * 3 + 7;
  }
  const int64_t expected_cnt = 128 + 128 + 65;
  EXPECT_NE(explain.find("affine_sum_batches="), std::string::npos) << explain;
  EXPECT_EQ(got, std::make_pair(expected_sum, expected_cnt));
  EXPECT_EQ(got, ref);
}

TEST(PipelineP3aTest, S2P01DenseOnePassWithDispatchParity) {
  const std::string db_name = "s2_p01_dense_dispatch_" + RandomString();
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create(db_name));
  const ScopeExit cleanup([&]() { db->DeleteAll(); });
  SqlEngine engine(*db);

  auto exec_rows = [&](TransactionContext& tc,
                       const std::string& sql) -> std::vector<Row> {
    auto r = engine.Execute(tc, sql);
    if (!r.HasValue()) {
      ADD_FAILURE() << sql << ": " << engine.LastError();
      return {};
    }
    return r.Value().Collect();
  };

  constexpr int kRows = 4608;
  {
    auto w = db->BeginContext();
    (void)exec_rows(w,
                    "CREATE TABLE s2p01 ("
                    "g INT64, g2 INT64, d_day STRING, total INT64)");
    constexpr std::array<const char*, 5> kDays = {"'Mon'", "'Tue'", "'Wed'",
                                                  "'Thu'", "'Other'"};
    for (int base = 0; base < kRows; base += 256) {
      std::string sql = "INSERT INTO s2p01 VALUES ";
      for (int i = 0; i < 256; ++i) {
        if (i > 0) sql += ", ";
        const int r = base + i;
        const int g = (r < 2048) ? (r % 8) : (r % 16);
        const int g2 = r % 3;
        const char* day = (r % 131 == 0) ? "NULL" : kDays[r % 5];
        const std::string total =
            (r % 97 == 0) ? "NULL" : std::to_string(r % 100 + 1);
        sql += "(" + std::to_string(g) + ", " + std::to_string(g2) + ", " +
               day + ", " + total + ")";
      }
      (void)exec_rows(w, sql);
    }
    ASSERT_SUCCESS(w.PreCommit());
  }
  {
    auto compact = db->BeginContext();
    ASSERT_SUCCESS(db->CompactTableToTlcs(compact, "s2p01"));
    ASSERT_SUCCESS(compact.PreCommit());
  }

  struct Acc {
    int64_t cnt{0};
    int64_t sum_total{0};
    bool has_total{false};
    int64_t sum_mon{0};
    bool has_mon{false};
    int64_t sum_tue{0};
    bool has_tue{false};
    int64_t cnt_wed{0};
    int64_t cnt_thu{0};
  };
  std::map<std::pair<int64_t, int64_t>, Acc> exp1;
  std::map<std::pair<int64_t, int64_t>, Acc> exp2;
  for (int r = 0; r < kRows; ++r) {
    const int64_t g = (r < 2048) ? (r % 8) : (r % 16);
    const int64_t g2 = r % 3;
    const int day = (r % 131 == 0) ? -1 : (r % 5);
    const bool total_null = (r % 97 == 0);
    const int64_t total = total_null ? 0 : (r % 100 + 1);
    for (auto* a : {&exp1[{g, 0}], &exp2[{g, g2}]}) {
      ++a->cnt;
      if (!total_null) {
        a->sum_total += total;
        a->has_total = true;
      }
      if (day == 0) {
        if (!total_null) {
          a->sum_mon += total;
          a->has_mon = true;
        }
      } else {
        a->sum_mon += 0;
        a->has_mon = true;
      }
      if (day == 1) {
        if (!total_null) {
          a->sum_tue += total;
          a->has_tue = true;
        }
      } else {
        a->sum_tue += 0;
        a->has_tue = true;
      }
      if (day == 2) ++a->cnt_wed;
      if (day == 3) ++a->cnt_thu;
    }
  }

  auto check_query = [&](const std::string& sql, size_t ng,
                         const std::map<std::pair<int64_t, int64_t>, Acc>& exp,
                         const char* tag) {
    std::vector<Row> jit_rows;
    std::string explain;
    {
      const ScopedEnvVar sync_jit("TINYLAMB_JIT_SYNC", "1");
      auto ro = db->BeginReadOnlyContext();
      jit_rows = exec_rows(ro, sql);
      const auto ex = exec_rows(ro, "EXPLAIN ANALYZE " + sql);
      for (const Row& r : ex) {
        if (r.Count() > 0 && !r[0].IsNull()) {
          explain += r[0].AsString();
          explain += '\n';
        }
      }
      ASSERT_SUCCESS(ro.Abort());
    }
    std::vector<Row> ast_rows;
    {
      const ScopedEnvVar ast("TINYLAMB_JIT_TIER", "ast");
      auto ro = db->BeginReadOnlyContext();
      ast_rows = exec_rows(ro, sql);
      ASSERT_SUCCESS(ro.Abort());
    }

    EXPECT_NE(explain.find("cond_agg_batches="), std::string::npos)
        << tag << ": " << explain;
    ASSERT_EQ(jit_rows.size(), exp.size()) << tag;
    ASSERT_EQ(ast_rows.size(), exp.size()) << tag;
    int64_t total_cnt = 0;
    size_t idx = 0;
    for (const auto& [k, a] : exp) {
      const Row& jr = jit_rows[idx];
      const Row& ar = ast_rows[idx];
      ++idx;
      EXPECT_EQ(jr[0].AsInt64(), k.first) << tag;
      if (ng == 2) EXPECT_EQ(jr[1].AsInt64(), k.second) << tag;
      const size_t base = ng;
      EXPECT_EQ(jr[base + 0].AsInt64(), a.cnt) << tag;
      EXPECT_EQ(jr[base + 1].IsNull(), !a.has_total) << tag;
      if (a.has_total) EXPECT_EQ(jr[base + 1].AsInt64(), a.sum_total) << tag;
      EXPECT_EQ(jr[base + 2].IsNull(), !a.has_mon) << tag;
      if (a.has_mon) EXPECT_EQ(jr[base + 2].AsInt64(), a.sum_mon) << tag;
      EXPECT_EQ(jr[base + 3].IsNull(), !a.has_tue) << tag;
      if (a.has_tue) EXPECT_EQ(jr[base + 3].AsInt64(), a.sum_tue) << tag;
      EXPECT_EQ(jr[base + 4].AsInt64(), a.cnt_wed) << tag;
      EXPECT_EQ(jr[base + 5].AsInt64(), a.cnt_thu) << tag;
      ASSERT_EQ(jr.Count(), ar.Count()) << tag;
      for (size_t c = 0; c < jr.Count(); ++c) {
        EXPECT_EQ(jr[c], ar[c]) << tag << " col=" << c;
      }
      total_cnt += jr[base + 0].AsInt64();
    }
    EXPECT_EQ(total_cnt, kRows) << tag;
  };

  check_query(
      "SELECT g, COUNT(*), SUM(total), "
      "SUM(CASE WHEN d_day = 'Mon' THEN total ELSE 0 END), "
      "SUM(CASE WHEN d_day = 'Tue' THEN total ELSE 0 END), "
      "COUNT(CASE WHEN d_day = 'Wed' THEN 1 END), "
      "COUNT(CASE WHEN d_day = 'Thu' THEN 1 END) "
      "FROM s2p01 GROUP BY g ORDER BY g",
      1, exp1, "ng=1");
  check_query(
      "SELECT g, g2, COUNT(*), SUM(total), "
      "SUM(CASE WHEN d_day = 'Mon' THEN total ELSE 0 END), "
      "SUM(CASE WHEN d_day = 'Tue' THEN total ELSE 0 END), "
      "COUNT(CASE WHEN d_day = 'Wed' THEN 1 END), "
      "COUNT(CASE WHEN d_day = 'Thu' THEN 1 END) "
      "FROM s2p01 GROUP BY g, g2 ORDER BY g, g2",
      2, exp2, "ng=2");
}

TEST(PipelineP3aTest, S2P13S2P23NarrowIntDispatchAndZeroOnFalseScratch) {
  const Schema in_schema(
      "in", {Column("g", ValueType::kInt64), Column("d", ValueType::kInt64),
             Column("v", ValueType::kInt64)});
  const Schema out_schema(
      "out",
      {Column("g", ValueType::kInt64), Column("s10", ValueType::kInt64),
       Column("s11", ValueType::kInt64), Column("s12", ValueType::kInt64),
       Column("s13", ValueType::kInt64)});
  auto make_arm = [](int64_t k) {
    return AggregateExpressionExp(
        AggregationType::kSum,
        CaseExpressionExp(
            {{BinaryExpressionExp(ColumnValueExp("d"), BinaryOperation::kEquals,
                                  ConstantValueExp(Value(k))),
              ColumnValueExp("v")}},
            ConstantValueExp(Value(int64_t{0}))));
  };
  const std::vector<Expression> aggs{make_arm(10), make_arm(11), make_arm(12),
                                     make_arm(13)};
  std::vector<LambProjectionStage::Item> child_items;
  for (size_t i = 0; i < aggs.size(); ++i) {
    const auto* agg = static_cast<const AggregateExpression*>(aggs[i].get());
    const auto item = LambProjectionStage::Match(i, agg->Child(), in_schema);
    ASSERT_TRUE(item.has_value());
    child_items.push_back(*item);
  }

  struct RowSpec {
    int64_t g;
    std::optional<int64_t> d;
    std::optional<int64_t> v;
  };
  constexpr uint32_t kN = 128;
  std::vector<RowSpec> tile1_rows;
  std::vector<RowSpec> tile2_rows;
  for (uint32_t i = 0; i < kN; ++i) {
    const int64_t g = i % 8;
    const std::optional<int64_t> d =
        (i % 19 == 0) ? std::nullopt
                      : std::optional<int64_t>(10 + (i % 5));  // 14 unmatched
    const std::optional<int64_t> v =
        (i % 13 == 0) ? std::nullopt : std::optional<int64_t>(i + 1);
    tile1_rows.push_back({g, d, v});
  }
  for (uint32_t i = 0; i < kN; ++i) {
    const int64_t g = 4 + (i % 8);
    const std::optional<int64_t> d =
        (i % 17 == 0)
            ? std::nullopt
            : std::optional<int64_t>((i % 6 == 5) ? -5 : 10 + (i % 4));
    const std::optional<int64_t> v =
        (i % 11 == 0) ? std::nullopt : std::optional<int64_t>(i * 2 + 3);
    tile2_rows.push_back({g, d, v});
  }
  // Single-row group 12 matching d=10 with v=NULL: ELSE 0 never taken -> NULL.
  tile2_rows.push_back({12, 10, std::nullopt});

  std::map<int64_t, std::array<std::optional<int64_t>, 4>> expected;
  auto accum_expected = [&](const std::vector<RowSpec>& specs) {
    for (const auto& r : specs) {
      auto& arr = expected[r.g];
      for (int a = 0; a < 4; ++a) {
        if (r.d.has_value() && *r.d == 10 + a) {
          if (r.v.has_value()) {
            arr[a] = arr[a].value_or(0) + *r.v;
          }
        } else {
          arr[a] = arr[a].value_or(0);
        }
      }
    }
  };
  accum_expected(tile1_rows);
  accum_expected(tile2_rows);

  auto make_narrow_tile =
      [&]<typename NarrowT>(
          const std::vector<RowSpec>& specs, PhysTypeKind kind,
          TileArena& arena, std::vector<NarrowT>& disc_buf,
          std::vector<uint64_t>& disc_nulls, TileView* out_tile) -> Status {
    const size_t n = specs.size();
    DataChunk chunk(in_schema, n);
    disc_buf.resize(n);
    disc_nulls.assign((n + 63) / 64, 0);
    size_t null_count = 0;
    for (size_t i = 0; i < n; ++i) {
      const Value dv = specs[i].d.has_value() ? Value(*specs[i].d) : Value();
      const Value vv = specs[i].v.has_value() ? Value(*specs[i].v) : Value();
      chunk.Append(Row({Value(specs[i].g), dv, vv}));
      if (specs[i].d.has_value()) {
        disc_buf[i] = static_cast<NarrowT>(*specs[i].d);
      } else {
        disc_buf[i] = 0;
        disc_nulls[i >> 6U] |= (uint64_t{1} << (i & 63U));
        ++null_count;
      }
    }
    RETURN_IF_FAIL(TileViewFromDataChunk(chunk, arena, out_tile));
    TileColumnView dcol;
    dcol.data = disc_buf.data();
    dcol.null_bm = null_count > 0 ? disc_nulls.data() : nullptr;
    dcol.phys_rows = static_cast<uint32_t>(n);
    dcol.null_count = static_cast<uint32_t>(null_count);
    dcol.logical_type = ValueType::kInt64;
    dcol.phys_type = PhysType{.kind = kind};
    dcol.encoding = TileEncoding::kFlat;
    dcol.repr = ReprFacts{.alignment = alignof(NarrowT)};
    out_tile->SetColumns(static_cast<uint32_t>(n),
                         {out_tile->Col(0), dcol, out_tile->Col(2)});
    return out_tile->Valid() ? Status::kSuccess : Status::kCorrupt;
  };

  PipelineContext ctx(nullptr, QueryMemoryGrant(), 1);
  OocGroupAggSink sink(in_schema, {ColumnValueExp("g")}, aggs, out_schema);
  sink.BindReduction({}, {}, nullptr, child_items);
  ASSERT_SUCCESS(sink.Init(&ctx, 1));
  TileArena a1;
  TileArena a2;
  std::vector<int32_t> d32;
  std::vector<int16_t> d16;
  std::vector<uint64_t> n1;
  std::vector<uint64_t> n2;
  TileView t1;
  TileView t2;
  ASSERT_SUCCESS(
      make_narrow_tile(tile1_rows, PhysTypeKind::kI32, a1, d32, n1, &t1));
  ASSERT_SUCCESS(
      make_narrow_tile(tile2_rows, PhysTypeKind::kI16, a2, d16, n2, &t2));
  ASSERT_SUCCESS(sink.ConsumeTile(&ctx, 0, t1));
  ASSERT_SUCCESS(sink.ConsumeTile(&ctx, 0, t2));
  ASSERT_SUCCESS(sink.Combine(&ctx));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<PipelineSource>, src,
                        sink.Finalize(&ctx));
  std::ostringstream explain;
  sink.DumpExplain(explain, 0);
  EXPECT_NE(explain.str().find("cond_agg_batches="), std::string::npos)
      << explain.str();
  ASSERT_SUCCESS(src->Open(&ctx));
  std::map<int64_t, std::array<std::optional<int64_t>, 4>> got;
  for (;;) {
    DataChunk out;
    ASSIGN_OR_ASSERT_FAIL(bool, more, TestNextChunk(*src, &ctx, &out));
    if (!more) break;
    for (size_t i = 0; i < out.Size(); ++i) {
      const Row r = out.RowAt(i);
      std::array<std::optional<int64_t>, 4> arr{};
      for (int a = 0; a < 4; ++a) {
        if (!r[1 + a].IsNull()) arr[a] = r[1 + a].AsInt64();
      }
      got[r[0].AsInt64()] = arr;
    }
  }
  EXPECT_EQ(got, expected);
}

TEST(PipelineP3aTest, FusedMapGroupAggLargeMissQueueParity) {
  if (!JitInt64Kernels::Available() || !StageEvalEnabled()) {
    GTEST_SKIP() << "LLVM fused stage JIT unavailable";
  }
  const ScopedEnvVar sync_jit("TINYLAMB_JIT_SYNC", "1");
  const ScopedEnvVar threshold("TINYLAMB_JIT_THRESHOLD_ROWS", "16");

  const Schema in_schema("fm_miss", {Column("k", ValueType::kInt64),
                                     Column("price", ValueType::kDouble),
                                     Column("qty", ValueType::kInt64)});
  const Schema out_schema(
      "fm_miss_out",
      {Column("k", ValueType::kInt64), Column("s_p", ValueType::kDouble),
       Column("s_q", ValueType::kInt64), Column("cnt", ValueType::kInt64)});
  const Expression price_mul =
      BinaryExpressionExp(ColumnValueExp("price"), BinaryOperation::kMultiply,
                          ConstantValueExp(Value(1.5)));
  const std::vector<Expression> aggs{
      AggregateExpressionExp(AggregationType::kSum, price_mul),
      AggregateExpressionExp(AggregationType::kSum, ColumnValueExp("qty")),
      AggregateExpressionExp(AggregationType::kCount, nullptr)};

  struct RowSpec {
    std::optional<int64_t> k;
    std::optional<double> price;
    std::optional<int64_t> qty;
  };
  using AggMap = std::map<
      std::optional<int64_t>,
      std::tuple<std::optional<uint64_t>, std::optional<int64_t>, int64_t>>;

  auto make_tile = [&](const std::vector<RowSpec>& specs, TileArena& arena,
                       TileView* out_tile) -> Status {
    DataChunk chunk(in_schema, specs.size());
    for (const auto& r : specs) {
      chunk.Append(Row({r.k.has_value() ? Value(*r.k) : Value(),
                        r.price.has_value() ? Value(*r.price) : Value(),
                        r.qty.has_value() ? Value(*r.qty) : Value()}));
    }
    return TileViewFromDataChunk(chunk, arena, out_tile);
  };
  auto run_case = [&](const std::vector<std::vector<RowSpec>>& tiles,
                      bool force_ast, std::vector<uint64_t>* fused_after,
                      AggMap* out_map) {
    std::optional<ScopedEnvVar> ast;
    if (force_ast) ast.emplace("TINYLAMB_JIT_TIER", "ast");
    PipelineContext ctx(nullptr, QueryMemoryGrant(), 1);
    OocGroupAggSink sink(in_schema, {ColumnValueExp("k")}, aggs, out_schema);
    ASSERT_SUCCESS(sink.Init(&ctx, 1));
    fused_after->clear();
    for (const auto& specs : tiles) {
      TileArena arena;
      TileView tile;
      ASSERT_SUCCESS(make_tile(specs, arena, &tile));
      ASSERT_SUCCESS(sink.ConsumeTile(&ctx, 0, tile));
      fused_after->push_back(ctx.fused_map_group_agg_batches.load());
    }
    ASSERT_SUCCESS(sink.Combine(&ctx));
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<PipelineSource>, src,
                          sink.Finalize(&ctx));
    fused_after->push_back(ctx.fused_map_group_agg_batches.load());
    ASSERT_SUCCESS(src->Open(&ctx));
    out_map->clear();
    for (;;) {
      DataChunk out;
      ASSIGN_OR_ASSERT_FAIL(bool, more, TestNextChunk(*src, &ctx, &out));
      if (!more) break;
      for (size_t i = 0; i < out.Size(); ++i) {
        const Row r = out.RowAt(i);
        const std::optional<int64_t> k =
            r[0].IsNull() ? std::nullopt
                          : std::optional<int64_t>(r[0].AsInt64());
        const std::optional<uint64_t> sp =
            r[1].IsNull() ? std::nullopt
                          : std::optional<uint64_t>(
                                std::bit_cast<uint64_t>(r[1].AsDouble()));
        const std::optional<int64_t> sq =
            r[2].IsNull() ? std::nullopt
                          : std::optional<int64_t>(r[2].AsInt64());
        (*out_map)[k] = {sp, sq, r[3].AsInt64()};
      }
    }
  };
  auto price_for = [](size_t i) -> std::optional<double> {
    if (i % 13 == 0) return std::nullopt;
    return 0.25 * static_cast<double>((i % 16) + 1);
  };
  auto qty_for = [](size_t i) -> std::optional<int64_t> {
    if (i % 17 == 0) return std::nullopt;
    return static_cast<int64_t>((i % 19) + 1);
  };

  // Case 1: >64 misses (772 misses across 128 new groups incl. NULL) stays
  // fused across tiles 1, 2, and 3.
  std::vector<RowSpec> c1_t1(kDefaultVectorSize);
  std::vector<RowSpec> c1_t2(kDefaultVectorSize);
  std::vector<RowSpec> c1_t3(kDefaultVectorSize);
  for (size_t i = 0; i < kDefaultVectorSize; ++i) {
    c1_t1[i] = {int64_t{0}, price_for(i), qty_for(i)};
    if (i < 762) {
      c1_t2[i] = {static_cast<int64_t>((i % 127) + 1), price_for(i + 1),
                  qty_for(i + 1)};
    } else if (i < 772) {
      c1_t2[i] = {std::nullopt, price_for(i + 1), qty_for(i + 1)};
    } else {
      c1_t2[i] = {int64_t{0}, price_for(i + 1), qty_for(i + 1)};
    }
    const size_t mod = i % 129;
    c1_t3[i] = {mod == 128 ? std::nullopt
                           : std::optional<int64_t>(static_cast<int64_t>(mod)),
                price_for(i + 2), qty_for(i + 2)};
  }
  std::vector<uint64_t> jit_batches;
  std::vector<uint64_t> ast_batches;
  AggMap jit_out;
  AggMap ast_out;
  run_case({c1_t1, c1_t2, c1_t3}, false, &jit_batches, &jit_out);
  run_case({c1_t1, c1_t2, c1_t3}, true, &ast_batches, &ast_out);
  ASSERT_EQ(jit_batches.size(), 4U);
  EXPECT_EQ(jit_batches.back(), 3U);
  EXPECT_EQ(ast_batches.back(), 0U);
  EXPECT_EQ(jit_out.size(), 129U);
  EXPECT_EQ(jit_out, ast_out);

  // Case 2: 1024 distinct misses (1023 new keys + NULL) in a single full tile,
  // followed by a post-256 tile mixing hits, NULLs, and additional new keys.
  std::vector<RowSpec> c2_t1(kDefaultVectorSize);
  std::vector<RowSpec> c2_t2(kDefaultVectorSize);
  std::vector<RowSpec> c2_t3(kDefaultVectorSize);
  for (size_t i = 0; i < kDefaultVectorSize; ++i) {
    c2_t1[i] = {int64_t{0}, price_for(i), qty_for(i)};
    c2_t2[i] = {i == 1023 ? std::nullopt
                          : std::optional<int64_t>(static_cast<int64_t>(i + 1)),
                price_for(i + 3), qty_for(i + 3)};
    if (i % 11 == 0) {
      c2_t3[i] = {std::nullopt, price_for(i + 5), qty_for(i + 5)};
    } else if (i % 5 == 0) {
      c2_t3[i] = {static_cast<int64_t>(1024 + (i % 77)), price_for(i + 5),
                  qty_for(i + 5)};
    } else {
      c2_t3[i] = {static_cast<int64_t>(i % 1024), price_for(i + 5),
                  qty_for(i + 5)};
    }
  }
  run_case({c2_t1, c2_t2, c2_t3}, false, &jit_batches, &jit_out);
  run_case({c2_t1, c2_t2, c2_t3}, true, &ast_batches, &ast_out);
  ASSERT_EQ(jit_batches.size(), 4U);
  // Tile 1 and the 1024-miss tile 2 must both commit on the fused JIT path.
  EXPECT_EQ(jit_batches.back(), 2U);
  EXPECT_EQ(ast_batches.back(), 0U);
  EXPECT_GT(jit_out.size(), 1024U);
  EXPECT_EQ(jit_out, ast_out);
}

TEST(PipelineP3aTest, FusedStarProbeGroupAggLargeMissQueueParity) {
  if (!JitInt64Kernels::Available() || !StageEvalEnabled()) {
    GTEST_SKIP() << "LLVM fused stage JIT unavailable";
  }
  const ScopedEnvVar sync_jit("TINYLAMB_JIT_SYNC", "1");
  const ScopedEnvVar threshold("TINYLAMB_JIT_THRESHOLD_ROWS", "16");

  // Dim keys 0..1199 map to grp=k; key 1200 maps to grp=NULL.
  constexpr int64_t kNullGrpKey = 1200;
  constexpr size_t kDimRows = 1201;
  const Schema dim_schema("fs_dim", {Column("k", ValueType::kInt64),
                                     Column("grp", ValueType::kInt64),
                                     Column("w", ValueType::kDouble)});
  const Schema leaf_schema("fs_leaf", {Column("fk", ValueType::kInt64),
                                       Column("price", ValueType::kDouble),
                                       Column("qty", ValueType::kInt64)});
  const Schema sink_schema(
      "fs_in",
      {Column("grp", ValueType::kInt64), Column("w", ValueType::kDouble),
       Column("price", ValueType::kDouble), Column("qty", ValueType::kInt64)});
  const Schema out_schema(
      "fs_out",
      {Column("grp", ValueType::kInt64), Column("s_pw", ValueType::kDouble),
       Column("s_q", ValueType::kInt64), Column("cnt", ValueType::kInt64)});
  const Expression pw = BinaryExpressionExp(
      ColumnValueExp("price"), BinaryOperation::kMultiply, ColumnValueExp("w"));
  const std::vector<Expression> aggs{
      AggregateExpressionExp(AggregationType::kSum, pw),
      AggregateExpressionExp(AggregationType::kSum, ColumnValueExp("qty")),
      AggregateExpressionExp(AggregationType::kCount, nullptr)};

  DataChunk dim_chunk(dim_schema, kDimRows);
  std::vector<uint32_t> dim_heads(kDimRows, UINT32_MAX);
  std::vector<std::optional<int64_t>> dim_grp(kDimRows);
  std::vector<double> dim_w(kDimRows);
  for (size_t k = 0; k < kDimRows; ++k) {
    dim_heads[k] = static_cast<uint32_t>(k);
    dim_grp[k] = (static_cast<int64_t>(k) == kNullGrpKey)
                     ? std::nullopt
                     : std::optional<int64_t>(static_cast<int64_t>(k));
    dim_w[k] = 0.5 * static_cast<double>((k % 4) + 1);
    dim_chunk.Append(Row({Value(static_cast<int64_t>(k)),
                          dim_grp[k].has_value() ? Value(*dim_grp[k]) : Value(),
                          Value(dim_w[k])}));
  }
  TileArena dim_arena;
  TileView dim_tile;
  ASSERT_SUCCESS(TileViewFromDataChunk(dim_chunk, dim_arena, &dim_tile));
  const std::array<OocGroupAggSink::StarProbeLeafView::StepView, 1> steps{{
      {.layout = StageProgram::HtLayout::kDirectArray,
       .key_from_leaf = true,
       .key_dim_idx = 0,
       .key_col_idx = 0,
       .table_ptr = dim_heads.data(),
       .param0 = 0,
       .param1 = static_cast<uint64_t>(kDimRows - 1),
       .entries_ptr = nullptr,
       .build_tile = &dim_tile,
       .is_semi = false,
       .is_anti = false},
  }};
  const std::array<OocGroupAggSink::StarProbeLeafView::ColOrigin, 4> out_cols{{
      {.from_leaf = false, .dim_idx = 0, .col_idx = 1},
      {.from_leaf = false, .dim_idx = 0, .col_idx = 2},
      {.from_leaf = true, .dim_idx = 0, .col_idx = 1},
      {.from_leaf = true, .dim_idx = 0, .col_idx = 2},
  }};

  struct FactSpec {
    std::optional<int64_t> fk;
    std::optional<double> price;
    std::optional<int64_t> qty;
  };
  using AggMap = std::map<
      std::optional<int64_t>,
      std::tuple<std::optional<uint64_t>, std::optional<int64_t>, int64_t>>;

  auto make_leaf_tile = [&](const std::vector<FactSpec>& specs,
                            TileArena& arena, TileView* out_tile) -> Status {
    DataChunk chunk(leaf_schema, specs.size());
    for (const auto& r : specs) {
      chunk.Append(Row({r.fk.has_value() ? Value(*r.fk) : Value(),
                        r.price.has_value() ? Value(*r.price) : Value(),
                        r.qty.has_value() ? Value(*r.qty) : Value()}));
    }
    return TileViewFromDataChunk(chunk, arena, out_tile);
  };
  auto run_jit = [&](const std::vector<std::vector<FactSpec>>& tiles,
                     std::vector<std::pair<uint64_t, uint64_t>>* step_stats,
                     std::vector<bool>* used_fused, uint64_t* fused_batches,
                     AggMap* out_map) {
    PipelineContext ctx(nullptr, QueryMemoryGrant(), 1);
    OocGroupAggSink sink(sink_schema, {ColumnValueExp("grp")}, aggs,
                         out_schema);
    ASSERT_SUCCESS(sink.Init(&ctx, 1));
    ASSERT_TRUE(sink.CanConsumeStarProbeLeaf());
    step_stats->clear();
    used_fused->clear();
    for (const auto& specs : tiles) {
      TileArena arena;
      TileView leaf;
      ASSERT_SUCCESS(make_leaf_tile(specs, arena, &leaf));
      OocGroupAggSink::StarProbeLeafView view{
          .steps = steps,
          .out_cols = out_cols,
          .leaf = &leaf,
          .leaf_row_map = nullptr,
          .slice_n = specs.size(),
      };
      std::array<uint64_t, 1> hits{};
      std::array<uint64_t, 1> nrej{};
      ASSIGN_OR_ASSERT_FAIL(
          std::optional<size_t>, matched,
          sink.TryConsumeStarProbeLeaf(&ctx, 0, view, {}, hits, nrej));
      if (matched.has_value()) {
        EXPECT_EQ(*matched, static_cast<size_t>(hits[0]));
        step_stats->push_back({hits[0], nrej[0]});
        used_fused->push_back(true);
      } else {
        DataChunk joined(sink_schema, specs.size());
        uint64_t fb_hits = 0;
        uint64_t fb_nrej = 0;
        for (const auto& r : specs) {
          if (!r.fk.has_value()) {
            ++fb_nrej;
            continue;
          }
          const int64_t fk = *r.fk;
          if (fk < 0 || static_cast<size_t>(fk) >= kDimRows) continue;
          ++fb_hits;
          const size_t d = static_cast<size_t>(fk);
          joined.Append(Row(
              {dim_grp[d].has_value() ? Value(*dim_grp[d]) : Value(),
               Value(dim_w[d]), r.price.has_value() ? Value(*r.price) : Value(),
               r.qty.has_value() ? Value(*r.qty) : Value()}));
        }
        step_stats->push_back({fb_hits, fb_nrej});
        used_fused->push_back(false);
        if (joined.Size() > 0) {
          TileArena fb_arena;
          TileView fb_tile;
          ASSERT_SUCCESS(TileViewFromDataChunk(joined, fb_arena, &fb_tile));
          ASSERT_SUCCESS(sink.ConsumeTile(&ctx, 0, fb_tile));
        }
      }
    }
    ASSERT_SUCCESS(sink.Combine(&ctx));
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<PipelineSource>, src,
                          sink.Finalize(&ctx));
    *fused_batches = ctx.fused_star_group_agg_batches.load();
    ASSERT_SUCCESS(src->Open(&ctx));
    out_map->clear();
    for (;;) {
      DataChunk out;
      ASSIGN_OR_ASSERT_FAIL(bool, more, TestNextChunk(*src, &ctx, &out));
      if (!more) break;
      for (size_t i = 0; i < out.Size(); ++i) {
        const Row r = out.RowAt(i);
        const std::optional<int64_t> g =
            r[0].IsNull() ? std::nullopt
                          : std::optional<int64_t>(r[0].AsInt64());
        const std::optional<uint64_t> spw =
            r[1].IsNull() ? std::nullopt
                          : std::optional<uint64_t>(
                                std::bit_cast<uint64_t>(r[1].AsDouble()));
        const std::optional<int64_t> sq =
            r[2].IsNull() ? std::nullopt
                          : std::optional<int64_t>(r[2].AsInt64());
        (*out_map)[g] = {spw, sq, r[3].AsInt64()};
      }
    }
  };
  auto run_ast = [&](const std::vector<std::vector<FactSpec>>& tiles,
                     std::vector<std::pair<uint64_t, uint64_t>>* step_stats,
                     AggMap* out_map) {
    const ScopedEnvVar ast("TINYLAMB_JIT_TIER", "ast");
    PipelineContext ctx(nullptr, QueryMemoryGrant(), 1);
    OocGroupAggSink sink(sink_schema, {ColumnValueExp("grp")}, aggs,
                         out_schema);
    ASSERT_SUCCESS(sink.Init(&ctx, 1));
    step_stats->clear();
    for (const auto& specs : tiles) {
      DataChunk joined(sink_schema, specs.size());
      uint64_t hits = 0;
      uint64_t nrej = 0;
      for (const auto& r : specs) {
        if (!r.fk.has_value()) {
          ++nrej;
          continue;
        }
        const int64_t fk = *r.fk;
        if (fk < 0 || static_cast<size_t>(fk) >= kDimRows) continue;
        ++hits;
        const size_t d = static_cast<size_t>(fk);
        joined.Append(Row(
            {dim_grp[d].has_value() ? Value(*dim_grp[d]) : Value(),
             Value(dim_w[d]), r.price.has_value() ? Value(*r.price) : Value(),
             r.qty.has_value() ? Value(*r.qty) : Value()}));
      }
      step_stats->push_back({hits, nrej});
      if (joined.Size() > 0) {
        TileArena arena;
        TileView tile;
        ASSERT_SUCCESS(TileViewFromDataChunk(joined, arena, &tile));
        ASSERT_SUCCESS(sink.ConsumeTile(&ctx, 0, tile));
      }
    }
    ASSERT_SUCCESS(sink.Combine(&ctx));
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<PipelineSource>, src,
                          sink.Finalize(&ctx));
    EXPECT_EQ(ctx.fused_star_group_agg_batches.load(), 0U);
    ASSERT_SUCCESS(src->Open(&ctx));
    out_map->clear();
    for (;;) {
      DataChunk out;
      ASSIGN_OR_ASSERT_FAIL(bool, more, TestNextChunk(*src, &ctx, &out));
      if (!more) break;
      for (size_t i = 0; i < out.Size(); ++i) {
        const Row r = out.RowAt(i);
        const std::optional<int64_t> g =
            r[0].IsNull() ? std::nullopt
                          : std::optional<int64_t>(r[0].AsInt64());
        const std::optional<uint64_t> spw =
            r[1].IsNull() ? std::nullopt
                          : std::optional<uint64_t>(
                                std::bit_cast<uint64_t>(r[1].AsDouble()));
        const std::optional<int64_t> sq =
            r[2].IsNull() ? std::nullopt
                          : std::optional<int64_t>(r[2].AsInt64());
        (*out_map)[g] = {spw, sq, r[3].AsInt64()};
      }
    }
  };
  auto price_for = [](size_t i) -> std::optional<double> {
    if (i % 13 == 0) return std::nullopt;
    return 0.25 * static_cast<double>((i % 16) + 1);
  };
  auto qty_for = [](size_t i) -> std::optional<int64_t> {
    if (i % 17 == 0) return std::nullopt;
    return static_cast<int64_t>((i % 19) + 1);
  };

  // Case 1: >64 misses (772 misses across 128 new groups incl. NULL grp) stays
  // fused across tiles 1, 2, and 3, with exact star-probe hit/null counts.
  std::vector<FactSpec> c1_t1(kDefaultVectorSize);
  std::vector<FactSpec> c1_t2(kDefaultVectorSize);
  std::vector<FactSpec> c1_t3(kDefaultVectorSize);
  for (size_t i = 0; i < kDefaultVectorSize; ++i) {
    c1_t1[i] = {int64_t{0}, price_for(i), qty_for(i)};
    if (i < 762) {
      c1_t2[i] = {static_cast<int64_t>((i % 127) + 1), price_for(i + 1),
                  qty_for(i + 1)};
    } else if (i < 772) {
      c1_t2[i] = {kNullGrpKey, price_for(i + 1), qty_for(i + 1)};
    } else {
      c1_t2[i] = {int64_t{0}, price_for(i + 1), qty_for(i + 1)};
    }
    if (i % 29 == 0) {
      c1_t3[i] = {std::nullopt, price_for(i + 2), qty_for(i + 2)};
    } else {
      const size_t mod = i % 129;
      c1_t3[i] = {mod == 128 ? kNullGrpKey : static_cast<int64_t>(mod),
                  price_for(i + 2), qty_for(i + 2)};
    }
  }
  std::vector<std::pair<uint64_t, uint64_t>> jit_stats;
  std::vector<std::pair<uint64_t, uint64_t>> ast_stats;
  std::vector<bool> used_fused;
  uint64_t fused_batches = 0;
  AggMap jit_out;
  AggMap ast_out;
  run_jit({c1_t1, c1_t2, c1_t3}, &jit_stats, &used_fused, &fused_batches,
          &jit_out);
  run_ast({c1_t1, c1_t2, c1_t3}, &ast_stats, &ast_out);
  EXPECT_EQ(used_fused, (std::vector<bool>{true, true, true}));
  EXPECT_EQ(fused_batches, 3U);
  EXPECT_EQ(jit_stats, ast_stats);
  EXPECT_EQ(jit_out.size(), 129U);
  EXPECT_EQ(jit_out, ast_out);

  // Case 2: 1024 distinct misses (1023 new groups + NULL grp) in a single full
  // tile, followed by a post-256 tile with NULL fk and unmatched fk=9999.
  std::vector<FactSpec> c2_t1(kDefaultVectorSize);
  std::vector<FactSpec> c2_t2(kDefaultVectorSize);
  std::vector<FactSpec> c2_t3(kDefaultVectorSize);
  for (size_t i = 0; i < kDefaultVectorSize; ++i) {
    c2_t1[i] = {int64_t{0}, price_for(i), qty_for(i)};
    c2_t2[i] = {i == 1023 ? kNullGrpKey : static_cast<int64_t>(i + 1),
                price_for(i + 3), qty_for(i + 3)};
    if (i % 19 == 0) {
      c2_t3[i] = {std::nullopt, price_for(i + 5), qty_for(i + 5)};
    } else if (i % 23 == 0) {
      c2_t3[i] = {int64_t{9999}, price_for(i + 5), qty_for(i + 5)};
    } else if (i % 11 == 0) {
      c2_t3[i] = {kNullGrpKey, price_for(i + 5), qty_for(i + 5)};
    } else if (i % 5 == 0) {
      c2_t3[i] = {static_cast<int64_t>(1024 + (i % 77)), price_for(i + 5),
                  qty_for(i + 5)};
    } else {
      c2_t3[i] = {static_cast<int64_t>(i % 1024), price_for(i + 5),
                  qty_for(i + 5)};
    }
  }
  run_jit({c2_t1, c2_t2, c2_t3}, &jit_stats, &used_fused, &fused_batches,
          &jit_out);
  run_ast({c2_t1, c2_t2, c2_t3}, &ast_stats, &ast_out);
  // Tile 1 and the 1024-miss tile 2 must both commit on the fused JIT path;
  // tile 3 (>256 groups) cleanly returns not_fused for caller fallback.
  EXPECT_EQ(used_fused, (std::vector<bool>{true, true, false}));
  EXPECT_EQ(fused_batches, 2U);
  EXPECT_EQ(jit_stats, ast_stats);
  EXPECT_GT(jit_out.size(), 1024U);
  EXPECT_EQ(jit_out, ast_out);
}

TEST(PipelineP3aTest,
     SevenResidentHashTablesDoNotAmplifyGrowingConsumerBudget) {
  auto& budget = ProcessMemoryBudget::Global();
  budget.ResetForTest(size_t{4} << 20, 0, 0, false);
  const ScopeExit restore(RestoreProcessBudget);

  QueryMemoryCoordinator coordinator(&budget);
  constexpr size_t kInitialGrant = size_t{256} << 10;
  auto make_seven_resident =
      [](PipelineContext* pctx,
         std::vector<std::shared_ptr<OocHashJoinContext>>* out_joins,
         size_t* expected_fixed) {
        const Schema tiny_schema("t", {Column("k", ValueType::kInt64),
                                       Column("v", ValueType::kInt64)});
        DataChunk tiny_chunk;
        tiny_chunk.Initialize(tiny_schema, 8);
        for (int64_t i = 0; i < 8; ++i) {
          tiny_chunk.Append(Row({Value(i), Value(i * 10)}));
        }
        *expected_fixed = 0;
        for (int t = 0; t < 7; ++t) {
          OocHashJoinSpec spec;
          spec.left_schema = spec.right_schema = tiny_schema;
          spec.kind = JoinKind::kInner;
          spec.left_cols = {0};
          spec.right_cols = {0};
          auto jc = std::make_shared<OocHashJoinContext>(std::move(spec));
          OocHashBuildSink sink(jc, "TinyBuild" + std::to_string(t));
          ASSERT_SUCCESS(sink.Init(pctx, 1));
          ASSERT_SUCCESS(TestConsumeChunk(sink, pctx, 0, tiny_chunk));
          ASSERT_SUCCESS(sink.Combine(pctx));
          ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<PipelineSource>, out,
                                sink.Finalize(pctx));
          (void)out;

          ASSERT_FALSE(jc->spilled);
          ASSERT_TRUE(jc->resident_guard.has_value());
          EXPECT_TRUE(jc->resident_guard->IsResident());
          ASSERT_NE(jc->resident_grant_cache, nullptr);
          *expected_fixed += jc->resident_grant_cache->HeldBytes();
          out_joins->push_back(std::move(jc));
        }
        EXPECT_GT(*expected_fixed, 0U);
        EXPECT_EQ(pctx->grant.ActiveConsumerCount(), 7U);
        EXPECT_EQ(pctx->grant.GrowingConsumerCount(), 0U);
        EXPECT_EQ(pctx->grant.FixedResidentBytes(), *expected_fixed);
      };

  constexpr size_t kHeadroomCap = size_t{1} << 20;
  {
    SCOPED_TRACE("OocGroupAggSink");
    ASSIGN_OR_ASSERT_FAIL(
        QueryMemoryGrant, grant,
        coordinator.AcquireGrant(kInitialGrant, kInitialGrant));
    grant.EnableAutoGrow(true);
    PipelineContext pctx(nullptr, std::move(grant), 1);
    std::vector<std::shared_ptr<OocHashJoinContext>> resident_joins;
    size_t expected_fixed = 0;
    make_seven_resident(&pctx, &resident_joins, &expected_fixed);
    ASSERT_FALSE(HasFailure());

    {
      auto growing_guard = pctx.grant.TrackActiveConsumer();
      const size_t granted = pctx.grant.GrantedBytes();
      EXPECT_EQ(pctx.grant.ActiveConsumerCount(), 8U);
      EXPECT_EQ(pctx.grant.GrowingConsumerCount(), 1U);
      EXPECT_EQ(pctx.grant.OperatorBudgetBytes(), granted - expected_fixed);
    }

    // Leave only 1 MiB of idle pool headroom above the initial grant so an 8x
    // amplification would fail to grow and spill.
    const size_t granted_before = pctx.grant.GrantedBytes();
    ASSERT_GT(budget.SoftLimit(), budget.TotalUsed() + kHeadroomCap);
    ProcessMemoryCharge cap_charge(
        MemoryPoolKind::kStorage,
        budget.SoftLimit() - budget.TotalUsed() - kHeadroomCap);
    ASSERT_TRUE(cap_charge.Ok());

    OocQueryMetrics metrics;
    OocQueryScope scope(&metrics, &pctx.grant);
    const Schema agg_in("a", {Column("k", ValueType::kVarChar),
                              Column("v", ValueType::kInt64)});
    const Schema agg_out("ao", {Column("k", ValueType::kVarChar),
                                Column("s", ValueType::kInt64)});
    std::vector<Expression> groups{ColumnValueExp("k")};
    std::vector<Expression> aggs{
        AggregateExpressionExp(AggregationType::kSum, ColumnValueExp("v"))};
    OocGroupAggSink agg(agg_in, groups, aggs, agg_out);
    ASSERT_SUCCESS(agg.Init(&pctx, 1));
    const std::string grp_pad(64, 'g');
    DataChunk batch;
    batch.Initialize(agg_in, 1024);
    for (int64_t i = 0; i < 4000; ++i) {
      batch.Append(
          Row({Value(grp_pad + "group_key_" + std::to_string(i)), Value(i)}));
      if (batch.Size() == 1024) {
        ASSERT_SUCCESS(TestConsumeChunk(agg, &pctx, 0, batch));
        batch.Initialize(agg_in, 1024);
      }
    }
    if (!batch.Empty()) {
      ASSERT_SUCCESS(TestConsumeChunk(agg, &pctx, 0, batch));
    }
    ASSERT_SUCCESS(agg.Combine(&pctx));
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<PipelineSource>, src,
                          agg.Finalize(&pctx));
    ASSERT_SUCCESS(src->Open(&pctx));
    size_t out_rows = 0;
    DataChunk out;
    while (true) {
      ASSIGN_OR_ASSERT_FAIL(bool, more, TestNextChunk(*src, &pctx, &out));
      if (!more) {
        break;
      }
      out_rows += out.Size();
    }

    EXPECT_EQ(out_rows, 4000U);
    EXPECT_EQ(metrics.spill_bytes.load(), 0U);
    EXPECT_GT(pctx.grant.GrantedBytes(), granted_before);
    EXPECT_LE(pctx.grant.GrantedBytes() - granted_before, kHeadroomCap);

    for (auto& jc : resident_joins) {
      jc->ReleaseResidentMemory();
    }
    EXPECT_EQ(pctx.grant.FixedResidentBytes(), 0U);
    EXPECT_EQ(pctx.grant.ActiveConsumerCount(), 0U);
    EXPECT_EQ(pctx.grant.UsedBytes(), 0U);
  }

  {
    SCOPED_TRACE("OocHashBuildSink");
    ASSIGN_OR_ASSERT_FAIL(
        QueryMemoryGrant, grant,
        coordinator.AcquireGrant(kInitialGrant, kInitialGrant));
    grant.EnableAutoGrow(true);
    PipelineContext pctx(nullptr, std::move(grant), 1);
    std::vector<std::shared_ptr<OocHashJoinContext>> resident_joins;
    size_t expected_fixed = 0;
    make_seven_resident(&pctx, &resident_joins, &expected_fixed);
    ASSERT_FALSE(HasFailure());

    const size_t granted_before = pctx.grant.GrantedBytes();
    ASSERT_GT(budget.SoftLimit(), budget.TotalUsed() + kHeadroomCap);
    ProcessMemoryCharge cap_charge(
        MemoryPoolKind::kStorage,
        budget.SoftLimit() - budget.TotalUsed() - kHeadroomCap);
    ASSERT_TRUE(cap_charge.Ok());

    const Schema wide_schema("w", {Column("k", ValueType::kInt64),
                                   Column("p", ValueType::kVarChar)});
    OocHashJoinSpec spec;
    spec.left_schema = spec.right_schema = wide_schema;
    spec.kind = JoinKind::kInner;
    spec.left_cols = {0};
    spec.right_cols = {0};
    auto join8 = std::make_shared<OocHashJoinContext>(std::move(spec));
    OocHashBuildSink sink8(join8, "Build8");
    ASSERT_SUCCESS(sink8.Init(&pctx, 1));
    const std::string pad(128, 'x');
    DataChunk batch;
    batch.Initialize(wide_schema, 1024);
    for (int64_t i = 0; i < 4000; ++i) {
      batch.Append(Row({Value(i), Value(pad + std::to_string(i))}));
      if (batch.Size() == 1024) {
        ASSERT_SUCCESS(TestConsumeChunk(sink8, &pctx, 0, batch));
        batch.Initialize(wide_schema, 1024);
      }
    }
    if (!batch.Empty()) {
      ASSERT_SUCCESS(TestConsumeChunk(sink8, &pctx, 0, batch));
    }
    ASSERT_SUCCESS(sink8.Combine(&pctx));
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<PipelineSource>, out,
                          sink8.Finalize(&pctx));
    (void)out;

    EXPECT_FALSE(join8->spilled);
    EXPECT_GT(pctx.grant.GrantedBytes(), granted_before);
    EXPECT_LE(pctx.grant.GrantedBytes() - granted_before, kHeadroomCap);
    ASSERT_TRUE(join8->resident_guard.has_value());
    EXPECT_TRUE(join8->resident_guard->IsResident());
    EXPECT_EQ(pctx.grant.FixedResidentBytes(),
              expected_fixed + join8->resident_grant_cache->HeldBytes());

    join8->ReleaseResidentMemory();
    EXPECT_EQ(pctx.grant.FixedResidentBytes(), expected_fixed);
    for (auto& jc : resident_joins) {
      jc->ReleaseResidentMemory();
    }
    EXPECT_EQ(pctx.grant.FixedResidentBytes(), 0U);
    EXPECT_EQ(pctx.grant.ActiveConsumerCount(), 0U);
    EXPECT_EQ(pctx.grant.UsedBytes(), 0U);
  }
}

TEST(PipelineP3aTest,
     OocGroupAggSinkGrowsFromReclaimedColumnarUnderSoftLimitPressure) {
  auto run_case = [](bool pin_columnar, bool always_spill) {
    SCOPED_TRACE(testing::Message()
                 << "pin=" << pin_columnar << " always_spill=" << always_spill);
    auto& budget = ProcessMemoryBudget::Global();
    budget.ResetForTest(size_t{4} << 20, 0, 0, false);
    const ScopeExit restore(RestoreProcessBudget);
    budget.SetTestAlwaysSpill(always_spill);
    const ScopeExit restore_spill([&] { budget.SetTestAlwaysSpill(false); });

    QueryMemoryCoordinator coordinator(&budget);
    constexpr size_t kInitialGrant = size_t{64} << 10;
    ASSIGN_OR_ASSERT_FAIL(
        QueryMemoryGrant, grant,
        coordinator.AcquireGrant(kInitialGrant, kInitialGrant));
    grant.EnableAutoGrow(true);
    PipelineContext pctx(nullptr, std::move(grant), 1);

    ProcessMemoryCharge col_charge(MemoryPoolKind::kColumnar, size_t{2} << 20);
    ASSERT_TRUE(col_charge.Ok());
    std::atomic<size_t> reclaim_calls{0};
    ScopedReclaimHook hook(ReclaimStage::kColumnar, [&](size_t target) {
      reclaim_calls.fetch_add(1, std::memory_order_relaxed);
      if (pin_columnar) {
        return size_t{0};
      }
      const size_t drop = std::min(target, col_charge.Bytes());
      col_charge.Release(drop);
      return drop;
    });

    const size_t fill = budget.SoftLimit() - budget.TotalUsed();
    ProcessMemoryCharge pressure(MemoryPoolKind::kStorage, fill);
    ASSERT_TRUE(pressure.Ok());
    ASSERT_TRUE(pctx.grant.IsBudgetUnderPressure());

    OocQueryMetrics metrics;
    OocQueryScope scope(&metrics, &pctx.grant);
    const Schema in_schema("t", {Column("k", ValueType::kVarChar),
                                 Column("v", ValueType::kInt64)});
    const Schema out_schema("o", {Column("k", ValueType::kVarChar),
                                  Column("s", ValueType::kInt64)});
    std::vector<Expression> groups{ColumnValueExp("k")};
    std::vector<Expression> aggs{
        AggregateExpressionExp(AggregationType::kSum, ColumnValueExp("v"))};
    OocGroupAggSink sink(in_schema, groups, aggs, out_schema);
    ASSERT_SUCCESS(sink.Init(&pctx, 1));
    DataChunk batch;
    batch.Initialize(in_schema, 1024);
    for (int64_t i = 0; i < 2000; ++i) {
      batch.Append(Row({Value("grp_" + std::to_string(i)), Value(i)}));
      if (batch.Size() == 1024) {
        ASSERT_SUCCESS(TestConsumeChunk(sink, &pctx, 0, batch));
        batch.Initialize(in_schema, 1024);
      }
    }
    if (!batch.Empty()) {
      ASSERT_SUCCESS(TestConsumeChunk(sink, &pctx, 0, batch));
    }
    ASSERT_SUCCESS(sink.Combine(&pctx));
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<PipelineSource>, src,
                          sink.Finalize(&pctx));
    ASSERT_SUCCESS(src->Open(&pctx));
    size_t out_rows = 0;
    DataChunk out;
    while (true) {
      ASSIGN_OR_ASSERT_FAIL(bool, more, TestNextChunk(*src, &pctx, &out));
      if (!more) {
        break;
      }
      out_rows += out.Size();
    }

    EXPECT_EQ(out_rows, 2000U);
    if (!pin_columnar && !always_spill) {
      EXPECT_GT(reclaim_calls.load(), 0U);
      EXPECT_GT(pctx.grant.GrantedBytes(), kInitialGrant);
      EXPECT_EQ(metrics.spill_bytes.load(), 0U);
    } else if (pin_columnar) {
      EXPECT_GT(reclaim_calls.load(), 0U);
      EXPECT_GT(metrics.spill_bytes.load(), 0U);
    } else {
      // Cold JIT compilation can independently reclaim kColumnar; verify the
      // sink never grew its grant under AlwaysSpill and spilled instead.
      EXPECT_EQ(pctx.grant.GrantedBytes(), kInitialGrant);
      EXPECT_GT(metrics.spill_bytes.load(), 0U);
    }
  };

  run_case(/*pin_columnar=*/false, /*always_spill=*/false);
  run_case(/*pin_columnar=*/true, /*always_spill=*/false);
  run_case(/*pin_columnar=*/false, /*always_spill=*/true);
}

TEST(PipelineP3aTest,
     OocHashBuildSinkFinalizeGrowsFromReclaimedColumnarAndTracksResidentBytes) {
  auto run_case = [](bool pin_columnar, bool always_spill) {
    SCOPED_TRACE(testing::Message()
                 << "pin=" << pin_columnar << " always_spill=" << always_spill);
    auto& budget = ProcessMemoryBudget::Global();
    budget.ResetForTest(size_t{4} << 20, 0, 0, false);
    const ScopeExit restore(RestoreProcessBudget);
    const ScopeExit restore_spill([&] { budget.SetTestAlwaysSpill(false); });

    QueryMemoryCoordinator coordinator(&budget);
    constexpr size_t kInitialGrant = size_t{192} << 10;
    ASSIGN_OR_ASSERT_FAIL(
        QueryMemoryGrant, grant,
        coordinator.AcquireGrant(kInitialGrant, kInitialGrant));
    grant.EnableAutoGrow(false);
    PipelineContext pctx(nullptr, std::move(grant), 1);

    ProcessMemoryCharge col_charge(MemoryPoolKind::kColumnar, size_t{2} << 20);
    ASSERT_TRUE(col_charge.Ok());
    std::atomic<size_t> reclaim_calls{0};
    ScopedReclaimHook hook(ReclaimStage::kColumnar, [&](size_t target) {
      reclaim_calls.fetch_add(1, std::memory_order_relaxed);
      if (pin_columnar) {
        return size_t{0};
      }
      const size_t drop = std::min(target, col_charge.Bytes());
      col_charge.Release(drop);
      return drop;
    });

    const size_t fill = budget.SoftLimit() - budget.TotalUsed();
    ProcessMemoryCharge pressure(MemoryPoolKind::kStorage, fill);
    ASSERT_TRUE(pressure.Ok());
    ASSERT_TRUE(pctx.grant.IsBudgetUnderPressure());

    const Schema schema(
        "b", {Column("k", ValueType::kInt64), Column("v", ValueType::kInt64)});
    DataChunk input;
    input.Initialize(schema, 2048);
    for (int64_t i = 0; i < 2048; ++i) {
      input.Append(Row({Value(i), Value(i * 3)}));
    }
    OocHashJoinSpec spec;
    spec.left_schema = spec.right_schema = schema;
    spec.kind = JoinKind::kInner;
    spec.left_cols = {0};
    spec.right_cols = {0};
    auto jc = std::make_shared<OocHashJoinContext>(std::move(spec));
    OocHashBuildSink sink(jc, "BuildFinalizeGrow");
    ASSERT_SUCCESS(sink.Init(&pctx, 1));
    ASSERT_SUCCESS(TestConsumeChunk(sink, &pctx, 0, input));
    ASSERT_SUCCESS(sink.Combine(&pctx));
    ASSERT_FALSE(jc->spilled);

    // Simulate a sibling consumer holding the remaining grant slack so
    // Finalize's BuildIndexBytes reservation must grow by reclaiming kColumnar
    // under SoftLimit pressure instead of spilling.
    ASSERT_NE(jc->resident_grant_cache, nullptr);
    jc->resident_grant_cache->FlushUnusedCache();
    const size_t avail = pctx.grant.GrantedBytes() - pctx.grant.UsedBytes();
    ASSERT_GT(avail, size_t{4096});
    const size_t sibling_held = avail - size_t{4096};
    ASSERT_TRUE(pctx.grant.TryConsume(sibling_held));
    const ScopeExit release_sibling(
        [&] { pctx.grant.ReleaseConsumed(sibling_held); });

    OocQueryMetrics metrics;
    OocQueryScope scope(&metrics, &pctx.grant);
    pctx.grant.EnableAutoGrow(true);
    budget.SetTestAlwaysSpill(always_spill);
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<PipelineSource>, out,
                          sink.Finalize(&pctx));
    (void)out;

    if (!pin_columnar && !always_spill) {
      EXPECT_FALSE(jc->spilled);
      EXPECT_GT(reclaim_calls.load(), 0U);
      EXPECT_GT(pctx.grant.GrantedBytes(), kInitialGrant);
      EXPECT_EQ(metrics.spill_bytes.load(), 0U);
      ASSERT_TRUE(jc->resident_guard.has_value());
      EXPECT_TRUE(jc->resident_guard->IsResident());
      EXPECT_GT(pctx.grant.FixedResidentBytes(), 0U);
      EXPECT_EQ(pctx.grant.FixedResidentBytes(),
                jc->resident_grant_cache->HeldBytes());
      EXPECT_EQ(pctx.grant.UsedBytes(),
                pctx.grant.FixedResidentBytes() + sibling_held);

      jc->ReleaseResidentMemory();
      EXPECT_FALSE(jc->resident_guard.has_value());
      EXPECT_EQ(pctx.grant.FixedResidentBytes(), 0U);
      EXPECT_EQ(pctx.grant.ActiveConsumerCount(), 0U);
      EXPECT_EQ(pctx.grant.UsedBytes(), sibling_held);
    } else if (pin_columnar) {
      EXPECT_TRUE(jc->spilled);
      EXPECT_GT(reclaim_calls.load(), 0U);
      EXPECT_GT(metrics.spill_bytes.load(), 0U);
      EXPECT_EQ(pctx.grant.FixedResidentBytes(), 0U);
    } else {
      EXPECT_TRUE(jc->spilled);
      EXPECT_EQ(reclaim_calls.load(), 0U);
      EXPECT_GT(metrics.spill_bytes.load(), 0U);
      EXPECT_EQ(pctx.grant.FixedResidentBytes(), 0U);
    }
  };

  run_case(/*pin_columnar=*/false, /*always_spill=*/false);
  run_case(/*pin_columnar=*/true, /*always_spill=*/false);
  run_case(/*pin_columnar=*/false, /*always_spill=*/true);
}

TEST(PipelineP3aTest,
     HybridGraceP0ReleaseDemotesResidentGuardAndTracksGraceBloom) {
  auto& budget = ProcessMemoryBudget::Global();
  budget.SetTestOpMemoryBytes(size_t{2} << 20);
  const ScopeExit restore_op([&] { budget.SetTestOpMemoryBytes(0); });

  const Schema build_schema("b", {Column("k", ValueType::kInt64),
                                  Column("pad", ValueType::kVarChar)});
  const Schema probe_schema("p", {Column("k", ValueType::kInt64)});
  OocHashJoinSpec spec;
  spec.left_cols = spec.right_cols = {0};
  spec.left_schema = build_schema;
  spec.right_schema = probe_schema;
  spec.kind = JoinKind::kInner;
  spec.build_left = true;
  spec.dynamic_filter = true;
  spec.estimated_build_bytes = 1;
  auto jc = std::make_shared<OocHashJoinContext>(std::move(spec));

  ASSIGN_OR_ASSERT_FAIL(
      QueryMemoryGrant, grant,
      QueryMemoryCoordinator::Global().AcquireGrant(size_t{8} << 20, 0));
  PipelineContext ctx(nullptr, std::move(grant), 1);

  OocHashBuildSink build(jc, "HybridBloomBuild");
  ASSERT_SUCCESS(build.Init(&ctx, 1));
  DataChunk input;
  input.Initialize(build_schema, 1024);
  const Value pad(std::string(3000, 'x'));
  std::vector<Row> probe;
  for (int64_t i = 0; i < 512; ++i) {
    input.Append(Row({Value(i), pad}));
    input.Append(Row({Value(i), pad}));
    probe.emplace_back(Row({Value(i)}));
  }
  ASSERT_SUCCESS(TestConsumeChunk(build, &ctx, 0, input));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<PipelineSource>, build_out,
                        build.Finalize(&ctx));
  (void)build_out;

  ASSERT_TRUE(jc->spilled);
  ASSERT_TRUE(jc->hybrid_p0_resident);
  ASSERT_TRUE(jc->resident_guard.has_value());
  EXPECT_TRUE(jc->resident_guard->IsResident());
  ASSERT_NE(jc->resident_grant_cache, nullptr);
  const size_t bloom_bytes = jc->grace_bloom.charge.has_value()
                                 ? jc->grace_bloom.charge->HeldBytes()
                                 : 0U;
  EXPECT_GT(bloom_bytes, 0U);
  EXPECT_EQ(ctx.grant.FixedResidentBytes(),
            jc->resident_grant_cache->HeldBytes() + bloom_bytes);
  EXPECT_EQ(ctx.grant.ActiveConsumerCount(), 1U);
  EXPECT_EQ(ctx.grant.GrowingConsumerCount(), 0U);

  OocAdaptiveHashProbeSource source(
      jc, std::make_shared<RowVectorSource>(std::move(probe)), {});
  ASSERT_SUCCESS(source.Open(&ctx));

  bool saw_demoted_mid_stream = false;
  size_t out_rows = 0;
  DataChunk out;
  while (true) {
    ASSIGN_OR_ASSERT_FAIL(bool, more, TestNextChunk(source, &ctx, &out, 64));
    if (!more) {
      break;
    }
    out_rows += out.Size();
    if (!jc->hybrid_p0_resident && !saw_demoted_mid_stream) {
      saw_demoted_mid_stream = true;
      EXPECT_EQ(ctx.grant.FixedResidentBytes(), 0U);
      EXPECT_EQ(ctx.grant.ActiveConsumerCount(), 1U);
      EXPECT_EQ(ctx.grant.GrowingConsumerCount(), 1U);
    }
  }

  EXPECT_TRUE(saw_demoted_mid_stream);
  EXPECT_EQ(out_rows, 1024U);
  EXPECT_EQ(ctx.grant.FixedResidentBytes(), 0U);
  EXPECT_EQ(ctx.grant.ActiveConsumerCount(), 0U);
  EXPECT_EQ(ctx.grant.UsedBytes(), 0U);
}

TEST(PipelineP3aTest,
     EmitBuildRowIdsPreservesResidentGuardUntilReleaseResidentMemory) {
  const Schema schema(
      "t", {Column("k", ValueType::kInt64), Column("v", ValueType::kInt64)});
  DataChunk build_chunk;
  build_chunk.Initialize(schema, 16);
  std::vector<Row> probe_rows;
  for (int64_t i = 0; i < 16; ++i) {
    build_chunk.Append(Row({Value(i), Value(i * 10)}));
    probe_rows.emplace_back(Row({Value(i), Value(i)}));
  }

  OocHashJoinSpec spec;
  spec.left_schema = spec.right_schema = schema;
  spec.kind = JoinKind::kInner;
  spec.left_cols = {0};
  spec.right_cols = {0};
  auto jc = std::make_shared<OocHashJoinContext>(std::move(spec));

  ASSIGN_OR_ASSERT_FAIL(
      QueryMemoryGrant, grant,
      QueryMemoryCoordinator::Global().AcquireGrant(size_t{256} << 10, 0));
  PipelineContext ctx(nullptr, std::move(grant), 1);

  OocHashBuildSink build(jc, "EmitRowIdsBuild");
  ASSERT_SUCCESS(build.Init(&ctx, 1));
  ASSERT_SUCCESS(TestConsumeChunk(build, &ctx, 0, build_chunk));
  ASSERT_SUCCESS(build.Combine(&ctx));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<PipelineSource>, build_out,
                        build.Finalize(&ctx));
  (void)build_out;

  ASSERT_FALSE(jc->spilled);
  ASSERT_NE(jc->resident_grant_cache, nullptr);
  const size_t expected_fixed = jc->resident_grant_cache->HeldBytes();
  ASSERT_GT(expected_fixed, 0U);
  EXPECT_EQ(ctx.grant.FixedResidentBytes(), expected_fixed);

  size_t out_rows = 0;
  {
    OocAdaptiveHashProbeSource source(
        jc, std::make_shared<RowVectorSource>(std::move(probe_rows)), {});
    source.EnableBuildRowIdEmission(true);
    ASSERT_SUCCESS(source.Open(&ctx));
    DataChunk out;
    while (true) {
      ASSIGN_OR_ASSERT_FAIL(bool, more, TestNextChunk(source, &ctx, &out, 8));
      if (!more) {
        break;
      }
      out_rows += out.Size();
    }
    EXPECT_EQ(out_rows, 16U);
    ASSERT_TRUE(jc->resident_guard.has_value());
    EXPECT_TRUE(jc->resident_guard->IsResident());
    EXPECT_EQ(ctx.grant.FixedResidentBytes(), expected_fixed);
    EXPECT_EQ(ctx.grant.ActiveConsumerCount(), 1U);
  }

  ASSERT_TRUE(jc->resident_guard.has_value());
  EXPECT_TRUE(jc->resident_guard->IsResident());
  EXPECT_EQ(ctx.grant.FixedResidentBytes(), expected_fixed);
  EXPECT_EQ(ctx.grant.ActiveConsumerCount(), 1U);

  jc->ReleaseResidentMemory();
  EXPECT_FALSE(jc->resident_guard.has_value());
  EXPECT_EQ(ctx.grant.FixedResidentBytes(), 0U);
  EXPECT_EQ(ctx.grant.ActiveConsumerCount(), 0U);
  EXPECT_EQ(ctx.grant.UsedBytes(), 0U);
}

TEST(PipelineP3aTest, DirectSpanCapScalesWithBudgetAndRejectsSparse) {
  using Index = PipelineJoinHashIndex;

  EXPECT_EQ(Index::DirectArraySpanCap(0), Index::kMaxDirectArraySpan);
  EXPECT_EQ(Index::DirectBitsetSpanCap(0), Index::kMaxDirectBitsetSpan);
  EXPECT_EQ(Index::DirectArraySpanCap(15), 0U);
  EXPECT_EQ(Index::DirectBitsetSpanCap(31), 0U);
  EXPECT_EQ(Index::DirectArraySpanCap(size_t{4} << 20), uint64_t{1} << 18);
  EXPECT_EQ(Index::DirectBitsetSpanCap(size_t{4} << 20), uint64_t{1} << 23);
  EXPECT_EQ(Index::DirectArraySpanCap(size_t{64} << 20), uint64_t{1} << 22);
  EXPECT_EQ(Index::DirectArraySpanCap(SIZE_MAX),
            Index::kHardMaxDirectArraySpan);
  EXPECT_EQ(Index::DirectBitsetSpanCap(SIZE_MAX),
            Index::kHardMaxDirectBitsetSpan);

  constexpr uint32_t kDenseRows = 1'100'000U;
  std::vector<int64_t> dense_keys(kDenseRows);
  for (uint32_t i = 0; i < kDenseRows; ++i) {
    dense_keys[i] = static_cast<int64_t>(i) + 1;
  }
  TileColumnView dense_col;
  dense_col.logical_type = ValueType::kInt64;
  dense_col.phys_type = {.kind = PhysTypeKind::kI64};
  dense_col.encoding = TileEncoding::kFlat;
  dense_col.phys_rows = kDenseRows;
  dense_col.data = dense_keys.data();
  TileView dense_tile;
  dense_tile.SetColumns(kDenseRows, {dense_col});

  QueryMemoryCoordinator coord;

  {
    ASSIGN_OR_ASSERT_FAIL(QueryMemoryGrant, grant,
                          coord.AcquireGrant(size_t{64} << 20));
    PipelineContext ctx(nullptr, std::move(grant), 1);
    Index idx;

    ASSERT_SUCCESS(idx.BuildInt64Parallel(dense_tile, 0, 1, nullptr, &ctx));

    EXPECT_EQ(idx.ViewDirectInt64().mode, Index::DirectMode::kArray);
    EXPECT_EQ(ctx.grant.UsedBytes(), 0U);
  }

  {
    ASSIGN_OR_ASSERT_FAIL(QueryMemoryGrant, grant,
                          coord.AcquireGrant(size_t{4} << 20));
    PipelineContext ctx(nullptr, std::move(grant), 1);
    Index idx;

    ASSERT_SUCCESS(idx.BuildInt64Parallel(dense_tile, 0, 1, nullptr, &ctx));

    EXPECT_EQ(idx.ViewDirectInt64().mode, Index::DirectMode::kNone);
    EXPECT_EQ(ctx.grant.UsedBytes(), 0U);
  }

  {
    ASSIGN_OR_ASSERT_FAIL(QueryMemoryGrant, grant,
                          coord.AcquireGrant(size_t{4} << 20));
    PipelineContext ctx(nullptr, std::move(grant), 1);
    Index idx;

    ASSERT_SUCCESS(idx.BuildInt64Parallel(dense_tile, 0, 1, nullptr, &ctx,
                                          /*existence_only=*/true));

    EXPECT_EQ(idx.ViewDirectInt64().mode, Index::DirectMode::kBitset);
    EXPECT_EQ(ctx.grant.UsedBytes(), 0U);
  }

  {
    std::vector<int64_t> sparse_keys(64);
    for (size_t i = 0; i < sparse_keys.size(); ++i) {
      sparse_keys[i] = static_cast<int64_t>(i) * 100'000;
    }
    sparse_keys[0] = std::numeric_limits<int64_t>::min();
    sparse_keys[1] = std::numeric_limits<int64_t>::max();
    TileColumnView sparse_col = dense_col;
    sparse_col.phys_rows = static_cast<uint32_t>(sparse_keys.size());
    sparse_col.data = sparse_keys.data();
    TileView sparse_tile;
    sparse_tile.SetColumns(static_cast<uint32_t>(sparse_keys.size()),
                           {sparse_col});
    ASSIGN_OR_ASSERT_FAIL(QueryMemoryGrant, grant,
                          coord.AcquireGrant(size_t{256} << 20));
    PipelineContext ctx(nullptr, std::move(grant), 1);
    Index idx;

    ASSERT_SUCCESS(idx.BuildInt64Parallel(sparse_tile, 0, 1, nullptr, &ctx,
                                          /*existence_only=*/true));

    EXPECT_EQ(idx.ViewDirectInt64().mode, Index::DirectMode::kNone);
    EXPECT_EQ(ctx.grant.UsedBytes(), 0U);
  }
}

TEST(PipelineP3aTest, DirectSpanCapRespectsUsedBytesAndBitsetHtBound) {
  using Index = PipelineJoinHashIndex;

  EXPECT_EQ(Index::DirectArraySpanCap(0, size_t{8} << 20),
            Index::kMaxDirectArraySpan);
  EXPECT_EQ(Index::DirectBitsetSpanCap(0, size_t{8} << 20),
            Index::kMaxDirectBitsetSpan);
  EXPECT_EQ(Index::DirectArraySpanCap(size_t{64} << 20, size_t{64} << 20), 0U);
  EXPECT_EQ(Index::DirectArraySpanCap(size_t{64} << 20, SIZE_MAX), 0U);
  EXPECT_EQ(Index::DirectBitsetSpanCap(size_t{64} << 20, size_t{64} << 20), 0U);
  EXPECT_EQ(Index::DirectBitsetSpanCap(size_t{64} << 20, SIZE_MAX), 0U);
  EXPECT_EQ(Index::DirectArraySpanCap(size_t{64} << 20, size_t{60} << 20),
            Index::DirectArraySpanCap(size_t{4} << 20));
  EXPECT_EQ(Index::DirectBitsetSpanCap(size_t{64} << 20, size_t{60} << 20),
            Index::DirectBitsetSpanCap(size_t{4} << 20));

  constexpr uint32_t kDenseRows = 1'100'000U;
  std::vector<int64_t> dense_keys(kDenseRows);
  for (uint32_t i = 0; i < kDenseRows; ++i) {
    dense_keys[i] = static_cast<int64_t>(i) + 1;
  }
  TileColumnView col;
  col.logical_type = ValueType::kInt64;
  col.phys_type = {.kind = PhysTypeKind::kI64};
  col.encoding = TileEncoding::kFlat;
  col.phys_rows = kDenseRows;
  col.data = dense_keys.data();
  TileView tile;
  tile.SetColumns(kDenseRows, {col});

  QueryMemoryCoordinator coord;

  {
    ASSIGN_OR_ASSERT_FAIL(QueryMemoryGrant, grant,
                          coord.AcquireGrant(size_t{64} << 20));
    ASSERT_TRUE(grant.TryConsume(size_t{60} << 20));
    PipelineContext ctx(nullptr, std::move(grant), 1);
    Index idx;

    ASSERT_SUCCESS(idx.BuildInt64Parallel(tile, 0, 1, nullptr, &ctx));

    EXPECT_EQ(idx.ViewDirectInt64().mode, Index::DirectMode::kNone);
    ctx.grant.ReleaseConsumed(size_t{60} << 20);
    EXPECT_EQ(ctx.grant.UsedBytes(), 0U);
  }

  {
    ASSIGN_OR_ASSERT_FAIL(QueryMemoryGrant, grant,
                          coord.AcquireGrant(size_t{64} << 20));
    ASSERT_TRUE(grant.TryConsume(size_t{60} << 20));
    PipelineContext ctx(nullptr, std::move(grant), 1);
    Index idx;

    ASSERT_SUCCESS(idx.BuildInt64Parallel(
        tile, 0, 1, nullptr, &ctx, /*existence_only=*/false, nullptr, nullptr,
        /*reverse_insert=*/false, /*already_used_bytes=*/size_t{4} << 20,
        /*prepaid_index_bytes=*/size_t{56} << 20));

    EXPECT_EQ(idx.ViewDirectInt64().mode, Index::DirectMode::kArray);
    ctx.grant.ReleaseConsumed(size_t{60} << 20);
    EXPECT_EQ(ctx.grant.UsedBytes(), 0U);
  }

  {
    ASSIGN_OR_ASSERT_FAIL(QueryMemoryGrant, grant,
                          coord.AcquireGrant(size_t{4} << 20));
    ASSERT_TRUE(grant.TryConsume((size_t{4} << 20) - (size_t{256} << 10)));
    PipelineContext ctx(nullptr, std::move(grant), 1);
    Index idx;

    ASSERT_SUCCESS(idx.BuildInt64Parallel(tile, 0, 1, nullptr, &ctx,
                                          /*existence_only=*/true));

    EXPECT_EQ(idx.ViewDirectInt64().mode, Index::DirectMode::kNone);
    ctx.grant.ReleaseConsumed((size_t{4} << 20) - (size_t{256} << 10));
    EXPECT_EQ(ctx.grant.UsedBytes(), 0U);
  }

  {
    constexpr uint32_t kSparseRows = 4096U;
    std::vector<int64_t> sparse_keys(kSparseRows);
    for (uint32_t i = 0; i < kSparseRows; ++i) {
      sparse_keys[i] = static_cast<int64_t>(i) * 15;
    }
    TileColumnView scol = col;
    scol.phys_rows = kSparseRows;
    scol.data = sparse_keys.data();
    TileView stile;
    stile.SetColumns(kSparseRows, {scol});
    ASSIGN_OR_ASSERT_FAIL(QueryMemoryGrant, grant,
                          coord.AcquireGrant(size_t{64} << 20));
    PipelineContext ctx(nullptr, std::move(grant), 1);
    Index idx;

    ASSERT_SUCCESS(idx.BuildInt64Parallel(stile, 0, 1, nullptr, &ctx,
                                          /*existence_only=*/true));

    EXPECT_EQ(idx.ViewDirectInt64().mode, Index::DirectMode::kBitset);
    EXPECT_LE(idx.AllocatedBytes(),
              Index::EstimateFixedBytes(kSparseRows, Index::KeyMode::kInt64));
    EXPECT_EQ(ctx.grant.UsedBytes(), 0U);
  }
}

TEST(PipelineP3aTest, ComputeStageDopAutoGrowAndRespectsGuards) {
  struct EmptyParallelSource final : PipelineSource {
    explicit EmptyParallelSource(bool requires_buf = false)
        : requires_buffer_grant(requires_buf) {}
    bool SupportsParallelPull() const noexcept override { return true; }
    bool RequiresBufferMemoryGrant() const noexcept override {
      return requires_buffer_grant;
    }
    StatusOr<bool> NextTile(PipelineContext*, TileArena&, TileView*,
                            size_t) override {
      return false;
    }
    StatusOr<bool> NextTileParallel(PipelineContext*, size_t, TileArena&,
                                    TileView*, size_t) override {
      return false;
    }
    std::string Describe() const override { return "EmptyParallelSource"; }
    bool requires_buffer_grant{false};
  };
  struct PinSink final : PipelineSink {
    explicit PinSink(size_t bytes) : pin_bytes(bytes) {}
    Status Init(PipelineContext*, size_t) override { return Status::kSuccess; }
    Status ConsumeTile(PipelineContext*, size_t, const TileView&) override {
      return Status::kSuccess;
    }
    Status Combine(PipelineContext*) override { return Status::kSuccess; }
    StatusOr<std::shared_ptr<PipelineSource>> Finalize(
        PipelineContext* ctx) override {
      if (pin_bytes > 0) {
        if (!ctx->grant.TryConsume(pin_bytes)) {
          return Status::kMemoryLimitExceeded;
        }
        held = pin_bytes;
      }
      return std::shared_ptr<PipelineSource>(
          std::make_shared<RowVectorSource>(std::vector<Row>{}));
    }
    void Release(PipelineContext* ctx) noexcept {
      if (held > 0) {
        ctx->grant.ReleaseConsumed(std::exchange(held, 0));
      }
    }
    std::string Describe() const override { return "PinSink"; }
    size_t pin_bytes{0};
    size_t held{0};
  };
  struct ObsSink final : PipelineSink {
    ObsSink(std::shared_ptr<PinSink> pin_in, size_t min_worker)
        : pin(std::move(pin_in)), min_worker_bytes(min_worker) {}
    bool SupportsParallelConsume() const noexcept override { return true; }
    size_t MinWorkerBudgetBytes() const noexcept override {
      return min_worker_bytes;
    }
    Status Init(PipelineContext* ctx, size_t workers) override {
      observed_dop = workers;
      observed_granted = ctx->grant.GrantedBytes();
      return Status::kSuccess;
    }
    Status ConsumeTile(PipelineContext*, size_t, const TileView&) override {
      return Status::kSuccess;
    }
    Status Combine(PipelineContext*) override { return Status::kSuccess; }
    StatusOr<std::shared_ptr<PipelineSource>> Finalize(
        PipelineContext* ctx) override {
      pin->Release(ctx);
      used_after_release = ctx->grant.UsedBytes();
      return std::shared_ptr<PipelineSource>(
          std::make_shared<RowVectorSource>(std::vector<Row>{}));
    }
    std::string Describe() const override { return "ObsSink"; }
    std::shared_ptr<PinSink> pin;
    size_t min_worker_bytes{0};
    size_t observed_dop{0};
    size_t observed_granted{0};
    size_t used_after_release{SIZE_MAX};
  };

  auto& mb = ProcessMemoryBudget::Global();
  const ScopeExit reset_mb([&] { mb.ResetForTest(0); });
  mb.ResetForTest(/*limit_bytes=*/size_t{256} << 20, 0, 0,
                  /*check_rss_pressure=*/false);
  const pipeline_p3b_test::TestKnobsGuard no_override(0, false);
  const ScopedEnvVar clear_qmem("TINYLAMB_QUERY_MEMORY_BYTES", "");

  constexpr size_t kInitialGrant = size_t{2} << 20;
  constexpr size_t kMinWorker = size_t{256} << 10;
  constexpr size_t kSlack = size_t{64} << 10;
  constexpr size_t kReqDop = 4;
  constexpr size_t kTarget = kReqDop * kMinWorker;

  struct Case {
    const char* name;
    size_t pin_bytes;
    bool requires_buf;
    bool auto_grow;
    bool tight_cap;
    bool always_spill;
    size_t op_override;
    size_t expect_dop;
    size_t expect_granted;
  };
  const std::array<Case, 8> cases = {{
      {"partial_headroom", kInitialGrant - kSlack, false, true, false, false, 0,
       kReqDop, kInitialGrant + kTarget - kSlack},
      {"zero_headroom", kInitialGrant, false, true, false, false, 0, kReqDop,
       kInitialGrant + kTarget},
      {"buffer_halved", size_t{1} << 20, true, true, false, false, 0, kReqDop,
       (size_t{1} << 20) + (2 * kTarget)},
      {"sufficient_headroom", size_t{1} << 20, false, true, false, false, 0,
       kReqDop, kInitialGrant},
      {"no_auto_grow", kInitialGrant - kSlack, false, false, false, false, 0, 1,
       kInitialGrant},
      {"tight_cap", kInitialGrant - kSlack, false, true, true, false, 0, 1,
       kInitialGrant},
      {"always_spill", kInitialGrant - kSlack, false, true, false, true, 0, 1,
       kInitialGrant},
      {"op_override", kInitialGrant - kSlack, false, true, false, false,
       size_t{512} << 10, 1, kInitialGrant},
  }};

  for (const Case& tc : cases) {
    SCOPED_TRACE(tc.name);
    const std::string cap_str = std::to_string(kInitialGrant);
    std::optional<ScopedEnvVar> cap_guard;
    if (tc.tight_cap) {
      cap_guard.emplace("TINYLAMB_QUERY_MEMORY_BYTES", cap_str.c_str());
    }
    std::optional<pipeline_p3b_test::TestKnobsGuard> knob_guard;
    if (tc.always_spill || tc.op_override > 0) {
      knob_guard.emplace(tc.op_override, tc.always_spill);
    }
    QueryMemoryCoordinator coord(&mb);
    ASSIGN_OR_ASSERT_FAIL(QueryMemoryGrant, grant,
                          coord.AcquireGrant(kInitialGrant, kInitialGrant, 50));
    grant.EnableAutoGrow(tc.auto_grow);

    auto pin_sink = std::make_shared<PinSink>(tc.pin_bytes);
    auto obs_sink = std::make_shared<ObsSink>(pin_sink, kMinWorker);
    auto binding = std::make_shared<DeferredPipelineSource>("ObsOut");
    binding->SetUpstreamStageId(1);
    const LambValue done_token{1, 1};
    binding->RequireReady(LambValue::ReadyAfter(done_token));

    PipelineGraph graph;
    graph.requested_dop = kReqDop;
    graph.output_schema = Schema("t", {Column("k", ValueType::kInt64)});
    graph.stages.push_back(PipelineStage{
        .id = 0,
        .name = "PinStage",
        .source = std::make_shared<EmptyParallelSource>(),
        .operators = {},
        .sink = pin_sink,
        .output_binding = nullptr,
        .ready_after = 0,
    });
    graph.stages.push_back(PipelineStage{
        .id = 1,
        .name = "ObsStage",
        .source = std::make_shared<EmptyParallelSource>(tc.requires_buf),
        .operators = {},
        .sink = obs_sink,
        .output_binding = binding,
        .ready_after = 1,
        .completion = done_token,
    });
    graph.stages.push_back(PipelineStage{
        .id = 2,
        .name = "RootStage",
        .source = binding,
        .operators = {},
        .sink = nullptr,
        .output_binding = nullptr,
    });
    ASSERT_SUCCESS(graph.Verify());

    PipelineExecutor exec(nullptr, std::move(graph), std::move(grant));
    const std::vector<Row> rows = DrainExecutor(&exec);

    ASSERT_SUCCESS(exec.GetStatus());
    EXPECT_TRUE(rows.empty());
    EXPECT_EQ(obs_sink->observed_dop, tc.expect_dop);
    EXPECT_EQ(obs_sink->observed_granted, tc.expect_granted);
    EXPECT_EQ(pin_sink->held, 0U);
    EXPECT_EQ(obs_sink->used_after_release, 0U);
  }
}

TEST(PipelineP3aTest, PublishDynamicFiltersAutoGrowAndRespectsGuards) {
  struct CapturingFilterSource final : PipelineSource {
    StatusOr<bool> NextTile(PipelineContext*, TileArena&, TileView* out,
                            size_t) override {
      out->Reset();
      return false;
    }
    bool AttachRuntimeFilter(
        const std::shared_ptr<const RuntimeFilterGroup>& group, slot_t column,
        ValueType) override {
      singles[column] = group;
      return true;
    }
    bool AttachCompositeRuntimeFilter(
        const std::shared_ptr<const RuntimeFilterGroup>& group,
        const std::vector<slot_t>&, const std::vector<ValueType>&,
        const std::vector<bool>&) override {
      composite = group;
      return true;
    }
    std::string Describe() const override { return "CapturingFilterSource"; }
    std::unordered_map<slot_t, std::shared_ptr<const RuntimeFilterGroup>>
        singles;
    std::shared_ptr<const RuntimeFilterGroup> composite;
  };

  auto& mb = ProcessMemoryBudget::Global();
  const ScopeExit reset_mb([&] { mb.ResetForTest(0); });
  mb.ResetForTest(/*limit_bytes=*/size_t{256} << 20, 0, 0,
                  /*check_rss_pressure=*/false);
  const pipeline_p3b_test::TestKnobsGuard no_override(0, false);
  const ScopedEnvVar clear_qmem("TINYLAMB_QUERY_MEMORY_BYTES", "");
  const ScopedEnvVar no_dyn_bypass("TINYLAMB_DISABLE_RPT_DYNAMIC", "1");

  const Schema sc(
      "t", {Column("a", ValueType::kInt64), Column("b", ValueType::kInt64)});
  constexpr size_t kGrant = size_t{16} << 20;
  constexpr size_t kRows = 16384;
  constexpr size_t kDop = 4;
  constexpr size_t kScratchBytes = 2U * kRows * sizeof(int64_t);
  const bool parallel_extract = ParallelWorkerCount(kDop) > 1;

  enum class Mode {
    kGrowOk,
    kNoAutoGrow,
    kTightCap,
    kPlannedBudget,
    kOpOverride,
  };
  std::string baseline_desc;
  for (const Mode mode : {Mode::kGrowOk, Mode::kNoAutoGrow, Mode::kTightCap,
                          Mode::kPlannedBudget, Mode::kOpOverride}) {
    SCOPED_TRACE(static_cast<int>(mode));
    const std::string cap_str = std::to_string(kGrant);
    std::optional<ScopedEnvVar> cap_guard;
    if (mode == Mode::kTightCap) {
      cap_guard.emplace("TINYLAMB_QUERY_MEMORY_BYTES", cap_str.c_str());
    }
    std::optional<pipeline_p3b_test::TestKnobsGuard> knob_guard;
    if (mode == Mode::kOpOverride) {
      knob_guard.emplace(size_t{4} << 20, false);
    }
    QueryMemoryCoordinator coord(&mb);
    ASSIGN_OR_ASSERT_FAIL(QueryMemoryGrant, grant,
                          coord.AcquireGrant(kGrant, kGrant, 50));
    grant.EnableAutoGrow(mode != Mode::kNoAutoGrow);
    PipelineContext ctx(nullptr, std::move(grant), kDop);

    size_t before_grant = 0;
    size_t after_grant = 0;
    OocQueryMetrics metrics;
    std::string desc;
    {
      auto target = std::make_shared<CapturingFilterSource>();
      OocHashJoinSpec spec;
      spec.left_schema = spec.right_schema = sc;
      spec.left_cols = spec.right_cols = {0, 1};
      spec.dynamic_filter = true;
      spec.runtime_filter_bindings = {{0, 0, ValueType::kInt64, target},
                                      {1, 1, ValueType::kInt64, target}};
      auto join = std::make_shared<OocHashJoinContext>(spec);
      if (mode == Mode::kPlannedBudget) {
        join->planned_budget_bytes = kGrant;
      }
      auto build = std::make_shared<OocHashBuildSink>(join);
      ASSERT_SUCCESS(build->Init(&ctx, kDop));

      for (size_t w = 0; w < kDop; ++w) {
        DataChunk ch(sc, 1024);
        for (size_t i = w; i < kRows; i += kDop) {
          const Value va = (i % 41 == 0)
                               ? Value()
                               : Value(static_cast<int64_t>((i * 13) % 300));
          const Value vb = (i % 53 == 0)
                               ? Value()
                               : Value(static_cast<int64_t>((i * 7) % 100));
          ch.Append(Row({va, vb}));
          if (ch.Size() == 1024) {
            ASSERT_SUCCESS(TestConsumeChunk(*build, &ctx, w, ch));
            ch.Reset(sc, 1024);
          }
        }
        if (ch.Size() > 0) {
          ASSERT_SUCCESS(TestConsumeChunk(*build, &ctx, w, ch));
        }
      }
      ASSERT_SUCCESS(build->Combine(&ctx));
      if (join->resident_grant_cache != nullptr) {
        join->resident_grant_cache->FlushUnusedCache();
      }
      const size_t avail = ctx.grant.GrantedBytes() - ctx.grant.UsedBytes();
      const size_t idx_room =
          PipelineJoinHashIndex::EstimateFixedBytes(
              kRows, PipelineJoinHashIndex::KeyMode::kBytes) +
          (size_t{64} << 10);
      ASSERT_GT(avail, idx_room);
      const size_t pinned = avail - idx_room;
      ASSERT_TRUE(ctx.grant.TryConsume(pinned));
      const ScopeExit unpin([&] { ctx.grant.ReleaseConsumed(pinned); });
      before_grant = ctx.grant.GrantedBytes();

      {
        OocQueryScope scope(&metrics, &ctx.grant);
        ASSERT_TRUE(build->Finalize(&ctx).HasValue());
      }
      after_grant = ctx.grant.GrantedBytes();

      ASSERT_FALSE(join->spilled);
      ASSERT_TRUE(target->singles.contains(0));
      ASSERT_TRUE(target->singles.contains(1));
      ASSERT_NE(target->composite, nullptr);
      EXPECT_EQ(target->singles[0]->DistinctKeys(), 300U);
      EXPECT_EQ(target->singles[1]->DistinctKeys(), 100U);
      EXPECT_FALSE(target->singles[0]->Reject(0));
      EXPECT_TRUE(target->singles[0]->Reject(300));
      desc = join->dynamic_filter_description;
    }

    if (baseline_desc.empty()) {
      baseline_desc = desc;
    } else {
      EXPECT_EQ(desc, baseline_desc);
    }
    const auto snap = metrics.Snapshot();
    if (mode == Mode::kGrowOk) {
      if (parallel_extract) {
        EXPECT_GT(after_grant, before_grant);
        EXPECT_EQ(snap.grant_denials, 0U);
      }
    } else {
      EXPECT_EQ(after_grant, before_grant);
      if (parallel_extract) {
        EXPECT_GE(snap.grant_denials, 1U);
        EXPECT_GE(snap.max_denied_bytes, kScratchBytes);
      }
    }
    EXPECT_EQ(ctx.grant.UsedBytes(), 0U);
  }
}

TEST(PipelineP3aTest, DirectSpanCapTightensArrayDensityAboveBaseCap) {
  using Index = PipelineJoinHashIndex;
  constexpr uint32_t kBaseSpan =
      static_cast<uint32_t>(Index::kMaxDirectArraySpan);

  auto make_tile = [](std::vector<int64_t>& keys) -> TileView {
    TileColumnView col;
    col.logical_type = ValueType::kInt64;
    col.phys_type = {.kind = PhysTypeKind::kI64};
    col.encoding = TileEncoding::kFlat;
    col.phys_rows = static_cast<uint32_t>(keys.size());
    col.data = keys.data();
    TileView tile;
    tile.SetColumns(static_cast<uint32_t>(keys.size()), {col});
    return tile;
  };
  auto build_mode = [&](std::vector<int64_t>& keys, size_t dop,
                        bool existence_only,
                        Index* out_idx = nullptr) -> Index::DirectMode {
    QueryMemoryCoordinator coord(nullptr);
    auto grant_or = coord.AcquireGrant(size_t{64} << 20);
    EXPECT_TRUE(grant_or.HasValue());
    if (!grant_or.HasValue()) {
      return Index::DirectMode::kNone;
    }
    PipelineContext ctx(nullptr, std::move(grant_or.Value()), dop);
    Index local_idx;
    Index& idx = out_idx != nullptr ? *out_idx : local_idx;
    const TileView tile = make_tile(keys);

    EXPECT_SUCCESS(
        idx.BuildInt64Parallel(tile, 0, dop, nullptr, &ctx, existence_only));

    EXPECT_EQ(ctx.grant.UsedBytes(), 0U);
    return idx.ViewDirectInt64().mode;
  };

  // At span == kMaxDirectArraySpan, the 4x density gate still admits 2.62x.
  {
    std::vector<int64_t> keys(400'000);
    for (size_t i = 0; i < keys.size(); ++i) {
      keys[i] = static_cast<int64_t>(i) + 1;
    }
    keys.back() = static_cast<int64_t>(kBaseSpan);

    EXPECT_EQ(build_mode(keys, 1, false), Index::DirectMode::kArray);

    keys.back() = static_cast<int64_t>(kBaseSpan) + 1;

    EXPECT_EQ(build_mode(keys, 1, false), Index::DirectMode::kNone);
  }

  // Above kMaxDirectArraySpan, a 772,920-row non-unique span over [1..2M]
  // (2.59x) stays on FlatAoS16 with intact duplicate chains, while bitset
  // (existence_only) remains untouched.
  {
    std::vector<int64_t> keys(772'920);
    for (size_t i = 0; i < keys.size(); ++i) {
      keys[i] = 1 + static_cast<int64_t>(i % 641'182);
    }
    keys[1] = 2'000'000;
    keys[2] = 1;
    Index idx;

    const Index::DirectMode mode = build_mode(keys, 2, false, &idx);

    EXPECT_EQ(mode, Index::DirectMode::kNone);
    size_t ones = 0;
    for (size_t e = idx.Find(Index::HashInt64(1), 1, {}); e != Index::kNil;
         e = idx.EntriesData()[e].next) {
      ++ones;
    }
    EXPECT_EQ(ones, 3U);
    const size_t max_e = idx.Find(Index::HashInt64(2'000'000), 2'000'000, {});
    ASSERT_NE(max_e, Index::kNil);
    EXPECT_EQ(idx.EntriesData()[max_e].row, 1U);
    EXPECT_EQ(idx.Find(Index::HashInt64(1'999'999), 1'999'999, {}),
              Index::kNil);

    EXPECT_EQ(build_mode(keys, 1, true), Index::DirectMode::kBitset);
  }

  // Exact 2x boundary and dense primary-key span above kMaxDirectArraySpan.
  {
    std::vector<int64_t> just_under(999'999);
    for (size_t i = 0; i < just_under.size(); ++i) {
      just_under[i] = static_cast<int64_t>(i) * 2 + 1;
    }
    just_under.back() = 2'000'000;

    EXPECT_EQ(build_mode(just_under, 1, false), Index::DirectMode::kNone);

    just_under.back() = 1'999'997;
    just_under.push_back(2'000'000);

    EXPECT_EQ(build_mode(just_under, 1, false), Index::DirectMode::kArray);
  }

  {
    std::vector<int64_t> dense(1'500'000);
    for (size_t i = 0; i < dense.size(); ++i) {
      dense[i] = static_cast<int64_t>(i) + 1;
    }

    EXPECT_EQ(build_mode(dense, 2, false), Index::DirectMode::kArray);
  }
}

TEST(PipelineP3aTest,
     PublishDynamicFiltersCompositeAndStringBypass65KCutoffWithZeroLeak) {
  struct RefusingSingleFilterSource final : PipelineSource {
    std::optional<slot_t> refuse_col;
    std::shared_ptr<const RuntimeFilterGroup> single_str;
    std::shared_ptr<const RuntimeFilterGroup> composite;

    StatusOr<bool> NextTile(PipelineContext*, TileArena&, TileView* out,
                            size_t) override {
      out->Reset();
      return false;
    }
    bool AttachRuntimeFilter(
        const std::shared_ptr<const RuntimeFilterGroup>& group, slot_t column,
        ValueType vt) override {
      if (refuse_col.has_value() && *refuse_col == column) {
        return false;
      }
      if (vt == ValueType::kVarChar) {
        single_str = group;
      }
      return true;
    }
    bool AttachCompositeRuntimeFilter(
        const std::shared_ptr<const RuntimeFilterGroup>& group,
        const std::vector<slot_t>&, const std::vector<ValueType>&,
        const std::vector<bool>&) override {
      composite = group;
      return true;
    }
    std::string Describe() const override { return "RefusingSingleFilter"; }
  };

  constexpr size_t kRows =
      StringRuntimeFilterBuilder::kMaxTrackedStringKeys + 2'000;
  const ScopedEnvVar no_dyn_bypass("TINYLAMB_DISABLE_RPT_DYNAMIC", "1");
  QueryMemoryCoordinator coord(nullptr);
  ASSIGN_OR_ASSERT_FAIL(QueryMemoryGrant, grant,
                        coord.AcquireGrant(size_t{64} << 20));
  PipelineContext ctx(nullptr, std::move(grant), 1);

  {
    const Schema sc(
        "t", {Column("a", ValueType::kInt64), Column("b", ValueType::kInt64)});
    auto target = std::make_shared<RefusingSingleFilterSource>();
    target->refuse_col = 1;
    OocHashJoinSpec spec;
    spec.left_schema = spec.right_schema = sc;
    spec.left_cols = spec.right_cols = {0, 1};
    spec.dynamic_filter = true;
    spec.runtime_filter_bindings = {{0, 0, ValueType::kInt64, target},
                                    {1, 1, ValueType::kInt64, target}};
    auto jc = std::make_shared<OocHashJoinContext>(std::move(spec));
    OocHashBuildSink build(jc);
    ASSERT_SUCCESS(build.Init(&ctx, 1));
    DataChunk ch(sc, 1024);
    for (size_t i = 0; i < kRows; ++i) {
      ch.Append(Row({Value(static_cast<int64_t>(i)),
                     Value(static_cast<int64_t>(i % 97))}));
      if (ch.Size() == 1024) {
        ASSERT_SUCCESS(TestConsumeChunk(build, &ctx, 0, ch));
        ch.Reset(sc, 1024);
      }
    }
    if (ch.Size() > 0) {
      ASSERT_SUCCESS(TestConsumeChunk(build, &ctx, 0, ch));
    }
    ASSERT_SUCCESS(build.Combine(&ctx));

    ASSERT_TRUE(build.Finalize(&ctx).HasValue());

    ASSERT_NE(target->composite, nullptr);
    EXPECT_NE(target->composite->Describe().find("string_blocked_bloom"),
              std::string::npos);
    std::string key;
    for (size_t i = 0; i < kRows; i += 251) {
      key.clear();
      AppendTupleKeyInt64(&key, static_cast<int64_t>(i));
      AppendTupleKeyInt64(&key, static_cast<int64_t>(i % 97));
      EXPECT_FALSE(target->composite->RejectString(key)) << "i=" << i;
    }
    size_t rejected = 0;
    for (size_t i = kRows; i < kRows + 5'000; ++i) {
      key.clear();
      AppendTupleKeyInt64(&key, static_cast<int64_t>(i));
      AppendTupleKeyInt64(&key, static_cast<int64_t>(i % 97));
      if (target->composite->RejectString(key)) {
        ++rejected;
      }
    }
    EXPECT_GT(rejected, 4'000U);
  }
  EXPECT_EQ(ctx.grant.UsedBytes(), 0U);

  {
    const Schema sc("s", {Column("k", ValueType::kVarChar)});
    auto target = std::make_shared<RefusingSingleFilterSource>();
    OocHashJoinSpec spec;
    spec.left_schema = spec.right_schema = sc;
    spec.left_cols = spec.right_cols = {0};
    spec.dynamic_filter = true;
    spec.runtime_filter_probe_target = target;
    spec.runtime_filter_probe_col = 0;
    spec.runtime_filter_probe_type = ValueType::kVarChar;
    auto jc = std::make_shared<OocHashJoinContext>(std::move(spec));
    OocHashBuildSink build(jc);
    ASSERT_SUCCESS(build.Init(&ctx, 1));
    DataChunk ch(sc, 1024);
    for (size_t i = 0; i < kRows; ++i) {
      ch.Append(Row({Value("Str_" + std::to_string(i))}));
      if (ch.Size() == 1024) {
        ASSERT_SUCCESS(TestConsumeChunk(build, &ctx, 0, ch));
        ch.Reset(sc, 1024);
      }
    }
    if (ch.Size() > 0) {
      ASSERT_SUCCESS(TestConsumeChunk(build, &ctx, 0, ch));
    }
    ASSERT_SUCCESS(build.Combine(&ctx));

    ASSERT_TRUE(build.Finalize(&ctx).HasValue());

    ASSERT_NE(target->single_str, nullptr);
    EXPECT_NE(target->single_str->Describe().find("string_blocked_bloom(ci)"),
              std::string::npos);
    for (size_t i = 0; i < kRows; i += 257) {
      EXPECT_FALSE(target->single_str->RejectString("str_" + std::to_string(i)))
          << "i=" << i;
    }
  }
  EXPECT_EQ(ctx.grant.UsedBytes(), 0U);
}

TEST(PipelineP3aTest, ColumnarBuildCapScalesWithLiveBudgetAndZeroLeaks) {
  constexpr size_t kMiB = size_t{1} << 20;
  constexpr size_t kGiB = size_t{1} << 30;
  constexpr size_t kMax = std::numeric_limits<size_t>::max();

  EXPECT_EQ(OocHashJoinContext::ColumnarBuildCapBytes(0),
            OocHashJoinContext::kDefaultColumnarBuildBytes);
  EXPECT_EQ(OocHashJoinContext::ColumnarBuildCapBytes(kMiB), 0U);
  EXPECT_EQ(OocHashJoinContext::ColumnarBuildCapBytes(2 * kMiB), 512U << 10);
  EXPECT_EQ(OocHashJoinContext::ColumnarBuildCapBytes(4 * kGiB), kGiB);
  EXPECT_EQ(OocHashJoinContext::ColumnarBuildCapBytes(4 * kGiB, 3 * kGiB),
            kGiB);
  EXPECT_EQ(
      OocHashJoinContext::ColumnarBuildCapBytes(kGiB, kGiB - (100 * kMiB)),
      100 * kMiB);
  EXPECT_EQ(OocHashJoinContext::ColumnarBuildCapBytes(kGiB, kGiB), 0U);
  EXPECT_EQ(OocHashJoinContext::ColumnarBuildCapBytes(kGiB, kMax), 0U);
  EXPECT_GT(OocHashJoinContext::ColumnarBuildCapBytes(512 * kMiB), 64 * kMiB);

  const Schema sc(
      "b", {Column("k", ValueType::kInt64), Column("v", ValueType::kInt64)});
  std::vector<int64_t> col_k(256);
  std::vector<int64_t> col_v(256);
  for (size_t i = 0; i < 256; ++i) {
    col_k[i] = static_cast<int64_t>(i);
    col_v[i] = static_cast<int64_t>(i * 5);
  }
  auto run_build = [&](size_t op_override_bytes) -> bool {
    auto& mb = ProcessMemoryBudget::Global();
    mb.SetTestOpMemoryBytes(op_override_bytes);
    const ScopeExit restore([&] { mb.SetTestOpMemoryBytes(0); });
    QueryMemoryCoordinator coord(nullptr);
    auto grant_or = coord.AcquireGrant(size_t{16} << 20);
    EXPECT_TRUE(grant_or.HasValue());
    if (!grant_or.HasValue()) return false;
    PipelineContext ctx(nullptr, std::move(grant_or.Value()), 1);
    bool has_tile = false;
    {
      OocHashJoinSpec spec;
      spec.left_schema = spec.right_schema = sc;
      spec.left_cols = spec.right_cols = {0};
      auto jc = std::make_shared<OocHashJoinContext>(std::move(spec));
      OocHashBuildSink sink(jc);
      EXPECT_SUCCESS(sink.Init(&ctx, 1));
      TileColumnView c0;
      c0.logical_type = ValueType::kInt64;
      c0.phys_type = {.kind = PhysTypeKind::kI64};
      c0.encoding = TileEncoding::kFlat;
      c0.phys_rows = static_cast<uint32_t>(col_k.size());
      c0.data = col_k.data();
      TileColumnView c1 = c0;
      c1.data = col_v.data();
      // Mark heterogeneous so ingest takes the build_rows path and Finalize
      // exercises TryBuildColumnarBuildChunk directly.
      c1.is_heterogeneous = true;
      TileView tv;
      tv.SetColumns(static_cast<uint32_t>(col_k.size()), {c0, c1});
      EXPECT_SUCCESS(sink.ConsumeTile(&ctx, 0, tv));
      EXPECT_SUCCESS(sink.Combine(&ctx));
      EXPECT_TRUE(sink.Finalize(&ctx).HasValue());
      EXPECT_EQ(jc->build_rows.size(), col_k.size());
      has_tile = jc->build_tile.has_value();
      jc->ReleaseResidentMemory();
    }
    EXPECT_EQ(ctx.grant.UsedBytes(), 0U);
    return has_tile;
  };

  EXPECT_FALSE(run_build(kMiB));
  EXPECT_TRUE(run_build(4 * kMiB));
}

TEST(PipelineP3aTest,
     StarProbeChainAbsorbsLocalRfAndSemiRowBuildAndGuardsSoundness) {
  const Schema fact_sc(
      "f", {Column("k1", ValueType::kInt64), Column("k2", ValueType::kInt64),
            Column("amt", ValueType::kInt64)});
  const Schema d1_sc(
      "d1", {Column("id", ValueType::kInt64), Column("v1", ValueType::kInt64)});
  const Schema d2_sc(
      "d2", {Column("id", ValueType::kInt64), Column("v2", ValueType::kInt64)});
  const Schema s1_sc = fact_sc + d1_sc;

  auto build_join = [](const Schema& psc, const Schema& bsc, slot_t pcol,
                       JoinKind kind, const std::vector<Row>& brows,
                       bool null_safe = false) {
    OocHashJoinSpec spec;
    spec.kind = kind;
    spec.left_schema = psc;
    spec.right_schema = bsc;
    spec.left_cols = {pcol};
    spec.right_cols = {0};
    if (null_safe) {
      spec.key_null_safe = {true};
    }
    auto jc = std::make_shared<OocHashJoinContext>(std::move(spec));
    PipelineContext ctx(nullptr, QueryMemoryGrant{}, 1);
    OocHashBuildSink sink(jc);
    EXPECT_SUCCESS(sink.Init(&ctx, 1));
    DataChunk ch(bsc, brows.size());
    for (const Row& r : brows) ch.Append(r);
    EXPECT_SUCCESS(TestConsumeChunk(sink, &ctx, 0, ch));
    EXPECT_SUCCESS(sink.Combine(&ctx));
    EXPECT_TRUE(sink.Finalize(&ctx).HasValue());
    return jc;
  };

  std::vector<Row> d1_rows;
  for (int64_t i = 0; i < 40; ++i) {
    d1_rows.emplace_back(Row({Value(i * 2), Value(i * 10)}));
  }
  std::vector<Row> d2_rows;
  for (int64_t i = 0; i < 20; ++i) {
    d2_rows.emplace_back(Row({Value(i * 3), Value(i)}));
  }
  DataChunk fact_ch(fact_sc, 300);
  int64_t expected_sum = 0;
  size_t expected_cnt = 0;
  size_t expected_nulls_d1 = 0;
  size_t expected_rf_rej_d1 = 0;
  for (int64_t i = 0; i < 300; ++i) {
    const bool is_null = (i % 15 == 0);
    const int64_t k1 = is_null ? 0 : (i % 100);
    const int64_t k2 = i % 60;
    fact_ch.Append(
        Row({is_null ? Value() : Value(k1), Value(k2), Value(i + 1)}));
    if (is_null) {
      ++expected_nulls_d1;
      continue;
    }
    const bool hit_d1 = (k1 % 2 == 0) && (k1 < 80);
    if (!hit_d1) {
      ++expected_rf_rej_d1;
      continue;
    }
    const bool hit_d2 = (k2 % 3 == 0) && (k2 < 60);
    if (hit_d2) {
      ++expected_cnt;
      expected_sum += (i + 1) + ((k1 / 2) * 10);
    }
  }
  std::vector<int64_t> rf_keys;
  for (int64_t i = 0; i < 40; ++i) rf_keys.push_back(i * 2);
  const auto d1_rf = RuntimeFilterBuilder::FromKeys(rf_keys);

  for (const size_t workers : {size_t{1}, size_t{4}}) {
    SCOPED_TRACE(workers);
    auto jc1 = build_join(fact_sc, d1_sc, 0, JoinKind::kInner, d1_rows);
    jc1->runtime_filter = d1_rf;
    jc1->dynamic_filter_published = false;
    auto jc2 = build_join(s1_sc, d2_sc, 1, JoinKind::kSemi, d2_rows);
    // Drop build_tile on the SEMI step to verify row-backed SEMI stays fused.
    jc2->build_tile.reset();
    jc2->build_rows = d2_rows;

    DataChunk fact_copy(fact_sc, fact_ch.Size());
    for (size_t r = 0; r < fact_ch.Size(); ++r)
      fact_copy.Append(fact_ch.RowAt(r));
    auto leaf = MakeTestTileSource({std::move(fact_copy)}, "Fact");
    auto p1 = std::make_shared<OocAdaptiveHashProbeSource>(
        jc1, leaf, std::vector<std::shared_ptr<PipelineOperator>>{}, "P1");
    auto p2 = std::make_shared<OocAdaptiveHashProbeSource>(
        jc2, p1, std::vector<std::shared_ptr<PipelineOperator>>{}, "P2");
    PipelineContext ctx(nullptr, QueryMemoryGrant{}, workers);

    size_t got_cnt = 0;
    int64_t got_sum = 0;
    if (workers == 1) {
      ASSERT_SUCCESS(p2->Open(&ctx));
      EXPECT_TRUE(p2->HasStarProbeChain());
      TileArena arena;
      TileView out;
      while (true) {
        ASSIGN_OR_ASSERT_FAIL(bool, more, p2->NextTile(&ctx, arena, &out, 64));
        if (!more) break;
        for (size_t r = 0; r < out.Size(); ++r) {
          const Row row = out.RowAt(r);
          ++got_cnt;
          got_sum += row[2].AsInt64() + row[4].AsInt64();
        }
        out.Reset();
        arena.Reset();
      }
    } else {
      ASSERT_SUCCESS(p2->OpenParallel(&ctx, workers));
      EXPECT_TRUE(p2->HasStarProbeChain());
      std::vector<size_t> wcnt(workers, 0);
      std::vector<int64_t> wsum(workers, 0);
      ASSERT_SUCCESS(RunParallelTasks(workers, [&](size_t w) {
        TileArena arena;
        TileView out;
        while (true) {
          auto more = p2->NextTileParallel(&ctx, w, arena, &out, 64);
          EXPECT_TRUE(more.HasValue());
          if (!more.HasValue() || !more.Value()) break;
          for (size_t r = 0; r < out.Size(); ++r) {
            const Row row = out.RowAt(r);
            ++wcnt[w];
            wsum[w] += row[2].AsInt64() + row[4].AsInt64();
          }
          out.Reset();
          arena.Reset();
        }
      }));
      for (size_t w = 0; w < workers; ++w) {
        got_cnt += wcnt[w];
        got_sum += wsum[w];
      }
    }

    EXPECT_EQ(got_cnt, expected_cnt);
    EXPECT_EQ(got_sum, expected_sum);
    EXPECT_EQ(jc1->probe_stats.dynamic_filter_probe_rows, 300U);
    EXPECT_EQ(jc1->probe_stats.dynamic_filter_null_rejected, expected_nulls_d1);
    EXPECT_EQ(jc1->probe_stats.dynamic_filter_rejected, expected_rf_rej_d1);
    std::ostringstream oss;
    p2->DumpExplain(oss, 0);
    EXPECT_NE(oss.str().find("star_chain_fused_steps=2"), std::string::npos);
  }

  // Outer join, non-unique inner build, and null-safe key must stay unfused.
  auto check_unfused = [&](std::shared_ptr<OocHashJoinContext> jc1,
                           std::shared_ptr<OocHashJoinContext> jc2) {
    DataChunk copy(fact_sc, 4);
    for (size_t r = 0; r < 4; ++r) copy.Append(fact_ch.RowAt(r));
    auto leaf = MakeTestTileSource({std::move(copy)}, "Fact");
    auto p1 = std::make_shared<OocAdaptiveHashProbeSource>(
        std::move(jc1), leaf, std::vector<std::shared_ptr<PipelineOperator>>{},
        "P1");
    auto p2 = std::make_shared<OocAdaptiveHashProbeSource>(
        std::move(jc2), p1, std::vector<std::shared_ptr<PipelineOperator>>{},
        "P2");
    PipelineContext ctx(nullptr, QueryMemoryGrant{}, 1);
    ASSERT_SUCCESS(p2->Open(&ctx));
    EXPECT_FALSE(p2->HasStarProbeChain());
  };
  check_unfused(build_join(fact_sc, d1_sc, 0, JoinKind::kLeftOuter, d1_rows),
                build_join(s1_sc, d2_sc, 1, JoinKind::kInner, d2_rows));
  std::vector<Row> dup_rows = d1_rows;
  dup_rows.push_back(d1_rows.front());
  check_unfused(build_join(fact_sc, d1_sc, 0, JoinKind::kInner, dup_rows),
                build_join(s1_sc, d2_sc, 1, JoinKind::kInner, d2_rows));
  check_unfused(build_join(fact_sc, d1_sc, 0, JoinKind::kInner, d1_rows, true),
                build_join(s1_sc, d2_sc, 1, JoinKind::kInner, d2_rows));

  // RejectAll local RF on an INNER step drops all rows; on an ANTI step, local
  // RF must never prune unmatched or NULL probe rows.
  {
    const auto reject_all = RuntimeFilterBuilder().Build(true);
    auto jc1 = build_join(fact_sc, d1_sc, 0, JoinKind::kInner, d1_rows);
    jc1->runtime_filter = reject_all;
    jc1->dynamic_filter_published = false;
    auto jc2 = build_join(s1_sc, d2_sc, 1, JoinKind::kSemi, d2_rows);
    DataChunk copy(fact_sc, fact_ch.Size());
    for (size_t r = 0; r < fact_ch.Size(); ++r) copy.Append(fact_ch.RowAt(r));
    auto leaf = MakeTestTileSource({std::move(copy)}, "FactRej");
    auto p1 = std::make_shared<OocAdaptiveHashProbeSource>(
        jc1, leaf, std::vector<std::shared_ptr<PipelineOperator>>{}, "P1");
    auto p2 = std::make_shared<OocAdaptiveHashProbeSource>(
        jc2, p1, std::vector<std::shared_ptr<PipelineOperator>>{}, "P2");
    PipelineContext ctx(nullptr, QueryMemoryGrant{}, 1);

    ASSERT_SUCCESS(p2->Open(&ctx));
    EXPECT_TRUE(p2->HasStarProbeChain());
    TileArena arena;
    TileView out;
    ASSIGN_OR_ASSERT_FAIL(bool, more, p2->NextTile(&ctx, arena, &out, 64));

    EXPECT_FALSE(more);
    EXPECT_EQ(jc1->probe_stats.dynamic_filter_null_rejected, expected_nulls_d1);
    EXPECT_EQ(jc1->probe_stats.dynamic_filter_rejected,
              300U - expected_nulls_d1);
  }
  {
    const auto reject_all = RuntimeFilterBuilder().Build(true);
    auto jc1 = build_join(fact_sc, d1_sc, 0, JoinKind::kInner, d1_rows);
    auto jc2 = build_join(s1_sc, d2_sc, 1, JoinKind::kAnti, d2_rows);
    jc2->runtime_filter = reject_all;
    jc2->dynamic_filter_published = false;
    DataChunk anti_fact(fact_sc, 3);
    anti_fact.Append(Row({Value(int64_t{0}), Value(), Value(int64_t{1})}));
    anti_fact.Append(
        Row({Value(int64_t{2}), Value(int64_t{0}), Value(int64_t{2})}));
    anti_fact.Append(
        Row({Value(int64_t{4}), Value(int64_t{1}), Value(int64_t{3})}));
    auto leaf = MakeTestTileSource({std::move(anti_fact)}, "FactAnti");
    auto p1 = std::make_shared<OocAdaptiveHashProbeSource>(
        jc1, leaf, std::vector<std::shared_ptr<PipelineOperator>>{}, "P1");
    auto p2 = std::make_shared<OocAdaptiveHashProbeSource>(
        jc2, p1, std::vector<std::shared_ptr<PipelineOperator>>{}, "P2");
    PipelineContext ctx(nullptr, QueryMemoryGrant{}, 1);

    ASSERT_SUCCESS(p2->Open(&ctx));
    // TryBuildStarProbeChain keeps kAnti unfused via KeepProbeUnmatched; the
    // unfused probe must still ignore the local RejectAll filter for ANTI.
    EXPECT_FALSE(p2->HasStarProbeChain());
    size_t anti_cnt = 0;
    TileArena arena;
    TileView out;
    while (true) {
      ASSIGN_OR_ASSERT_FAIL(bool, more, p2->NextTile(&ctx, arena, &out, 64));
      if (!more) break;
      anti_cnt += out.Size();
      out.Reset();
      arena.Reset();
    }

    EXPECT_EQ(anti_cnt, 2U);
  }
}

TEST(PipelineP3aTest, StarDimDictCapsScaleWithBudgetAndGrowPast64K) {
  constexpr size_t kMiB = size_t{1} << 20;
  constexpr size_t kGiB = size_t{1} << 30;
  constexpr size_t kMax = std::numeric_limits<size_t>::max();

  EXPECT_EQ(OocGroupAggSink::StarDimDictMaxRowsForBudget(0), size_t{1} << 20);
  EXPECT_EQ(OocGroupAggSink::StarDimDictMaxRowsForBudget(3), 0U);
  EXPECT_EQ(OocGroupAggSink::StarDimDictMaxRowsForBudget(4 * kGiB),
            size_t{128} << 20);
  EXPECT_EQ(OocGroupAggSink::StarDimDictMaxDistinctForBudget(0, 100'000, false),
            size_t{1} << 16);
  EXPECT_EQ(
      OocGroupAggSink::StarDimDictMaxDistinctForBudget(4 * kGiB, kMax, false),
      0U);
  EXPECT_EQ(OocGroupAggSink::StarDimDictMaxDistinctForBudget(3, 10, false), 0U);
  EXPECT_GT(OocGroupAggSink::StarDimDictMaxDistinctForBudget(4 * kGiB,
                                                             5'000'000, true),
            size_t{1} << 20);

  if (!JitInt64Kernels::Available() || !StageEvalEnabled()) {
    return;
  }
  const ScopedEnvVar sync_jit("TINYLAMB_JIT_SYNC", "1");
  const ScopedEnvVar threshold("TINYLAMB_JIT_THRESHOLD_ROWS", "16");
  constexpr size_t kDimRows = (size_t{1} << 16) + 4'464;  // 70,000 > 64K
  const Schema dim_sc(
      "d", {Column("id", ValueType::kInt64), Column("s", ValueType::kVarChar)});
  DataChunk dim(dim_sc, kDimRows);
  for (size_t r = 0; r < kDimRows; ++r) {
    dim.Append(
        Row({Value(static_cast<int64_t>(r)), Value("k_" + std::to_string(r))}));
  }
  TileArena dim_arena;
  TileView dim_tile;
  ASSERT_SUCCESS(TileViewFromDataChunk(dim, dim_arena, &dim_tile));
  std::vector<uint32_t> heads(kDimRows);
  for (size_t i = 0; i < kDimRows; ++i) heads[i] = static_cast<uint32_t>(i);
  const std::array<OocGroupAggSink::StarProbeLeafView::StepView, 1> steps{{
      {.layout = StageProgram::HtLayout::kDirectArray,
       .key_from_leaf = true,
       .key_dim_idx = 0,
       .key_col_idx = 0,
       .table_ptr = heads.data(),
       .param0 = 0,
       .param1 = static_cast<uint64_t>(kDimRows - 1),
       .entries_ptr = nullptr,
       .build_tile = &dim_tile,
       .is_semi = false,
       .is_anti = false},
  }};
  const std::array<OocGroupAggSink::StarProbeLeafView::ColOrigin, 2> out_cols{{
      {.from_leaf = false, .dim_idx = 0, .col_idx = 1},
      {.from_leaf = true, .dim_idx = 0, .col_idx = 1},
  }};
  const Schema leaf_sc(
      "f", {Column("fk", ValueType::kInt64), Column("amt", ValueType::kInt64)});
  const Schema in_sc("in", {Column("s", ValueType::kVarChar),
                            Column("amt", ValueType::kInt64)});
  const Schema out_sc("out", {Column("s", ValueType::kVarChar),
                              Column("sm", ValueType::kInt64)});
  // Exceed TryConsumeStarProbeLeaf's 64-row seed so the remaining rows enter
  // EncodeStarDimKeys + RunFusedGroupedAggStage and bump surrogate batches.
  constexpr size_t kFactRows = 256;
  DataChunk facts(leaf_sc, kFactRows);
  std::map<std::string, int64_t> expected;
  for (size_t i = 0; i < kFactRows; ++i) {
    const size_t slot = i % 64U;
    const size_t fk = (slot < 32U) ? slot : (kDimRows - 1U - (slot - 32U));
    facts.Append(Row(
        {Value(static_cast<int64_t>(fk)), Value(static_cast<int64_t>(i + 1))}));
    expected["k_" + std::to_string(fk)] += static_cast<int64_t>(i + 1);
  }
  TileArena leaf_arena;
  TileView leaf;
  ASSERT_SUCCESS(TileViewFromDataChunk(facts, leaf_arena, &leaf));
  const OocGroupAggSink::StarProbeLeafView view{
      .steps = steps,
      .out_cols = out_cols,
      .leaf = &leaf,
      .leaf_row_map = nullptr,
      .slice_n = kFactRows,
  };

  auto run_with_budget = [&](size_t grant_bytes, size_t warmup_groups,
                             bool expect_fused) {
    QueryMemoryCoordinator coord(nullptr);
    ASSIGN_OR_ASSERT_FAIL(QueryMemoryGrant, grant,
                          coord.AcquireGrant(grant_bytes, grant_bytes));
    PipelineContext ctx(nullptr, std::move(grant), 1);
    {
      OocGroupAggSink sink(in_sc, {ColumnValueExp("s")},
                           {AggregateExpressionExp(AggregationType::kSum,
                                                   ColumnValueExp("amt"))},
                           out_sc);
      ASSERT_SUCCESS(sink.Init(&ctx, 1));
      std::array<uint64_t, 1> hits{};
      std::array<uint64_t, 1> nrej{};
      // Large (>64K) dimension dict builds are deferred until warmup proves
      // cardinality stays within the 256-group fused-kernel ceiling.
      ASSIGN_OR_ASSERT_FAIL(
          std::optional<size_t>, pre_warmup,
          sink.TryConsumeStarProbeLeaf(&ctx, 0, view, {}, hits, nrej));
      EXPECT_FALSE(pre_warmup.has_value());
      EXPECT_EQ(ctx.grant.UsedBytes(), 0U);

      constexpr size_t kWarmupBatch = 1024;
      constexpr size_t kWarmupBatches = 8;
      DataChunk warmup_chunk(in_sc, kWarmupBatch);
      std::map<std::string, int64_t> run_expected = expected;
      const size_t half = warmup_groups / 2U;
      for (size_t i = 0; i < kWarmupBatch; ++i) {
        const size_t slot = i % warmup_groups;
        const size_t fk =
            (slot < half) ? slot : (kDimRows - 1U - (slot - half));
        warmup_chunk.Append(
            Row({Value("k_" + std::to_string(fk)), Value(int64_t{1})}));
        run_expected["k_" + std::to_string(fk)] +=
            static_cast<int64_t>(kWarmupBatches);
      }
      TileArena warmup_arena;
      TileView warmup_tile;
      ASSERT_SUCCESS(
          TileViewFromDataChunk(warmup_chunk, warmup_arena, &warmup_tile));
      for (size_t b = 0; b < kWarmupBatches; ++b) {
        ASSERT_SUCCESS(sink.ConsumeTile(&ctx, 0, warmup_tile));
      }

      const size_t used_before = ctx.grant.UsedBytes();
      ASSIGN_OR_ASSERT_FAIL(
          std::optional<size_t>, matched,
          sink.TryConsumeStarProbeLeaf(&ctx, 0, view, {}, hits, nrej));
      if (expect_fused) {
        ASSERT_TRUE(matched.has_value());
        EXPECT_EQ(*matched, kFactRows);
        ASSERT_SUCCESS(sink.Combine(&ctx));
        EXPECT_GT(sink.StarDimSurrogateBatches(), 0U);
        ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<PipelineSource>, src,
                              sink.Finalize(&ctx));
        ASSERT_SUCCESS(src->Open(&ctx));
        std::map<std::string, int64_t> got;
        for (;;) {
          DataChunk out;
          ASSIGN_OR_ASSERT_FAIL(bool, more, TestNextChunk(*src, &ctx, &out));
          if (!more) break;
          for (size_t r = 0; r < out.Size(); ++r) {
            const Row row = out.RowAt(r);
            got[std::string(row[0].AsStringView())] = row[1].AsInt64();
          }
        }
        EXPECT_EQ(got, run_expected);
      } else {
        EXPECT_FALSE(matched.has_value());
        EXPECT_EQ(ctx.grant.UsedBytes(), used_before);
      }
    }
    EXPECT_EQ(ctx.grant.UsedBytes(), 0U);
  };

  run_with_budget(128 * kMiB, /*warmup_groups=*/64, /*expect_fused=*/true);
  run_with_budget(kMiB, /*warmup_groups=*/64, /*expect_fused=*/false);
  run_with_budget(128 * kMiB, /*warmup_groups=*/300, /*expect_fused=*/false);
}

TEST(PipelineP3aTest,
     DirectTupleBuildAdmitsSingleKeyVarCharDynamicFilterWithoutTarget) {
  struct DummyFilterTarget final : PipelineSource {
    StatusOr<bool> NextTile(PipelineContext*, TileArena&, TileView* out,
                            size_t) override {
      out->Reset();
      return false;
    }
    bool AttachRuntimeFilter(const std::shared_ptr<const RuntimeFilterGroup>&,
                             slot_t, ValueType) override {
      return true;
    }
    std::string Describe() const override { return "DummyFilterTarget"; }
  };

  using OptStr = std::optional<std::string>;
  using Pair = std::pair<int64_t, int64_t>;
  const Schema str_sc(
      "t", {Column("k", ValueType::kVarChar), Column("v", ValueType::kInt64)});
  Column ci_col("k", ValueType::kVarChar);
  ci_col.SetCollation(static_cast<uint8_t>(Collation::kCaseInsensitive));
  const Schema ci_sc("t", {std::move(ci_col), Column("v", ValueType::kInt64)});
  const std::string long_key = "long-varchar-key-over-12-bytes";
  const std::vector<OptStr> build_keys = {std::string(""), std::nullopt,
                                          std::string("alpha"), long_key};
  const std::vector<OptStr> probe_keys = {
      std::string(""),      std::nullopt, std::string("alpha"),
      std::string("ALPHA"), long_key,     std::string("miss")};
  auto make_chunk = [](const Schema& sc, const std::vector<OptStr>& keys) {
    DataChunk ch(sc, keys.size());
    const uint8_t coll = sc.GetColumn(0).GetCollation();
    for (size_t i = 0; i < keys.size(); ++i) {
      Value kv = keys[i].has_value() ? Value(std::string(*keys[i])) : Value();
      if (keys[i].has_value() && coll != 0) kv = kv.WithCollation(coll);
      ch.Append(Row({std::move(kv), Value(static_cast<int64_t>(i))}));
    }
    return ch;
  };
  auto run_case = [&](JoinKind kind, bool build_left, const Schema& sc,
                      const std::vector<OptStr>& bkeys, bool attach_primary,
                      bool attach_binding, ValueType probe_type,
                      bool expect_direct, const std::vector<Pair>& expected,
                      std::string_view expected_desc = {}) {
    QueryMemoryCoordinator coord(nullptr);
    ASSIGN_OR_ASSERT_FAIL(QueryMemoryGrant, grant,
                          coord.AcquireGrant(16U << 20));
    PipelineContext ctx(nullptr, std::move(grant), 1);
    bool tuple_ready = false;
    bool build_rows_empty = false;
    bool rf_published = false;
    bool has_local_rf = false;
    uint64_t build_row_conv = 0;
    std::string rf_desc;
    std::vector<Pair> got;
    {
      auto target = std::make_shared<DummyFilterTarget>();
      OocHashJoinSpec spec;
      spec.kind = kind;
      spec.build_left = build_left;
      spec.left_schema = spec.right_schema = sc;
      spec.left_cols = spec.right_cols = {0};
      spec.dynamic_filter = true;
      spec.runtime_filter_probe_type = probe_type;
      if (attach_primary) {
        spec.runtime_filter_probe_target = target;
        spec.runtime_filter_probe_col = slot_t{0};
      }
      if (attach_binding) {
        spec.runtime_filter_bindings.push_back(
            {0, slot_t{0}, probe_type, target});
      }
      auto jc = std::make_shared<OocHashJoinContext>(std::move(spec));
      OocHashBuildSink build(jc);
      ASSERT_SUCCESS(build.Init(&ctx, 1));
      DataChunk bchunk = make_chunk(sc, bkeys);
      OocQueryMetrics metrics;

      {
        OocQueryScope scope(&metrics);
        ASSERT_SUCCESS(TestConsumeChunk(build, &ctx, 0, bchunk));
        ASSERT_SUCCESS(build.Combine(&ctx));
        ASSERT_TRUE(build.Finalize(&ctx).HasValue());
      }
      tuple_ready = jc->tuple_index_ready;
      build_rows_empty = jc->build_rows.empty();
      rf_published = jc->dynamic_filter_published;
      has_local_rf = jc->runtime_filter != nullptr;
      rf_desc = jc->dynamic_filter_description;
      build_row_conv = metrics.Snapshot().row_conversions;

      auto probe_src = MakeTestTileSource(
          std::vector<DataChunk>{make_chunk(sc, probe_keys)}, "Probe");
      OocAdaptiveHashProbeSource probe(jc, probe_src, {});
      ASSERT_SUCCESS(probe.Open(&ctx));
      DataChunk out;
      for (;;) {
        ASSIGN_OR_ASSERT_FAIL(bool, more, TestNextChunk(probe, &ctx, &out, 64));
        if (!more) break;
        for (size_t r = 0; r < out.Size(); ++r) {
          const Row row = out.RowAt(r);
          const int64_t lv = row[1].IsNull() ? -1 : row[1].AsInt64();
          const int64_t rv =
              (row.Count() > 3 && !row[3].IsNull()) ? row[3].AsInt64() : -1;
          got.emplace_back(lv, rv);
        }
      }
      std::ranges::sort(got);
      jc->ReleaseResidentMemory();
    }

    EXPECT_EQ(build_rows_empty, expect_direct);
    if (expect_direct) {
      EXPECT_TRUE(tuple_ready);
      EXPECT_EQ(build_row_conv, 0U);
      EXPECT_FALSE(rf_published);
      EXPECT_FALSE(has_local_rf);
      if (!expected_desc.empty()) {
        EXPECT_EQ(rf_desc, expected_desc);
      }
    }
    EXPECT_EQ(got, expected);
    EXPECT_EQ(ctx.grant.UsedBytes(), 0U);
  };

  const std::vector<Pair> inner_right = {{0, 0}, {2, 2}, {4, 3}};
  const std::vector<Pair> inner_left = {{0, 0}, {2, 2}, {3, 4}};
  const std::vector<Pair> semi_right = {{0, -1}, {2, -1}, {4, -1}};
  const std::vector<Pair> anti_right = {{1, -1}, {3, -1}, {5, -1}};
  const std::vector<Pair> left_right = {{0, 0},  {1, -1}, {2, 2},
                                        {3, -1}, {4, 3},  {5, -1}};
  const std::vector<Pair> right_right = {{-1, 1}, {0, 0}, {2, 2}, {4, 3}};
  const std::vector<Pair> full_right = {{-1, 1}, {0, 0}, {1, -1}, {2, 2},
                                        {3, -1}, {4, 3}, {5, -1}};
  const std::vector<Pair> inner_ci = {{0, 0}, {2, 2}, {3, 2}, {4, 3}};

  run_case(JoinKind::kInner, false, str_sc, build_keys, false, false,
           ValueType::kNull, true, inner_right, "skipped=no_probe_target");
  run_case(JoinKind::kInner, true, str_sc, build_keys, false, false,
           ValueType::kNull, true, inner_left, "skipped=no_probe_target");
  run_case(JoinKind::kSemi, false, str_sc, build_keys, false, false,
           ValueType::kNull, true, semi_right, "skipped=no_probe_target");
  run_case(JoinKind::kAnti, false, str_sc, build_keys, false, false,
           ValueType::kNull, true, anti_right, "skipped=no_probe_target");
  run_case(JoinKind::kLeftOuter, false, str_sc, build_keys, false, false,
           ValueType::kNull, true, left_right, "skipped=no_probe_target");
  run_case(JoinKind::kRightOuter, false, str_sc, build_keys, false, false,
           ValueType::kNull, true, right_right, "skipped=no_probe_target");
  run_case(JoinKind::kFullOuter, false, str_sc, build_keys, false, false,
           ValueType::kNull, true, full_right, "skipped=no_probe_target");
  run_case(JoinKind::kInner, false, str_sc, {std::nullopt, std::nullopt}, false,
           false, ValueType::kNull, true, {}, "skipped=no_probe_target");
  run_case(JoinKind::kInner, false, str_sc, build_keys, true, false,
           ValueType::kInt64, false, inner_right);
  run_case(JoinKind::kInner, false, str_sc, build_keys, false, true,
           ValueType::kNull, false, inner_right);
  run_case(JoinKind::kInner, false, str_sc, build_keys, false, false,
           ValueType::kInt64, false, inner_right);
  run_case(JoinKind::kInner, false, ci_sc, build_keys, false, false,
           ValueType::kNull, false, inner_ci);
}

TEST(PipelineP3aTest, GraceHybridParallelFatalLaneSealsAndReleasesAllWorkers) {
  if (ParallelWorkerCount(4) < 2) {
    GTEST_SKIP();
  }

  static constexpr size_t kWorkers = 4;
  static constexpr size_t kBuildRows = 2400;
  const Schema sc("t", {Column("k", ValueType::kInt64),
                        Column("pad", ValueType::kVarChar)});

  class FailingParallelProbeSource final : public PipelineSource {
   public:
    explicit FailingParallelProbeSource(Schema schema)
        : schema_(std::move(schema)) {
      for (auto& c : released_) c.store(0, std::memory_order_relaxed);
      for (auto& c : lane_calls_) c.store(0, std::memory_order_relaxed);
    }

    [[nodiscard]] bool SupportsParallelPull() const noexcept override {
      return true;
    }
    [[nodiscard]] std::optional<size_t> MaxParallelWorkers(
        PipelineContext* /*ctx*/) override {
      return kWorkers;
    }
    Status Open(PipelineContext* /*ctx*/) override { return Status::kSuccess; }
    Status OpenParallel(PipelineContext* /*ctx*/,
                        size_t worker_count) override {
      opened_lanes_.store(worker_count, std::memory_order_release);
      return Status::kSuccess;
    }
    StatusOr<bool> NextTile(PipelineContext* /*ctx*/, TileArena& /*arena*/,
                            TileView* out, size_t /*max_rows*/) override {
      out->Reset();
      return false;
    }
    StatusOr<bool> NextTileParallel(PipelineContext* /*ctx*/, size_t worker_id,
                                    TileArena& arena, TileView* out,
                                    size_t /*max_rows*/) override {
      out->Reset();
      if (worker_id >= kWorkers) {
        return StatusError(StatusCode::kInvalidArgument, "bad worker_id");
      }
      if (released_[worker_id].load(std::memory_order_acquire) > 0) {
        calls_after_release_.fetch_add(1, std::memory_order_relaxed);
        return StatusError(StatusCode::kCorrupt, "called after release");
      }
      const size_t call =
          lane_calls_[worker_id].fetch_add(1, std::memory_order_acq_rel);
      if (worker_id == 0 && call == 1) {
        return StatusError(StatusCode::kRuntimeError,
                           "injected hybrid Grace probe failure");
      }
      if (call >= 8) {
        return false;
      }
      DataChunk chunk(schema_, 32);
      for (int64_t r = 0; r < 32; ++r) {
        const int64_t key = static_cast<int64_t>(
            (worker_id * 256 + call * 32 + static_cast<size_t>(r)) %
            kBuildRows);
        chunk.Append(Row({Value(key), Value(std::string(64, 'p'))}));
      }
      RETURN_IF_FAIL(TileViewFromDataChunk(chunk, arena, out));
      return true;
    }
    void ReleaseParallelWorker(size_t worker_id) noexcept override {
      if (worker_id < kWorkers) {
        released_[worker_id].fetch_add(1, std::memory_order_acq_rel);
      }
    }
    std::string Describe() const override {
      return "FailingParallelProbeSource";
    }

    size_t OpenedLanes() const noexcept {
      return opened_lanes_.load(std::memory_order_acquire);
    }
    size_t ReleasedCount(size_t w) const noexcept {
      return released_[w].load(std::memory_order_acquire);
    }
    size_t CallsAfterRelease() const noexcept {
      return calls_after_release_.load(std::memory_order_acquire);
    }

   private:
    Schema schema_;
    std::atomic<size_t> opened_lanes_{0};
    std::array<std::atomic<size_t>, kWorkers> released_{};
    std::array<std::atomic<size_t>, kWorkers> lane_calls_{};
    std::atomic<size_t> calls_after_release_{0};
  };

  auto& mem = ProcessMemoryBudget::Global();
  const bool prev_always = mem.AlwaysSpillEnabled();
  const ScopeExit restore_always([&] { mem.SetTestAlwaysSpill(prev_always); });
  mem.SetTestAlwaysSpill(false);

  ASSIGN_OR_ASSERT_FAIL(
      QueryMemoryGrant, grant,
      QueryMemoryCoordinator::Global().AcquireGrant(16U << 20, 16U << 20));
  PipelineContext ctx(nullptr, std::move(grant), kWorkers);
  auto probe_src = std::make_shared<FailingParallelProbeSource>(sc);
  std::array<Status, kWorkers> worker_statuses;
  worker_statuses.fill(Status::kSuccess);
  size_t opened_lanes = 0;

  {
    OocHashJoinSpec spec;
    spec.kind = JoinKind::kInner;
    spec.left_schema = spec.right_schema = sc;
    spec.left_cols = spec.right_cols = {0};
    auto jc = std::make_shared<OocHashJoinContext>(std::move(spec));
    jc->planned_budget_bytes = 1U << 20;

    OocHashBuildSink build(jc, "HybridFatalBuild");
    ASSERT_SUCCESS(build.Init(&ctx, 1));
    const std::string pad(512, 'b');
    for (size_t base = 0; base < kBuildRows; base += 128) {
      DataChunk chunk(sc, 128);
      for (size_t i = 0; i < 128 && base + i < kBuildRows; ++i) {
        chunk.Append(Row(
            {Value(static_cast<int64_t>(base + i)), Value(std::string(pad))}));
      }
      ASSERT_SUCCESS(TestConsumeChunk(build, &ctx, 0, chunk));
    }
    ASSERT_SUCCESS(build.Combine(&ctx));
    ASSERT_TRUE(build.Finalize(&ctx).HasValue());
    ASSERT_TRUE(jc->spilled);
    ASSERT_TRUE(jc->hybrid_p0_resident);

    OocAdaptiveHashProbeSource probe(jc, probe_src, {}, "HybridFatalProbe");
    ASSERT_TRUE(probe.SupportsParallelPull());
    ASSERT_SUCCESS(probe.OpenParallel(&ctx, kWorkers));
    opened_lanes = probe_src->OpenedLanes();
    ASSERT_GE(opened_lanes, 2U);

    ASSERT_SUCCESS(RunParallelTasks(kWorkers, [&](size_t w) {
      DataChunk out;
      for (;;) {
        auto more = TestNextChunkParallel(probe, &ctx, w, &out, 16);
        if (!more.HasValue()) {
          worker_statuses[w] = more.GetStatus();
          break;
        }
        if (!more.Value()) {
          break;
        }
      }
      probe.ReleaseParallelWorker(w);
    }));
  }

  bool saw_runtime_error = false;
  for (size_t w = 0; w < kWorkers; ++w) {
    if (!worker_statuses[w].ok()) {
      EXPECT_EQ(worker_statuses[w].GetCode(), StatusCode::kRuntimeError);
      saw_runtime_error = true;
    }
  }
  EXPECT_TRUE(saw_runtime_error);
  EXPECT_EQ(probe_src->CallsAfterRelease(), 0U);
  for (size_t w = 0; w < opened_lanes; ++w) {
    EXPECT_EQ(probe_src->ReleasedCount(w), 1U) << "lane=" << w;
  }
  EXPECT_EQ(ctx.grant.UsedBytes(), 0U);
  EXPECT_EQ(ctx.spill_store.Stats().live_segments, 0U);
}

TEST(PipelineP3aTest, GraceColumnarAndTupleGatesAndTightGrantDemotion) {
  // 1. Signed INT64 build vs UNSIGNED INT64 probe under spill (serial & par).
  {
    const Schema bsc(
        "b", {Column("k", ValueType::kInt64), Column("bv", ValueType::kInt64)});
    Column uk("k", ValueType::kInt64);
    uk.SetUnsigned(true);
    const Schema psc("p", {uk, Column("pv", ValueType::kInt64)});

    for (const size_t workers : {size_t{1}, size_t{4}}) {
      SCOPED_TRACE(testing::Message() << "signed_unsigned workers=" << workers);
      ASSIGN_OR_ASSERT_FAIL(
          QueryMemoryGrant, grant,
          QueryMemoryCoordinator::Global().AcquireGrant(16U << 20, 16U << 20));
      PipelineContext ctx(nullptr, std::move(grant), workers);
      std::vector<std::pair<int64_t, int64_t>> got;
      {
        OocHashJoinSpec spec;
        spec.kind = JoinKind::kInner;
        spec.left_schema = psc;
        spec.right_schema = bsc;
        spec.left_cols = {0};
        spec.right_cols = {0};
        auto jc = std::make_shared<OocHashJoinContext>(std::move(spec));
        OocHashBuildSink build(jc, "SignedBuild");
        ASSERT_SUCCESS(build.Init(&ctx, 1));
        DataChunk bchunk(bsc, 130);
        bchunk.Append(Row({Value(int64_t{-1}), Value(int64_t{999})}));
        for (int64_t i = 0; i < 128; ++i) {
          bchunk.Append(Row({Value(i), Value(i * 10)}));
        }
        ASSERT_SUCCESS(TestConsumeChunk(build, &ctx, 0, bchunk));
        ASSERT_SUCCESS(build.OnSpillRequested(&ctx));
        ASSERT_SUCCESS(build.Combine(&ctx));
        ASSERT_TRUE(build.Finalize(&ctx).HasValue());
        ASSERT_TRUE(jc->spilled);

        std::vector<DataChunk> pchunks;
        for (int64_t c = 0; c < 4; ++c) {
          DataChunk pc(psc, 33);
          if (c == 0) {
            pc.Append(
                Row({Value(static_cast<int64_t>(UINT64_MAX)).WithUnsigned(),
                     Value(int64_t{777})}));
          }
          for (int64_t i = 0; i < 32; ++i) {
            const int64_t k = c * 32 + i;
            pc.Append(Row({Value(k).WithUnsigned(), Value(k)}));
          }
          pchunks.push_back(std::move(pc));
        }
        auto psrc = MakeTestTileSource(std::move(pchunks), "UnsignedProbe");
        OocAdaptiveHashProbeSource probe(jc, psrc, {}, "SignedUnsignedProbe");
        if (workers > 1 && probe.SupportsParallelPull()) {
          ASSERT_SUCCESS(probe.OpenParallel(&ctx, workers));
          std::mutex mu;
          Status first_err = Status::kSuccess;
          ASSERT_SUCCESS(RunParallelTasks(workers, [&](size_t w) {
            DataChunk out;
            for (;;) {
              auto more = TestNextChunkParallel(probe, &ctx, w, &out, 32);
              if (!more.HasValue()) {
                std::scoped_lock lk(mu);
                if (first_err.ok()) first_err = more.GetStatus();
                break;
              }
              if (!more.Value()) break;
              std::scoped_lock lk(mu);
              for (size_t r = 0; r < out.Size(); ++r) {
                const Row row = out.RowAt(r);
                got.emplace_back(row[1].AsInt64(), row[3].AsInt64());
              }
            }
            probe.ReleaseParallelWorker(w);
          }));
          ASSERT_SUCCESS(first_err);
        } else {
          ASSERT_SUCCESS(probe.Open(&ctx));
          DataChunk out;
          for (;;) {
            ASSIGN_OR_ASSERT_FAIL(bool, more,
                                  TestNextChunk(probe, &ctx, &out, 32));
            if (!more) break;
            for (size_t r = 0; r < out.Size(); ++r) {
              const Row row = out.RowAt(r);
              got.emplace_back(row[1].AsInt64(), row[3].AsInt64());
            }
          }
        }
      }

      std::ranges::sort(got);
      ASSERT_EQ(got.size(), 128U);
      for (size_t i = 0; i < 128; ++i) {
        EXPECT_EQ(got[i],
                  (std::pair<int64_t, int64_t>{static_cast<int64_t>(i),
                                               static_cast<int64_t>(i) * 10}));
      }
      EXPECT_EQ(ctx.grant.UsedBytes(), 0U);
      EXPECT_EQ(ctx.spill_store.Stats().live_segments, 0U);
    }
  }

  // 2. Uncollated VARCHAR build + runtime und:ci RowVectorSource probe under
  // tight grant (`CanUseGraceTupleBuild` respects `probe_may_promote_ci`).
  {
    const auto ci = static_cast<uint8_t>(Collation::kCaseInsensitive);
    const Schema sc("s", {Column("k", ValueType::kVarChar),
                          Column("v", ValueType::kInt64)});
    ASSIGN_OR_ASSERT_FAIL(
        QueryMemoryGrant, grant,
        QueryMemoryCoordinator::Global().AcquireGrant(512U << 10, 512U << 10));
    PipelineContext ctx(nullptr, std::move(grant), 1);
    std::vector<std::pair<int64_t, int64_t>> got;
    {
      OocHashJoinSpec spec;
      spec.kind = JoinKind::kInner;
      spec.left_schema = spec.right_schema = sc;
      spec.left_cols = spec.right_cols = {0};
      auto jc = std::make_shared<OocHashJoinContext>(std::move(spec));
      jc->planned_budget_bytes = 64U << 10;

      std::vector<Row> prows;
      for (int64_t i = 0; i < 64; ++i) {
        prows.push_back(Row(
            {Value("KEY_" + std::to_string(i)).WithCollation(ci), Value(i)}));
      }
      auto psrc =
          std::make_shared<RowVectorSource>(std::move(prows), "CiProbe");
      OocAdaptiveHashProbeSource probe(jc, psrc, {}, "VarcharCiGrace");
      EXPECT_TRUE(jc->probe_may_promote_ci);

      OocHashBuildSink build(jc, "VarcharBuild");
      ASSERT_SUCCESS(build.Init(&ctx, 1));
      DataChunk bchunk(sc, 64);
      for (int64_t i = 0; i < 64; ++i) {
        bchunk.Append(Row({Value("key_" + std::to_string(i)), Value(i * 100)}));
      }
      ASSERT_SUCCESS(TestConsumeChunk(build, &ctx, 0, bchunk));
      ASSERT_SUCCESS(build.OnSpillRequested(&ctx));
      ASSERT_SUCCESS(build.Combine(&ctx));
      ASSERT_TRUE(build.Finalize(&ctx).HasValue());
      ASSERT_TRUE(jc->spilled);

      ASSERT_SUCCESS(probe.Open(&ctx));
      DataChunk out;
      for (;;) {
        ASSIGN_OR_ASSERT_FAIL(bool, more, TestNextChunk(probe, &ctx, &out, 32));
        if (!more) break;
        for (size_t r = 0; r < out.Size(); ++r) {
          const Row row = out.RowAt(r);
          got.emplace_back(row[1].AsInt64(), row[3].AsInt64());
        }
      }
    }

    std::ranges::sort(got);
    ASSERT_EQ(got.size(), 64U);
    for (size_t i = 0; i < 64; ++i) {
      EXPECT_EQ(got[i],
                (std::pair<int64_t, int64_t>{static_cast<int64_t>(i),
                                             static_cast<int64_t>(i) * 100}));
    }
    EXPECT_EQ(ctx.grant.UsedBytes(), 0U);
    EXPECT_EQ(ctx.spill_store.Stats().live_segments, 0U);
  }

  // 3. INT64 build with wide string payload + heterogeneous probe tiles
  // forcing `DemoteSliceToRows` at `probe_global_idx == 0` (tight grant
  // row/skew reload) AND at `probe_global_idx > 0` (preserving build_matched).
  for (const bool demote_at_zero : {true, false}) {
    SCOPED_TRACE(testing::Message() << "demote_at_zero=" << demote_at_zero);
    const Schema sc("d", {Column("k", ValueType::kInt64),
                          Column("payload", ValueType::kVarChar)});
    const size_t grant_bytes = demote_at_zero ? (256U << 10) : (2U << 20);
    ASSIGN_OR_ASSERT_FAIL(QueryMemoryGrant, grant,
                          QueryMemoryCoordinator::Global().AcquireGrant(
                              grant_bytes, grant_bytes));
    PipelineContext ctx(nullptr, std::move(grant), 1);
    std::multiset<std::pair<int64_t, int64_t>> got;
    std::multiset<std::pair<int64_t, int64_t>> expected;
    {
      OocHashJoinSpec spec;
      spec.kind = demote_at_zero ? JoinKind::kLeftOuter : JoinKind::kFullOuter;
      spec.left_schema = spec.right_schema = sc;
      spec.left_cols = spec.right_cols = {0};
      auto jc = std::make_shared<OocHashJoinContext>(std::move(spec));
      jc->planned_budget_bytes = demote_at_zero ? (48U << 10) : (256U << 10);

      OocHashBuildSink build(jc, "WideStrBuild");
      ASSERT_SUCCESS(build.Init(&ctx, 1));
      DataChunk bchunk(sc, 80);
      for (int64_t i = 0; i < 80; ++i) {
        bchunk.Append(Row({Value(i), Value(std::string(192, 'a'))}));
      }
      ASSERT_SUCCESS(TestConsumeChunk(build, &ctx, 0, bchunk));
      ASSERT_SUCCESS(build.OnSpillRequested(&ctx));
      ASSERT_SUCCESS(build.Combine(&ctx));
      ASSERT_TRUE(build.Finalize(&ctx).HasValue());
      ASSERT_TRUE(jc->spilled);

      std::vector<Row> prows;
      if (demote_at_zero) {
        for (int64_t i = 0; i < 100; ++i) {
          Value pv = (i % 2 == 0) ? Value(std::string(32, 'x')) : Value(i);
          prows.push_back(Row({Value(i), std::move(pv)}));
          expected.insert({i, i < 80 ? i : -1});
        }
      } else {
        // First 1024 rows form a normal flat tile (probe_global_idx > 0).
        for (int64_t i = 0; i < 1024; ++i) {
          const int64_t k = i % 40;
          prows.push_back(Row({Value(k), Value(std::string(64, 'f'))}));
          expected.insert({k, k});
        }
        // Second batch is heterogeneous, triggering mid-partition demotion.
        for (int64_t i = 40; i < 60; ++i) {
          Value pv = (i % 2 == 0) ? Value(std::string(32, 'h')) : Value(i);
          prows.push_back(Row({Value(i), std::move(pv)}));
          expected.insert({i, i});
        }
        for (int64_t i = 60; i < 80; ++i) {
          expected.insert({-1, i});
        }
      }
      auto psrc =
          std::make_shared<RowVectorSource>(std::move(prows), "HeteroProbe");
      OocAdaptiveHashProbeSource probe(jc, psrc, {}, "DemoteProbe");
      ASSERT_SUCCESS(probe.Open(&ctx));
      DataChunk out;
      for (;;) {
        ASSIGN_OR_ASSERT_FAIL(bool, more, TestNextChunk(probe, &ctx, &out, 64));
        if (!more) break;
        for (size_t r = 0; r < out.Size(); ++r) {
          const Row row = out.RowAt(r);
          const int64_t lk = row[0].IsNull() ? -1 : row[0].AsInt64();
          const int64_t rk = row[2].IsNull() ? -1 : row[2].AsInt64();
          got.insert({lk, rk});
        }
      }
    }

    EXPECT_EQ(got, expected);
    EXPECT_EQ(ctx.grant.UsedBytes(), 0U);
    EXPECT_EQ(ctx.spill_store.Stats().live_segments, 0U);
  }
}

TEST(PipelineP3aTest,
     SpilledNullAwareAntiPreservesThrowingProbeOpsAndScanFilters) {
  const Schema sc(
      "t", {Column("k", ValueType::kInt64), Column("d", ValueType::kInt64)});
  const Expression div_zero = BinaryExpressionExp(
      BinaryExpressionExp(ConstantValueExp(Value(int64_t{10})),
                          BinaryOperation::kDivide, ColumnValueExp("d")),
      BinaryOperation::kGreaterThan, ConstantValueExp(Value(int64_t{0})));
  const Expression safe_pred =
      BinaryExpressionExp(ColumnValueExp("d"), BinaryOperation::kGreaterThan,
                          ConstantValueExp(Value(int64_t{0})));

  auto make_spilled_null_anti =
      [&](PipelineContext& ctx) -> std::shared_ptr<OocHashJoinContext> {
    OocHashJoinSpec spec;
    spec.kind = JoinKind::kNullAwareAnti;
    spec.build_left = false;
    spec.left_schema = spec.right_schema = sc;
    spec.left_cols = spec.right_cols = {0};
    auto jc = std::make_shared<OocHashJoinContext>(std::move(spec));
    OocHashBuildSink build(jc, "NullAntiBuild");
    EXPECT_EQ(build.Init(&ctx, 1), Status::kSuccess);
    DataChunk bchunk(sc, 32);
    bchunk.Append(Row({Value(), Value(int64_t{1})}));
    for (int64_t i = 1; i < 32; ++i) {
      bchunk.Append(Row({Value(i), Value(i)}));
    }
    EXPECT_EQ(TestConsumeChunk(build, &ctx, 0, bchunk), Status::kSuccess);
    EXPECT_EQ(build.OnSpillRequested(&ctx), Status::kSuccess);
    EXPECT_EQ(build.Combine(&ctx), Status::kSuccess);
    EXPECT_TRUE(build.Finalize(&ctx).HasValue());
    EXPECT_TRUE(jc->spilled);
    EXPECT_TRUE(jc->build_has_null_key);
    return jc;
  };

  auto run_probe = [&](OocAdaptiveHashProbeSource& probe, PipelineContext& ctx,
                       size_t workers, size_t* out_rows) -> Status {
    *out_rows = 0;
    if (workers > 1 && probe.SupportsParallelPull()) {
      RETURN_IF_FAIL(probe.OpenParallel(&ctx, workers));
      std::mutex mu;
      Status first_err = Status::kSuccess;
      RETURN_IF_FAIL(RunParallelTasks(workers, [&](size_t w) {
        DataChunk out;
        for (;;) {
          auto more = TestNextChunkParallel(probe, &ctx, w, &out, 32);
          if (!more.HasValue()) {
            std::scoped_lock lk(mu);
            if (first_err.ok()) first_err = more.GetStatus();
            break;
          }
          if (!more.Value()) break;
          std::scoped_lock lk(mu);
          *out_rows += out.Size();
        }
        probe.ReleaseParallelWorker(w);
      }));
      return first_err;
    }
    RETURN_IF_FAIL(probe.Open(&ctx));
    DataChunk out;
    for (;;) {
      ASSIGN_OR_RETURN(bool, more, TestNextChunk(probe, &ctx, &out, 32));
      if (!more) break;
      *out_rows += out.Size();
    }
    return Status::kSuccess;
  };

  // 1. Throwing FilterOp in probe_ops_ (serial & parallel).
  for (const size_t workers : {size_t{1}, size_t{4}}) {
    SCOPED_TRACE(testing::Message() << "throwing_op workers=" << workers);
    ASSIGN_OR_ASSERT_FAIL(
        QueryMemoryGrant, grant,
        QueryMemoryCoordinator::Global().AcquireGrant(16U << 20, 16U << 20));
    PipelineContext ctx(nullptr, std::move(grant), workers);
    size_t rows = 0;
    Status st = Status::kSuccess;
    {
      auto jc = make_spilled_null_anti(ctx);
      std::vector<DataChunk> pchunks;
      for (int64_t t = 0; t < 4; ++t) {
        DataChunk pc(sc, 4);
        pc.Append(Row({Value(t * 10 + 1), Value(int64_t{2})}));
        pc.Append(
            Row({Value(t * 10 + 2), Value(t == 2 ? int64_t{0} : int64_t{3})}));
        pchunks.push_back(std::move(pc));
      }
      std::vector<std::shared_ptr<PipelineOperator>> ops;
      ops.push_back(std::make_shared<FilterOp>(div_zero, sc));
      OocAdaptiveHashProbeSource probe(
          jc, MakeTestTileSource(std::move(pchunks), "P15Probe"),
          std::move(ops), "P15NullAntiOp");
      st = run_probe(probe, ctx, workers, &rows);
    }

    EXPECT_FALSE(st.ok());
    EXPECT_EQ(ctx.grant.UsedBytes(), 0U);
    EXPECT_EQ(ctx.spill_store.Stats().live_segments, 0U);
  }

  // 2. Pushed ParallelTableScanSource::SetRowFilter (throwing vs safe).
  const Schema scan_sc(
      "t", {Column("k", ValueType::kInt64), Column("d", ValueType::kInt64),
            Column("pad", ValueType::kVarChar)});
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create("p15_not_in_" + RandomString()));
  const ScopeExit cleanup([&] { db->DeleteAll(); });
  auto writer = db->BeginContext();
  ASSIGN_OR_ASSERT_FAIL(Table, table, db->CreateTable(writer, scan_sc));
  const std::string scan_pad(256, 's');
  for (int64_t i = 0; i < 256; ++i) {
    ASSERT_SUCCESS(
        table
            .Insert(writer.txn_,
                    Row({Value(i), Value(i == 137 ? int64_t{0} : int64_t{2}),
                         Value(std::string(scan_pad))}))
            .GetStatus());
  }
  ASSERT_SUCCESS(writer.PreCommit());
  auto reader = db->BeginReadOnlyContext();

  for (const bool throwing : {true, false}) {
    for (const size_t workers : {size_t{1}, size_t{4}}) {
      SCOPED_TRACE(testing::Message() << "scan_filter throwing=" << throwing
                                      << " workers=" << workers);
      ASSIGN_OR_ASSERT_FAIL(
          QueryMemoryGrant, grant,
          QueryMemoryCoordinator::Global().AcquireGrant(16U << 20, 16U << 20));
      PipelineContext ctx(&reader, std::move(grant), workers);
      size_t rows = 0;
      Status st = Status::kSuccess;
      {
        OocHashJoinSpec spec;
        spec.kind = JoinKind::kNullAwareAnti;
        spec.build_left = false;
        spec.left_schema = scan_sc;
        spec.right_schema = sc;
        spec.left_cols = spec.right_cols = {0};
        auto jc = std::make_shared<OocHashJoinContext>(std::move(spec));
        OocHashBuildSink build(jc, "NullAntiScanBuild");
        ASSERT_SUCCESS(build.Init(&ctx, 1));
        DataChunk bchunk(sc, 32);
        bchunk.Append(Row({Value(), Value(int64_t{1})}));
        for (int64_t i = 1; i < 32; ++i) {
          bchunk.Append(Row({Value(i), Value(i)}));
        }
        ASSERT_SUCCESS(TestConsumeChunk(build, &ctx, 0, bchunk));
        ASSERT_SUCCESS(build.OnSpillRequested(&ctx));
        ASSERT_SUCCESS(build.Combine(&ctx));
        ASSERT_TRUE(build.Finalize(&ctx).HasValue());
        ASSERT_TRUE(jc->spilled);
        ASSERT_TRUE(jc->build_has_null_key);

        auto scan = std::make_shared<ParallelTableScanSource>(
            &table, scan_sc, std::nullopt, std::vector<IntegerPeekCompare>{},
            /*pages_per_morsel=*/1);
        std::vector<Expression> clauses{throwing ? div_zero : safe_pred};
        auto filter = relational_detail::CompileScanFilter(
            clauses, scan_sc, nullptr, /*compile_residual=*/false);
        scan->SetRowFilter(std::move(clauses), std::move(filter), {});
        OocAdaptiveHashProbeSource probe(jc, scan, {}, "P15NullAntiScan");
        st = run_probe(probe, ctx, workers, &rows);
      }

      if (throwing) {
        EXPECT_FALSE(st.ok());
      } else {
        EXPECT_EQ(st, Status::kSuccess);
        EXPECT_EQ(rows, 0U);
        EXPECT_GE(ctx.r13_empty_bypasses.load(), 1U);
      }
      EXPECT_EQ(ctx.grant.UsedBytes(), 0U);
      EXPECT_EQ(ctx.spill_store.Stats().live_segments, 0U);
    }
  }
}

TEST(PipelineP3aTest, GraceMultiTileColumnarBuildCoalesceRespectsTightGrant) {
  const Schema sc("c", {Column("k", ValueType::kInt64),
                        Column("pad", ValueType::kVarChar)});
  constexpr size_t kChunks = 24;
  constexpr size_t kRowsPerChunk = 16;
  constexpr size_t kTotalBuild = kChunks * kRowsPerChunk;

  for (const size_t grant_bytes : {size_t{256U << 10}, size_t{2U << 20}}) {
    SCOPED_TRACE(testing::Message() << "grant_bytes=" << grant_bytes);
    ASSIGN_OR_ASSERT_FAIL(QueryMemoryGrant, grant,
                          QueryMemoryCoordinator::Global().AcquireGrant(
                              grant_bytes, grant_bytes));
    PipelineContext ctx(nullptr, std::move(grant), 1);
    std::vector<int64_t> got;
    {
      OocHashJoinSpec spec;
      spec.kind = JoinKind::kInner;
      spec.left_schema = spec.right_schema = sc;
      spec.left_cols = spec.right_cols = {0};
      auto jc = std::make_shared<OocHashJoinContext>(std::move(spec));
      jc->planned_budget_bytes =
          grant_bytes == (256U << 10) ? (64U << 10) : (512U << 10);

      OocHashBuildSink build(jc, "CoalesceBuild");
      ASSERT_SUCCESS(build.Init(&ctx, 1));
      const std::string pad(384, 'c');
      for (size_t c = 0; c < kChunks; ++c) {
        DataChunk chunk(sc, kRowsPerChunk);
        for (size_t r = 0; r < kRowsPerChunk; ++r) {
          const int64_t key = static_cast<int64_t>(c * kRowsPerChunk + r);
          chunk.Append(Row({Value(key), Value(std::string(pad))}));
        }
        ASSERT_SUCCESS(TestConsumeChunk(build, &ctx, 0, chunk));
        if (c == 0) {
          ASSERT_SUCCESS(build.OnSpillRequested(&ctx));
        }
      }
      ASSERT_SUCCESS(build.Combine(&ctx));
      ASSERT_TRUE(build.Finalize(&ctx).HasValue());
      ASSERT_TRUE(jc->spilled);

      DataChunk pchunk(sc, kTotalBuild);
      for (size_t i = 0; i < kTotalBuild; ++i) {
        pchunk.Append(Row({Value(static_cast<int64_t>(i)), Value("p")}));
      }
      OocAdaptiveHashProbeSource probe(
          jc,
          MakeTestTileSource(std::vector<DataChunk>{std::move(pchunk)},
                             "CoalesceProbe"),
          {}, "CoalesceJoin");
      ASSERT_SUCCESS(probe.Open(&ctx));
      DataChunk out;
      for (;;) {
        ASSIGN_OR_ASSERT_FAIL(bool, more, TestNextChunk(probe, &ctx, &out, 64));
        if (!more) break;
        for (size_t r = 0; r < out.Size(); ++r) {
          got.push_back(out.RowAt(r)[0].AsInt64());
        }
      }
    }

    std::ranges::sort(got);
    ASSERT_EQ(got.size(), kTotalBuild);
    for (size_t i = 0; i < kTotalBuild; ++i) {
      EXPECT_EQ(got[i], static_cast<int64_t>(i));
    }
    EXPECT_EQ(ctx.grant.UsedBytes(), 0U);
    EXPECT_EQ(ctx.spill_store.Stats().live_segments, 0U);
  }
}

TEST(PipelineP3aTest, GraceHybridOpenParallelGuardsNullProbeSource) {
  constexpr size_t kBuildRows = 2400;
  // Use a VARCHAR key so `jc->key_mode == KeyMode::kBytes` and
  // `!build_rows.empty()` reaches the `p0_ci_safe` probe-source guard in
  // `OpenParallel`.
  const Schema sc("n", {Column("k", ValueType::kVarChar),
                        Column("pad", ValueType::kVarChar)});
  auto& mem = ProcessMemoryBudget::Global();
  const bool prev_always = mem.AlwaysSpillEnabled();
  const ScopeExit restore_always([&] { mem.SetTestAlwaysSpill(prev_always); });
  mem.SetTestAlwaysSpill(false);

  ASSIGN_OR_ASSERT_FAIL(
      QueryMemoryGrant, grant,
      QueryMemoryCoordinator::Global().AcquireGrant(16U << 20, 16U << 20));
  PipelineContext ctx(nullptr, std::move(grant), 4);

  {
    OocHashJoinSpec spec;
    spec.kind = JoinKind::kInner;
    spec.left_schema = spec.right_schema = sc;
    spec.left_cols = spec.right_cols = {0};
    auto jc = std::make_shared<OocHashJoinContext>(std::move(spec));
    jc->planned_budget_bytes = 1U << 20;

    OocHashBuildSink build(jc, "NullProbeBuild");
    ASSERT_SUCCESS(build.Init(&ctx, 1));
    const std::string pad(512, 'n');
    for (size_t base = 0; base < kBuildRows; base += 128) {
      DataChunk chunk(sc, 128);
      for (size_t i = 0; i < 128 && base + i < kBuildRows; ++i) {
        chunk.Append(Row({Value("key_" + std::to_string(base + i)),
                          Value(std::string(pad))}));
      }
      ASSERT_SUCCESS(TestConsumeChunk(build, &ctx, 0, chunk));
    }
    ASSERT_SUCCESS(build.Combine(&ctx));
    ASSERT_TRUE(build.Finalize(&ctx).HasValue());
    ASSERT_TRUE(jc->spilled);
    ASSERT_TRUE(jc->hybrid_p0_resident);
    ASSERT_EQ(jc->key_mode, PipelineJoinHashIndex::KeyMode::kBytes);
    ASSERT_FALSE(jc->build_rows.empty());

    OocAdaptiveHashProbeSource probe(jc, /*probe_source=*/nullptr, {},
                                     "NullProbeSource");
    ASSERT_SUCCESS(probe.OpenParallel(&ctx, 4));
  }

  EXPECT_EQ(ctx.grant.UsedBytes(), 0U);
  EXPECT_EQ(ctx.spill_store.Stats().live_segments, 0U);
}

TEST(PipelineP3aTest,
     ResidentNullAwareAntiAndEmptyBuildDrainThrowingProbeWithoutEmittingRows) {
  auto run_probe = [](OocAdaptiveHashProbeSource& probe, PipelineContext& ctx,
                      size_t workers, size_t* out_rows) -> Status {
    *out_rows = 0;
    if (workers > 1 && probe.SupportsParallelPull()) {
      RETURN_IF_FAIL(probe.OpenParallel(&ctx, workers));
      std::mutex mu;
      Status first_err = Status::kSuccess;
      RETURN_IF_FAIL(RunParallelTasks(workers, [&](size_t w) {
        DataChunk out;
        for (;;) {
          auto more = TestNextChunkParallel(probe, &ctx, w, &out, 32);
          if (!more.HasValue()) {
            std::scoped_lock lk(mu);
            if (first_err.ok()) first_err = more.GetStatus();
            break;
          }
          if (!more.Value()) break;
          std::scoped_lock lk(mu);
          *out_rows += out.Size();
        }
        probe.ReleaseParallelWorker(w);
      }));
      return first_err;
    }
    RETURN_IF_FAIL(probe.Open(&ctx));
    DataChunk out;
    for (;;) {
      ASSIGN_OR_RETURN(bool, more, TestNextChunk(probe, &ctx, &out, 32));
      if (!more) break;
      *out_rows += out.Size();
    }
    return Status::kSuccess;
  };

  auto make_div_filter = [](const Schema& sc) {
    const Expression denom =
        BinaryExpressionExp(ColumnValueExp("d"), BinaryOperation::kSubtract,
                            ConstantValueExp(Value(int64_t{1})));
    const Expression pred = BinaryExpressionExp(
        BinaryExpressionExp(ConstantValueExp(Value(int64_t{10})),
                            BinaryOperation::kDivide, denom),
        BinaryOperation::kGreaterThan, ConstantValueExp(Value(int64_t{0})));
    return std::make_shared<FilterOp>(pred, sc);
  };

  // 1. Resident kNullAwareAnti with NULL in build (INT64 and VARCHAR builds),
  // serial & parallel: non-throwing FilterOp emits 0 rows, throwing FilterOp
  // surfaces error, and safe probe still short-circuits.
  for (const bool varchar_key : {false, true}) {
    const Schema sc("t", {Column("k", varchar_key ? ValueType::kVarChar
                                                  : ValueType::kInt64),
                          Column("d", ValueType::kInt64)});
    auto make_key = [&](int64_t v) {
      return varchar_key ? Value("k_" + std::to_string(v)) : Value(v);
    };
    for (const size_t workers : {size_t{1}, size_t{4}}) {
      for (const int mode : {0, 1, 2}) {
        // mode 0: potentially throwing FilterOp, valid probe rows (d != 1)
        // mode 1: potentially throwing FilterOp, one throwing row (d == 1)
        // mode 2: no FilterOp (safe TileVectorSource short-circuits)
        SCOPED_TRACE(testing::Message()
                     << "naa varchar=" << varchar_key << " workers=" << workers
                     << " mode=" << mode);
        ASSIGN_OR_ASSERT_FAIL(QueryMemoryGrant, grant,
                              QueryMemoryCoordinator::Global().AcquireGrant(
                                  16U << 20, 16U << 20));
        PipelineContext ctx(nullptr, std::move(grant), workers);
        size_t rows = 0;
        Status st = Status::kSuccess;
        bool probe_opened = false;
        {
          OocHashJoinSpec spec;
          spec.kind = JoinKind::kNullAwareAnti;
          spec.build_left = false;
          spec.left_schema = spec.right_schema = sc;
          spec.left_cols = spec.right_cols = {0};
          auto jc = std::make_shared<OocHashJoinContext>(std::move(spec));
          OocHashBuildSink build(jc, "ResidentNaaBuild");
          ASSERT_SUCCESS(build.Init(&ctx, 1));
          DataChunk bchunk(sc, 4);
          bchunk.Append(Row({make_key(9), Value(int64_t{2})}));
          bchunk.Append(Row({Value(), Value(int64_t{2})}));
          ASSERT_SUCCESS(TestConsumeChunk(build, &ctx, 0, bchunk));
          ASSERT_SUCCESS(build.Combine(&ctx));
          ASSERT_TRUE(build.Finalize(&ctx).HasValue());
          ASSERT_FALSE(jc->spilled);
          ASSERT_TRUE(jc->build_has_null_key);

          std::vector<DataChunk> pchunks;
          for (int64_t t = 0; t < 4; ++t) {
            DataChunk pc(sc, 3);
            pc.Append(Row({make_key(t * 10 + 1), Value(int64_t{2})}));
            pc.Append(
                Row({make_key(t * 10 + 2),
                     Value(mode == 1 && t == 2 ? int64_t{1} : int64_t{3})}));
            pc.Append(Row({Value(), Value(int64_t{4})}));
            pchunks.push_back(std::move(pc));
          }
          std::vector<std::shared_ptr<PipelineOperator>> ops;
          if (mode != 2) {
            ops.push_back(make_div_filter(sc));
          }
          OocAdaptiveHashProbeSource probe(
              jc, MakeTestTileSource(std::move(pchunks), "ResidentNaaProbe"),
              std::move(ops), "ResidentNaaJoin");
          st = run_probe(probe, ctx, workers, &rows);
          probe_opened = jc->probe_opened;
        }

        if (mode == 1) {
          EXPECT_FALSE(st.ok());
          EXPECT_TRUE(probe_opened);
        } else {
          EXPECT_EQ(st, Status::kSuccess);
          EXPECT_EQ(rows, 0U);
          if (mode == 0 || varchar_key) {
            EXPECT_TRUE(probe_opened);
          } else {
            EXPECT_FALSE(probe_opened);
            EXPECT_GE(ctx.r13_empty_bypasses.load(), 1U);
          }
        }
        EXPECT_EQ(ctx.grant.UsedBytes(), 0U);
        EXPECT_EQ(ctx.spill_store.Stats().live_segments, 0U);
      }
    }
  }

  // 2. Resident IsEmptyBuildShortCircuit (kInner and kSemi, 0 build rows),
  // serial & parallel: non-throwing FilterOp emits 0 rows, throwing FilterOp
  // surfaces error.
  const Schema sc(
      "e", {Column("k", ValueType::kInt64), Column("d", ValueType::kInt64)});
  for (const JoinKind kind : {JoinKind::kInner, JoinKind::kSemi}) {
    for (const size_t workers : {size_t{1}, size_t{4}}) {
      for (const bool inject_throw : {false, true}) {
        SCOPED_TRACE(testing::Message()
                     << "empty_build kind=" << static_cast<int>(kind)
                     << " workers=" << workers << " throw=" << inject_throw);
        ASSIGN_OR_ASSERT_FAIL(QueryMemoryGrant, grant,
                              QueryMemoryCoordinator::Global().AcquireGrant(
                                  16U << 20, 16U << 20));
        PipelineContext ctx(nullptr, std::move(grant), workers);
        size_t rows = 0;
        Status st = Status::kSuccess;
        bool probe_opened = false;
        {
          OocHashJoinSpec spec;
          spec.kind = kind;
          spec.build_left = false;
          spec.left_schema = spec.right_schema = sc;
          spec.left_cols = spec.right_cols = {0};
          auto jc = std::make_shared<OocHashJoinContext>(std::move(spec));
          OocHashBuildSink build(jc, "ResidentEmptyBuild");
          ASSERT_SUCCESS(build.Init(&ctx, 1));
          ASSERT_SUCCESS(build.Combine(&ctx));
          ASSERT_TRUE(build.Finalize(&ctx).HasValue());
          ASSERT_FALSE(jc->spilled);
          ASSERT_EQ(jc->build_total_rows, 0U);

          std::vector<DataChunk> pchunks;
          for (int64_t t = 0; t < 4; ++t) {
            DataChunk pc(sc, 2);
            pc.Append(Row({Value(t * 10 + 1), Value(int64_t{2})}));
            pc.Append(
                Row({Value(t * 10 + 2),
                     Value(inject_throw && t == 2 ? int64_t{1} : int64_t{3})}));
            pchunks.push_back(std::move(pc));
          }
          std::vector<std::shared_ptr<PipelineOperator>> ops;
          ops.push_back(make_div_filter(sc));
          OocAdaptiveHashProbeSource probe(
              jc, MakeTestTileSource(std::move(pchunks), "ResidentEmptyProbe"),
              std::move(ops), "ResidentEmptyJoin");
          st = run_probe(probe, ctx, workers, &rows);
          probe_opened = jc->probe_opened;
        }

        EXPECT_TRUE(probe_opened);
        if (inject_throw) {
          EXPECT_FALSE(st.ok());
        } else {
          EXPECT_EQ(st, Status::kSuccess);
          EXPECT_EQ(rows, 0U);
        }
        EXPECT_EQ(ctx.grant.UsedBytes(), 0U);
        EXPECT_EQ(ctx.spill_store.Stats().live_segments, 0U);
      }
    }
  }
}

TEST(PipelineP3aTest,
     NestedSingleJoinNullAntiCollationConflictAndAliasedScanFilterBypass) {
  auto run_probe = [](OocAdaptiveHashProbeSource& probe, PipelineContext& ctx,
                      size_t workers, size_t* out_rows) -> Status {
    *out_rows = 0;
    if (workers > 1 && probe.SupportsParallelPull()) {
      RETURN_IF_FAIL(probe.OpenParallel(&ctx, workers));
      std::mutex mu;
      Status first_err = Status::kSuccess;
      RETURN_IF_FAIL(RunParallelTasks(workers, [&](size_t w) {
        DataChunk out;
        for (;;) {
          auto more = TestNextChunkParallel(probe, &ctx, w, &out, 32);
          if (!more.HasValue()) {
            std::scoped_lock lk(mu);
            if (first_err.ok()) first_err = more.GetStatus();
            break;
          }
          if (!more.Value()) break;
          std::scoped_lock lk(mu);
          *out_rows += out.Size();
        }
        probe.ReleaseParallelWorker(w);
      }));
      return first_err;
    }
    RETURN_IF_FAIL(probe.Open(&ctx));
    DataChunk out;
    for (;;) {
      ASSIGN_OR_RETURN(bool, more, TestNextChunk(probe, &ctx, &out, 32));
      if (!more) break;
      *out_rows += out.Size();
    }
    return Status::kSuccess;
  };

  // 1. R2-P1-2: Nested OocAdaptiveHashProbeSource (kSingle with duplicate
  // build keys) must not be bypassed by an outer empty-build or NULL-bearing
  // kNullAwareAnti join.
  {
    const Schema sc(
        "s", {Column("k", ValueType::kInt64), Column("v", ValueType::kInt64)});
    const Schema joined_sc(
        "j",
        {Column("lk", ValueType::kInt64), Column("lv", ValueType::kInt64),
         Column("rk", ValueType::kInt64), Column("rv", ValueType::kInt64)});
    for (const bool outer_null_anti : {false, true}) {
      SCOPED_TRACE(testing::Message()
                   << "nested_single outer_null_anti=" << outer_null_anti);
      ASSIGN_OR_ASSERT_FAIL(
          QueryMemoryGrant, grant,
          QueryMemoryCoordinator::Global().AcquireGrant(16U << 20, 16U << 20));
      PipelineContext ctx(nullptr, std::move(grant), 1);
      size_t rows = 0;
      Status st = Status::kSuccess;
      bool outer_opened = false;
      {
        OocHashJoinSpec inner_spec;
        inner_spec.kind = JoinKind::kSingle;
        inner_spec.build_left = false;
        inner_spec.left_schema = inner_spec.right_schema = sc;
        inner_spec.left_cols = inner_spec.right_cols = {0};
        auto inner_jc =
            std::make_shared<OocHashJoinContext>(std::move(inner_spec));
        OocHashBuildSink inner_build(inner_jc, "InnerSingleBuild");
        ASSERT_SUCCESS(inner_build.Init(&ctx, 1));
        DataChunk inner_b(sc, 2);
        inner_b.Append(Row({Value(int64_t{1}), Value(int64_t{10})}));
        inner_b.Append(Row({Value(int64_t{1}), Value(int64_t{20})}));
        ASSERT_SUCCESS(TestConsumeChunk(inner_build, &ctx, 0, inner_b));
        ASSERT_SUCCESS(inner_build.Combine(&ctx));
        ASSERT_TRUE(inner_build.Finalize(&ctx).HasValue());

        DataChunk inner_p(sc, 1);
        inner_p.Append(Row({Value(int64_t{1}), Value(int64_t{100})}));
        auto inner_probe = std::make_shared<OocAdaptiveHashProbeSource>(
            inner_jc, MakeTestTileSource({std::move(inner_p)}, "InnerProbe"),
            std::vector<std::shared_ptr<PipelineOperator>>{}, "InnerSingle");

        OocHashJoinSpec outer_spec;
        outer_spec.kind =
            outer_null_anti ? JoinKind::kNullAwareAnti : JoinKind::kInner;
        outer_spec.build_left = false;
        outer_spec.left_schema = joined_sc;
        outer_spec.right_schema = sc;
        outer_spec.left_cols = {0};
        outer_spec.right_cols = {0};
        auto outer_jc =
            std::make_shared<OocHashJoinContext>(std::move(outer_spec));
        OocHashBuildSink outer_build(outer_jc, "OuterBuild");
        ASSERT_SUCCESS(outer_build.Init(&ctx, 1));
        if (outer_null_anti) {
          DataChunk outer_b(sc, 2);
          outer_b.Append(Row({Value(), Value(int64_t{0})}));
          outer_b.Append(Row({Value(int64_t{9}), Value(int64_t{9})}));
          ASSERT_SUCCESS(TestConsumeChunk(outer_build, &ctx, 0, outer_b));
        }
        ASSERT_SUCCESS(outer_build.Combine(&ctx));
        ASSERT_TRUE(outer_build.Finalize(&ctx).HasValue());

        OocAdaptiveHashProbeSource outer_probe(outer_jc, inner_probe, {},
                                               "OuterJoin");
        st = run_probe(outer_probe, ctx, 1, &rows);
        outer_opened = outer_jc->probe_opened;
      }

      EXPECT_TRUE(outer_opened);
      EXPECT_EQ(st.GetCode(), StatusCode::kInvalidArgument);
      EXPECT_EQ(ctx.grant.UsedBytes(), 0U);
      EXPECT_EQ(ctx.spill_store.Stats().live_segments, 0U);
    }
  }

  // 2. R2-P1-3: NULL-bearing kNullAwareAnti on VARCHAR keys must preserve
  // runtime "Collation conflict" (binary vs und:ci, both orientations,
  // resident & spilled, serial & parallel) while emitting 0 rows on
  // non-conflicting NULL-bearing joins.
  {
    const auto ci = static_cast<uint8_t>(Collation::kCaseInsensitive);
    const auto bin = static_cast<uint8_t>(Collation::kBinary);
    const Schema sc("c", {Column("k", ValueType::kVarChar),
                          Column("v", ValueType::kInt64)});

    for (const bool spill : {false, true}) {
      for (const size_t workers : {size_t{1}, size_t{4}}) {
        for (const int variant : {0, 1, 2}) {
          // variant 0: build binary + NULL vs probe und:ci (conflict)
          // variant 1: build und:ci + NULL vs probe binary (conflict, par-safe)
          // variant 2: build untagged + NULL vs probe und:ci (valid, 0 rows)
          SCOPED_TRACE(testing::Message()
                       << "naa_collation spill=" << spill
                       << " workers=" << workers << " variant=" << variant);
          ASSIGN_OR_ASSERT_FAIL(QueryMemoryGrant, grant,
                                QueryMemoryCoordinator::Global().AcquireGrant(
                                    16U << 20, 16U << 20));
          PipelineContext ctx(nullptr, std::move(grant), workers);
          size_t rows = 0;
          Status st = Status::kSuccess;
          {
            OocHashJoinSpec spec;
            spec.kind = JoinKind::kNullAwareAnti;
            spec.build_left = false;
            spec.left_schema = spec.right_schema = sc;
            spec.left_cols = spec.right_cols = {0};
            auto jc = std::make_shared<OocHashJoinContext>(std::move(spec));
            OocHashBuildSink build(jc, "NaaCollBuild");
            ASSERT_SUCCESS(build.Init(&ctx, 1));
            DataChunk bchunk(sc, 4);
            Value bkey = variant == 0   ? Value("foo").WithCollation(bin)
                         : variant == 1 ? Value("FOO").WithCollation(ci)
                                        : Value("foo");
            bchunk.Append(Row({std::move(bkey), Value(int64_t{1})}));
            bchunk.Append(Row({Value(), Value(int64_t{2})}));
            ASSERT_SUCCESS(TestConsumeChunk(build, &ctx, 0, bchunk));
            if (spill) {
              ASSERT_SUCCESS(build.OnSpillRequested(&ctx));
            }
            ASSERT_SUCCESS(build.Combine(&ctx));
            ASSERT_TRUE(build.Finalize(&ctx).HasValue());
            ASSERT_EQ(jc->spilled, spill);
            ASSERT_TRUE(jc->build_has_null_key);

            std::vector<DataChunk> pchunks;
            for (int64_t t = 0; t < 4; ++t) {
              DataChunk pc(sc, 2);
              Value pkey = (t == 2)
                               ? (variant == 1 ? Value("foo").WithCollation(bin)
                                               : Value("FOO").WithCollation(ci))
                               : Value("bar_" + std::to_string(t));
              pc.Append(Row({std::move(pkey), Value(t)}));
              pc.Append(Row({Value("other_" + std::to_string(t)), Value(t)}));
              pchunks.push_back(std::move(pc));
            }
            OocAdaptiveHashProbeSource probe(
                jc, MakeTestTileSource(std::move(pchunks), "NaaCollProbe"), {},
                "NaaCollJoin");
            st = run_probe(probe, ctx, workers, &rows);
          }

          if (variant == 2) {
            EXPECT_EQ(st, Status::kSuccess);
            EXPECT_EQ(rows, 0U);
          } else {
            EXPECT_EQ(st.GetCode(), StatusCode::kInvalidArgument);
            EXPECT_NE(st.GetMessage().find("Collation conflict"),
                      std::string::npos)
                << st.GetMessage();
          }
          EXPECT_EQ(ctx.grant.UsedBytes(), 0U);
          EXPECT_EQ(ctx.spill_store.Stats().live_segments, 0U);
        }
      }
    }
  }

  // 3. R2-P2-1: Aliased ParallelTableScanSource safe RowFilter resolves
  // against OutputSchema() (short-circuits), while unresolved columns fail
  // closed (no bypass).
  {
    const Schema base_sc("base_t", {Column("k", ValueType::kInt64),
                                    Column("d", ValueType::kInt64)});
    const Schema alias_sc("p_alias", {Column("k", ValueType::kInt64),
                                      Column("d", ValueType::kInt64)});
    ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                          Database::Create("r2_p2_1_alias_" + RandomString()));
    const ScopeExit cleanup([&] { db->DeleteAll(); });
    auto writer = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, table, db->CreateTable(writer, base_sc));
    for (int64_t i = 0; i < 8; ++i) {
      ASSERT_SUCCESS(
          table.Insert(writer.txn_, Row({Value(i), Value(i + 1)})).GetStatus());
    }
    ASSERT_SUCCESS(writer.PreCommit());
    auto reader = db->BeginReadOnlyContext();

    for (const bool valid_alias : {true, false}) {
      SCOPED_TRACE(testing::Message() << "valid_alias=" << valid_alias);
      ASSIGN_OR_ASSERT_FAIL(
          QueryMemoryGrant, grant,
          QueryMemoryCoordinator::Global().AcquireGrant(16U << 20, 16U << 20));
      PipelineContext ctx(&reader, std::move(grant), 1);
      size_t rows = 0;
      bool probe_opened = false;
      {
        OocHashJoinSpec spec;
        spec.kind = JoinKind::kInner;
        spec.build_left = false;
        spec.left_schema = alias_sc;
        spec.right_schema = base_sc;
        spec.left_cols = spec.right_cols = {0};
        auto jc = std::make_shared<OocHashJoinContext>(std::move(spec));
        OocHashBuildSink build(jc, "AliasBypassBuild");
        ASSERT_SUCCESS(build.Init(&ctx, 1));
        ASSERT_SUCCESS(build.Combine(&ctx));
        ASSERT_TRUE(build.Finalize(&ctx).HasValue());

        auto scan = std::make_shared<ParallelTableScanSource>(&table, alias_sc);
        const ColumnName col_ref = valid_alias ? ColumnName("p_alias", "d")
                                               : ColumnName("wrong_alias", "d");
        const Expression pred = BinaryExpressionExp(
            ColumnValueExp(col_ref), BinaryOperation::kGreaterThan,
            ConstantValueExp(Value(int64_t{0})));
        std::vector<Expression> clauses{pred};
        auto filter = relational_detail::CompileScanFilter(
            clauses, alias_sc, nullptr, /*compile_residual=*/false);
        scan->SetRowFilter(std::move(clauses), std::move(filter), {});

        OocAdaptiveHashProbeSource probe(jc, scan, {}, "AliasBypassJoin");
        const Status st = run_probe(probe, ctx, 1, &rows);
        probe_opened = jc->probe_opened;
        if (valid_alias) {
          EXPECT_EQ(st, Status::kSuccess);
          EXPECT_EQ(rows, 0U);
          EXPECT_FALSE(probe_opened);
          EXPECT_GE(ctx.r13_empty_bypasses.load(), 1U);
        } else {
          EXPECT_TRUE(probe_opened);
          EXPECT_EQ(ctx.r13_empty_bypasses.load(), 0U);
        }
      }
      EXPECT_EQ(ctx.grant.UsedBytes(), 0U);
      EXPECT_EQ(ctx.spill_store.Stats().live_segments, 0U);
    }
  }
}

TEST(
    PipelineP3aTest,
    SemiReductionNullAntiCollationConflictAndDhjLookupEmptyBuildThrowingProbe) {
  // 1. R3-P1-6: Semi-reduced kNullAwareAnti build with NULL before a
  // conflicting VARCHAR key must retain the build row and surface "Collation
  // conflict" (while non-conflicting NULL-bearing joins still emit 0 rows).
  {
    const auto ci = static_cast<uint8_t>(Collation::kCaseInsensitive);
    const auto bin = static_cast<uint8_t>(Collation::kBinary);
    const Schema sc("s", {Column("k", ValueType::kVarChar),
                          Column("v", ValueType::kInt64)});

    for (const bool conflict : {true, false}) {
      SCOPED_TRACE(testing::Message() << "semi_naa conflict=" << conflict);
      ASSIGN_OR_ASSERT_FAIL(
          QueryMemoryGrant, grant,
          QueryMemoryCoordinator::Global().AcquireGrant(16U << 20, 16U << 20));
      PipelineContext ctx(nullptr, std::move(grant), 2);
      Status st = Status::kSuccess;
      size_t out_rows = 0;
      {
        OocHashJoinSpec spec;
        spec.kind = JoinKind::kNullAwareAnti;
        spec.build_left = false;
        spec.semi_reduction = true;
        spec.left_schema = spec.right_schema = sc;
        spec.left_cols = spec.right_cols = {0};
        auto jc = std::make_shared<OocHashJoinContext>(std::move(spec));

        OocSemiProbeIntakeSink intake(jc, "SemiNaaIntake");
        ASSERT_SUCCESS(intake.Init(&ctx, 1));
        DataChunk pchunk(sc, 2);
        pchunk.Append(
            Row({Value("FOO").WithCollation(ci), Value(int64_t{10})}));
        pchunk.Append(Row({Value("bar"), Value(int64_t{11})}));
        ASSERT_SUCCESS(TestConsumeChunk(intake, &ctx, 0, pchunk));
        ASSERT_SUCCESS(intake.Combine(&ctx));
        ASSERT_TRUE(intake.Finalize(&ctx).HasValue());
        ASSERT_TRUE(jc->semi_intake_completed);
        ASSERT_NE(jc->semi_probe_domain, nullptr);

        OocHashBuildSink build(jc, "SemiNaaBuild");
        ASSERT_SUCCESS(build.Init(&ctx, 2));
        DataChunk bchunk(sc, 2);
        bchunk.Append(Row({Value(), Value(int64_t{1})}));
        Value bkey = conflict ? Value("foo").WithCollation(bin) : Value("foo");
        bchunk.Append(Row({std::move(bkey), Value(int64_t{2})}));
        ASSERT_SUCCESS(TestConsumeChunk(build, &ctx, 0, bchunk));
        ASSERT_SUCCESS(build.Combine(&ctx));
        ASSERT_TRUE(build.Finalize(&ctx).HasValue());
        ASSERT_TRUE(jc->build_has_null_key);

        OocAdaptiveHashProbeSource probe(
            jc, MakeTestTileSource(std::vector<DataChunk>{}, "Unused"), {},
            "SemiNaaProbe");
        st = probe.Open(&ctx);
        if (st.ok()) {
          DataChunk out;
          for (;;) {
            auto more = TestNextChunk(probe, &ctx, &out, 32);
            if (!more.HasValue()) {
              st = more.GetStatus();
              break;
            }
            if (!more.Value()) break;
            out_rows += out.Size();
          }
        }
      }

      if (conflict) {
        EXPECT_EQ(st.GetCode(), StatusCode::kInvalidArgument);
        EXPECT_NE(st.GetMessage().find("Collation conflict"), std::string::npos)
            << st.GetMessage();
      } else {
        EXPECT_EQ(st, Status::kSuccess);
        EXPECT_EQ(out_rows, 0U);
      }
      EXPECT_EQ(ctx.grant.UsedBytes(), 0U);
      EXPECT_EQ(ctx.spill_store.Stats().live_segments, 0U);
    }
  }

  // 2. R3-P1-7: OocDhjLookupSource::Open must not bypass throwing probe ops or
  // nested kSingle sources on an empty build, while keeping R13 bypass for
  // safe probe streams.
  {
    const Schema sc(
        "d", {Column("k", ValueType::kInt64), Column("v", ValueType::kInt64)});
    const Schema joined_sc(
        "j",
        {Column("lk", ValueType::kInt64), Column("lv", ValueType::kInt64),
         Column("rk", ValueType::kInt64), Column("rv", ValueType::kInt64)});
    const Expression denom =
        BinaryExpressionExp(ColumnValueExp("v"), BinaryOperation::kSubtract,
                            ConstantValueExp(Value(int64_t{1})));
    const Expression div_pred = BinaryExpressionExp(
        BinaryExpressionExp(ConstantValueExp(Value(int64_t{10})),
                            BinaryOperation::kDivide, denom),
        BinaryOperation::kGreaterThan, ConstantValueExp(Value(int64_t{0})));

    // mode 0: throwing FilterOp (v == 1) -> surfaces error
    // mode 1: potentially throwing FilterOp (v != 1) -> drains, emits 0 rows
    // mode 2: nested kSingle OocAdaptiveHashProbeSource -> surfaces error
    // mode 3: safe TileVectorSource, empty ops -> R13 short-circuit
    for (const int mode : {0, 1, 2, 3}) {
      SCOPED_TRACE(testing::Message() << "dhj_empty mode=" << mode);
      ASSIGN_OR_ASSERT_FAIL(
          QueryMemoryGrant, grant,
          QueryMemoryCoordinator::Global().AcquireGrant(16U << 20, 16U << 20));
      PipelineContext ctx(nullptr, std::move(grant), 1);
      Status st = Status::kSuccess;
      size_t out_rows = 0;
      bool probe_opened = false;
      bool short_circuit_after = false;
      {
        const Schema& psc = mode == 2 ? joined_sc : sc;
        OocHashJoinSpec spec;
        spec.kind = JoinKind::kInner;
        spec.build_left = false;
        spec.left_schema = psc;
        spec.right_schema = sc;
        spec.left_cols = {0};
        spec.right_cols = {0};
        auto jc = std::make_shared<OocHashJoinContext>(std::move(spec));
        OocHashBuildSink build(jc, "DhjEmptyBuild");
        ASSERT_SUCCESS(build.Init(&ctx, 1));
        ASSERT_SUCCESS(build.Combine(&ctx));
        ASSERT_TRUE(build.Finalize(&ctx).HasValue());
        ASSERT_EQ(jc->build_total_rows, 0U);

        std::shared_ptr<PipelineSource> psrc;
        std::vector<std::shared_ptr<PipelineOperator>> ops;
        if (mode == 2) {
          OocHashJoinSpec single_spec;
          single_spec.kind = JoinKind::kSingle;
          single_spec.build_left = false;
          single_spec.left_schema = single_spec.right_schema = sc;
          single_spec.left_cols = single_spec.right_cols = {0};
          auto single_jc =
              std::make_shared<OocHashJoinContext>(std::move(single_spec));
          OocHashBuildSink single_build(single_jc, "DhjInnerSingleBuild");
          ASSERT_SUCCESS(single_build.Init(&ctx, 1));
          DataChunk sb(sc, 2);
          sb.Append(Row({Value(int64_t{1}), Value(int64_t{10})}));
          sb.Append(Row({Value(int64_t{1}), Value(int64_t{20})}));
          ASSERT_SUCCESS(TestConsumeChunk(single_build, &ctx, 0, sb));
          ASSERT_SUCCESS(single_build.Combine(&ctx));
          ASSERT_TRUE(single_build.Finalize(&ctx).HasValue());
          DataChunk sp(sc, 1);
          sp.Append(Row({Value(int64_t{1}), Value(int64_t{100})}));
          psrc = std::make_shared<OocAdaptiveHashProbeSource>(
              single_jc, MakeTestTileSource({std::move(sp)}, "SingleP"),
              std::vector<std::shared_ptr<PipelineOperator>>{},
              "DhjInnerSingle");
        } else {
          DataChunk pc(sc, 2);
          pc.Append(Row({Value(int64_t{1}), Value(int64_t{2})}));
          pc.Append(Row(
              {Value(int64_t{2}), Value(mode == 0 ? int64_t{1} : int64_t{3})}));
          psrc = MakeTestTileSource({std::move(pc)}, "DhjProbe");
          if (mode == 0 || mode == 1) {
            ops.push_back(std::make_shared<FilterOp>(div_pred, sc));
          }
        }

        auto state = std::make_shared<OocDhjState>(
            jc, std::nullopt, psc.ColumnCount(), sc.ColumnCount(), 0);
        OocDhjLookupSource lookup(state, std::move(psrc), std::move(ops),
                                  "DhjEmptyLookup");
        st = lookup.Open(&ctx);
        probe_opened = jc->probe_opened;
        if (st.ok()) {
          DataChunk out;
          for (;;) {
            auto more = TestNextChunk(lookup, &ctx, &out, 32);
            if (!more.HasValue()) {
              st = more.GetStatus();
              break;
            }
            if (!more.Value()) break;
            out_rows += out.Size();
          }
        }
        short_circuit_after = state->short_circuit_empty;
      }

      if (mode == 0) {
        EXPECT_FALSE(st.ok());
        EXPECT_TRUE(probe_opened);
        EXPECT_EQ(ctx.r13_empty_bypasses.load(), 0U);
      } else if (mode == 1) {
        EXPECT_EQ(st, Status::kSuccess);
        EXPECT_EQ(out_rows, 0U);
        EXPECT_TRUE(probe_opened);
        EXPECT_TRUE(short_circuit_after);
        EXPECT_EQ(ctx.r13_empty_bypasses.load(), 0U);
      } else if (mode == 2) {
        EXPECT_EQ(st.GetCode(), StatusCode::kInvalidArgument);
        EXPECT_TRUE(probe_opened);
        EXPECT_EQ(ctx.r13_empty_bypasses.load(), 0U);
      } else {
        EXPECT_EQ(st, Status::kSuccess);
        EXPECT_EQ(out_rows, 0U);
        EXPECT_FALSE(probe_opened);
        EXPECT_TRUE(short_circuit_after);
        EXPECT_EQ(ctx.r13_empty_bypasses.load(), 1U);
      }
      EXPECT_EQ(ctx.grant.UsedBytes(), 0U);
      EXPECT_EQ(ctx.spill_store.Stats().live_segments, 0U);
    }
  }
}

}  // namespace
}  // namespace tinylamb
