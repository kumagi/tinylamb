/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "executor/high_ir.hpp"

#include <algorithm>
#include <array>
#include <bit>
#include <cmath>
#include <limits>
#include <memory>
#include <sstream>
#include <type_traits>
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
#include "executor/detail/hash_join_mode.hpp"
#include "executor/detail/high_access.hpp"
#include "executor/detail/high_utils.hpp"
#include "executor/detail/lowering_admission.hpp"
#include "executor/detail/pipeline/ooc_common.hpp"
#include "executor/detail/pipeline/ooc_sinks.hpp"
#include "executor/detail/pipeline/pipeline_ops.hpp"
#include "executor/detail/pipeline/pipeline_p3b_test.hpp"
#include "executor/detail/pipeline/pipeline_state.hpp"
#include "executor/detail/query_memory.hpp"
#include "executor/detail/relation.hpp"
#include "executor/detail/scan_filter.hpp"
#include "executor/high_lowering.hpp"
#include "executor/pipeline_lowering.hpp"
#include "expression/aggregate_expression.hpp"
#include "expression/binary_expression.hpp"
#include "expression/case_expression.hpp"
#include "expression/evaluation_context.hpp"
#include "expression/function_call_expression.hpp"
#include "expression/function_registry.hpp"
#include "expression/in_expression.hpp"
#include "expression/interval_expression.hpp"
#include "expression/jit_runtime.hpp"
#include "expression/lamb_facts.hpp"
#include "expression/lamb_stage_arena.hpp"
#include "expression/parameter_slot.hpp"
#include "expression/scalar_utils.hpp"
#include "expression/stage_opt.hpp"
#include "expression/statement.hpp"
#include "expression/tile_builtin.hpp"
#include "expression/window_function_expression.hpp"
#include "gtest/gtest.h"
#include "index/index_schema.hpp"
#include "plan/aggregation_plan.hpp"
#include "plan/distinct_plan.hpp"
#include "plan/full_scan_plan.hpp"
#include "plan/incremental_sort_plan.hpp"
#include "plan/index_only_scan_plan.hpp"
#include "plan/index_scan_plan.hpp"
#include "plan/limit_plan.hpp"
#include "plan/merge_join_plan.hpp"
#include "plan/product_plan.hpp"
#include "plan/projection_plan.hpp"
#include "plan/recursive_cte_plan.hpp"
#include "plan/relation_rename_plan.hpp"
#include "plan/selection_plan.hpp"
#include "plan/set_operation_plan.hpp"
#include "plan/sort_distinct_plan.hpp"
#include "plan/sort_plan.hpp"
#include "plan/topn_plan.hpp"
#include "plan/values_plan.hpp"
#include "plan/window_plan.hpp"
#include "type/date.hpp"
#include "type/numeric.hpp"
#include "type/vector.hpp"

namespace tinylamb {
namespace {
using namespace pipeline_tile_test;
StatusOr<bool> RunFusedStageChunk(ProjectOp& project, PipelineContext* ctx,
                                  const DataChunk& input, FilterOp& filter,
                                  DataChunk* output) {
  TileArena arena(nullptr, TileArenaBilling::kExternallyAccounted);
  TileView in_tile;
  RETURN_IF_FAIL(TileViewFromDataChunk(input, arena, &in_tile));
  TileView out_tile;
  ASSIGN_OR_RETURN(
      bool, ran,
      project.TryRunFusedStage(ctx, in_tile, filter, arena, &out_tile));
  if (!ran) return false;
  RETURN_IF_FAIL(MaterializeTileToDataChunk(out_tile, output, nullptr));
  return true;
}

Status ProcessInPlaceSelectionChunk(PipelineOperator& op, PipelineContext* ctx,
                                    DataChunk* chunk, bool* exhausted,
                                    bool* handled) {
  TileArena arena(nullptr, TileArenaBilling::kExternallyAccounted);
  TileView tile;
  RETURN_IF_FAIL(TileViewFromDataChunk(*chunk, arena, &tile));
  std::vector<std::pair<const void*, ValueType>> orig_cols;
  orig_cols.reserve(tile.ColumnCount());
  for (const TileColumnView& col : tile.Columns()) {
    orig_cols.emplace_back(col.data, col.logical_type);
  }
  const uint32_t orig_phys = tile.PhysicalSize();
  RETURN_IF_FAIL(
      op.ProcessTileInPlaceSelection(ctx, arena, &tile, exhausted, handled));
  if (!*handled) return Status::kSuccess;
  bool same_cols = tile.ColumnCount() == orig_cols.size() &&
                   tile.PhysicalSize() == orig_phys;
  for (size_t c = 0; same_cols && c < orig_cols.size(); ++c) {
    same_cols = tile.Col(c).data == orig_cols[c].first &&
                tile.Col(c).logical_type == orig_cols[c].second;
  }
  if (same_cols) {
    if (tile.HasSelection()) {
      if (tile.Empty()) {
        chunk->SliceInPlace(0, 0);
      } else {
        chunk->SetSelection(tile.Selection());
      }
    }
    return Status::kSuccess;
  }
  return MaterializeTileToDataChunk(tile, chunk, nullptr);
}

Plan Input(std::string_view name) {
  return std::make_shared<ValuesPlan>(
      Schema(name,
             {Column("k", ValueType::kInt64), Column("s", ValueType::kInt64),
              Column("x", ValueType::kInt64)}),
      std::vector<Row>{Row({Value(1), Value(2), Value(5)}),
                       Row({Value(1), Value(2), Value(7)}),
                       Row({Value(), Value(2), Value(9)})});
}

const LambOp* FindInstruction(const HighProgram& high, const PlanBase* plan) {
  for (const auto& n : high.Instructions())
    if (n.resource_id == plan->ResourceId()) return &n;
  return nullptr;
}

TEST(HighProgramTest, RejectsMismatchedOperationAttributesBeforeBinding) {
  const auto high = ImportHigh(Input("t"));
  ASSERT_SUCCESS(high.GetStatus());
  auto leaf = high.Instructions().front();
  ASSERT_TRUE(leaf.Values());
  const auto values = leaf.attrs;

  leaf.op = HighOp::kDummyScan;
  EXPECT_FALSE(HighProgram({leaf}).Valid());
  leaf.attrs = std::monostate{};
  EXPECT_TRUE(HighProgram({leaf}).Valid());
  leaf.op = HighOp::kValues;
  leaf.attrs = std::make_shared<HighSource>();
  EXPECT_FALSE(HighProgram({leaf}).Valid());
  leaf.attrs = values;
  ASSERT_SUCCESS(HighProgram({leaf}).GetStatus());

  LambOp map;
  map.op = HighOp::kMap;
  map.inputs.push_back({.producer = 0, .required = {}});
  map.schema = leaf.schema;
  map.attrs = LambStage{HighRows{0}, LambFilterStage{}};
  EXPECT_FALSE(HighProgram({leaf, map}).Valid());
  map.attrs = HighCommand{StatementType::kDelete};
  EXPECT_FALSE(HighProgram({leaf, map}).Valid());
  EXPECT_FALSE(map.Stage());
  EXPECT_FALSE(map.Values());
  EXPECT_TRUE(map.Command());
}

TEST(HighProgramTest, ExecutionFrameBorrowsSlotFreeInstructions) {
  LambOp node;
  node.op = HighOp::kMap;
  node.columns.emplace_back("k", ColumnValueExp("t.k"));
  auto scan = std::make_shared<HighScan>();
  scan->where = ConstantValueExp(Value(true));
  node.attrs = scan;
  size_t calls = 0;
  const auto slot = std::make_shared<ParameterSlot>(0, Value(5));
  LambExecutionFrame frame{[&](const Expression& e) -> Expression {
    ++calls;
    return e == slot ? ConstantValueExp(Value(7)) : e;
  }};

  EXPECT_FALSE(frame.Instantiate(node));
  EXPECT_EQ(calls, 0U);
  scan->where = slot;
  auto bound = frame.Instantiate(node);
  ASSERT_TRUE(bound);
  EXPECT_EQ(bound->Scan()->where->AsConstantValue().GetValue(), Value(7));
  EXPECT_EQ(scan->where, slot);
  EXPECT_FALSE(bound->ContainsParameterSlots());
  node.attrs = std::monostate{};
  node.op = HighOp::kReduce;
  auto reduction = std::make_shared<LambReduction>();
  auto spec = std::make_shared<LambReduceSpec>();
  spec->having = slot;
  reduction->spec = spec;
  reduction->final_filter = slot;
  node.attrs = LambStage{HighRows{0}, reduction};
  bound = frame.Instantiate(node);
  ASSERT_TRUE(bound);
  EXPECT_EQ(bound->Reduction()->final_filter->AsConstantValue().GetValue(),
            Value(7));
  EXPECT_EQ(node.Reduction()->final_filter, slot);
  EXPECT_EQ(node.ReduceSpec()->having, slot);
  EXPECT_EQ(bound->ReduceSpec()->having->AsConstantValue().GetValue(),
            Value(7));
  EXPECT_FALSE(bound->ContainsParameterSlots());
}

TEST(HighProgramTest, SelectionPromotionCountsAllWorkersOfOneActivation) {
  const ScopedEnvVar sync_jit("TINYLAMB_JIT_SYNC", "1");
  const Schema schema("t", {Column("k", ValueType::kInt64)});
  const auto predicate =
      BinaryExpressionExp(ColumnValueExp("t.k"), BinaryOperation::kLessThan,
                          ConstantValueExp(Value(42)));
  const auto stage = LambFilterStage::Match(predicate, schema);
  ASSERT_TRUE(stage);
  const FilterOp::Estimate estimate{{2, 7}, SIZE_MAX, 0};
  FilterOp root(predicate, schema, stage, estimate);
  EXPECT_FALSE(root.ObservedRows());
  auto a = root.CloneForWorker();
  auto b = root.CloneForWorker();
  FilterOp next(predicate, schema, stage, estimate);
  PipelineContext ctx(nullptr, QueryMemoryGrant{});
  const size_t threshold = JitDefaultThresholdRows();
  if (threshold < 2 || threshold > 1000000)
    GTEST_SKIP() << "nonstandard promotion threshold";
  const size_t count = (threshold + 1) / 2;
  DataChunk batch;
  batch.Reset(schema, count);
  for (size_t i = 0; i < count; ++i) batch.Append(Row({Value(int64_t(i))}));

  auto run = [&](PipelineOperator& op) {
    auto copy = batch;
    bool exhausted = false, handled = false;
    ASSERT_SUCCESS(
        ProcessInPlaceSelectionChunk(op, &ctx, &copy, &exhausted, &handled));
    if (StageEvalEnabled()) {
      ASSERT_TRUE(handled);
    }
    if (!handled) {
      DataChunk output;
      ASSERT_SUCCESS(TestProcessChunk(op, &ctx, copy, &output, &exhausted));
      copy = std::move(output);
    }
    EXPECT_EQ(copy.Size(), std::min(count, size_t{42}));
  };
  (void)jit_detail::JitCacheRegistry::Global().Reclaim(SIZE_MAX);
  run(*a);
  EXPECT_EQ(ctx.lamb_select_jit_batches.load(), 0U);
  run(*b);
  const auto calls =
      JitInt64Kernels::Available() && StageEvalEnabled() ? 1U : 0U;
  EXPECT_EQ(ctx.lamb_select_jit_batches.load(), calls);
  EXPECT_FALSE(next.ObservedRows());
  const auto observed = root.ObservedRows();
  ASSERT_TRUE(observed);
  EXPECT_EQ(observed->estimate.origin, estimate.origin);
  EXPECT_EQ(observed->estimate.output, 0U);
  EXPECT_EQ(observed->input, count * 2);
  EXPECT_EQ(observed->output, std::min(count, size_t{42}) * 2);
  EXPECT_EQ(root.DirectJitBatches(), calls);
  EXPECT_EQ(next.DirectJitBatches(), 0U);
  a->OnInputDrained();
  ASSERT_TRUE(root.ObservedRows());
  EXPECT_FALSE(root.ObservedRows()->complete);
  std::ostringstream partial;
  root.DumpExplain(partial, 0);
  EXPECT_EQ(partial.str().find("rows_delta="), std::string::npos);

  root.OnInputDrained();
  EXPECT_TRUE(static_cast<FilterOp&>(*b).ObservedRows()->complete);
  std::ostringstream complete;
  root.DumpExplain(complete, 0);
  EXPECT_NE(complete.str().find("input_rows_delta=-" +
                                std::to_string(SIZE_MAX - count * 2)),
            std::string::npos);
  EXPECT_NE(complete.str().find("output_rows_delta=" +
                                std::to_string(observed->output)),
            std::string::npos);
  if (calls)
    EXPECT_NE(complete.str().find("lamb_select_jit_batches=1"),
              std::string::npos);
  // Evict the shared JIT cache so R4b cache-hit promotion does not mask the
  // check that a separate activation keeps its own cold warmup counter.
  (void)jit_detail::JitCacheRegistry::Global().Reclaim(SIZE_MAX);
  run(next);
  ASSERT_TRUE(next.ObservedRows());
  EXPECT_EQ(next.ObservedRows()->input, count);
  EXPECT_FALSE(next.ObservedRows()->complete);
  EXPECT_EQ(root.ObservedRows()->input, count * 2);
  EXPECT_EQ(ctx.lamb_select_jit_batches.load(), calls);
}

TEST(HighProgramTest, FusionRequiresCompleteComputedAndDirectOutputCoverage) {
  const Schema schema(
      "t", {Column("k", ValueType::kInt64), Column("s", ValueType::kVarChar)});
  auto source = std::make_shared<ValuesPlan>(
      schema, std::vector<Row>{Row({Value(2), Value("str")})});
  auto key = ColumnValueExp("t.k");
  auto zero = ConstantValueExp(Value(0));
  Plan filter = std::make_shared<SelectionPlan>(
      source, BinaryExpressionExp(key, BinaryOperation::kGreaterThan, zero),
      source->GetStats());
  std::vector<NamedExpression> columns{
      {"a", BinaryExpressionExp(key, BinaryOperation::kSubtract, zero)},
      {"s", ColumnValueExp("t.s")},
      {"b", BinaryExpressionExp(key, BinaryOperation::kMultiply, key)}};

  auto high = ImportHigh(std::make_shared<ProjectionPlan>(filter, columns));
  ASSERT_SUCCESS(high.GetStatus());
  auto code = high.Instructions();
  auto stage = code.back().ProjectionStage();
  ASSERT_TRUE(stage && stage->HasFusedFilter());
  ASSERT_EQ(stage->OutputCount(), 2U);
  EXPECT_EQ(stage->OutputSlot(1), 2U);

  HighProgram::Tail broken(code.begin(), code.end());
  auto missing = std::make_shared<LambProjectionStage>(*stage);
  missing->items.pop_back();
  broken.back().Stage()->attrs = missing;
  EXPECT_FALSE(VerifyLamb(broken, high.Output()).ok());

  columns.emplace_back("constant", zero);
  auto with_constant =
      ImportHigh(std::make_shared<ProjectionPlan>(filter, columns));
  ASSERT_SUCCESS(with_constant.GetStatus());
  auto fused = with_constant.Instructions().back().ProjectionStage();
  ASSERT_TRUE(fused && fused->HasFusedFilter());
  ASSERT_EQ(fused->OutputCount(), 3U);
  EXPECT_EQ(fused->OutputSlot(2), 3U);
  ASSERT_EQ(fused->items.size(), 1U);
  // Structural 0 literal is emitted as kImm and shared between "a = k - 0" and
  // "constant = 0".
  ASSERT_EQ(fused->items[0].program.outputs.size(), 3U);
  EXPECT_EQ(
      fused->items[0].program.code[fused->items[0].program.outputs.back()].kind,
      LambScalar::Kind::kImm);

  Value unsigned_literal(1);
  unsigned_literal.SetUnsigned();
  columns.emplace_back("unsigned", ConstantValueExp(unsigned_literal));
  auto partial = ImportHigh(std::make_shared<ProjectionPlan>(filter, columns));
  ASSERT_SUCCESS(partial.GetStatus());
  auto subset = partial.Instructions().back().ProjectionStage();
  ASSERT_TRUE(subset);
  EXPECT_FALSE(subset->HasFusedFilter());
}

TEST(HighProgramTest, TypedNullOutputsNeedNoRowOrLiteralBindings) {
  const Schema schema("t", {Column("n", ValueType::kInt64)});
  DataChunk input(schema);
  input.Append(Row({Value(7)}));
  input.Append(Row({Value()}));
  input.SetSelection(std::array<uint32_t, 3>{1, 0, 1});
  using enum ValueType;
  for (const auto& [name, type] :
       std::vector<std::pair<std::string, ValueType>>{{"INT64", kInt64},
                                                      {"BOOL", kInt64},
                                                      {"BOOLEAN", kInt64},
                                                      {"DOUBLE", kDouble},
                                                      {"FLOAT64", kDouble},
                                                      {"DATE", kDate},
                                                      {"NUMERIC", kNumeric},
                                                      {"STRING", kVarChar},
                                                      {"VARCHAR", kVarChar},
                                                      {"BYTES", kBytes}}) {
    SCOPED_TRACE(name);
    for (bool safe : {false, true}) {
      auto expr = CastExpressionExp(ConstantValueExp(Value()), name, safe);
      LambProjectionStage::Bound bound{};
      auto item = LambProjectionStage::Match(0, expr, schema, &bound.literals);
      ASSERT_TRUE(item);
      bound.stage = *item;
      ASSERT_EQ(item->program.code.size(), 1U);
      EXPECT_EQ(item->program.code.front().kind, LambScalar::Kind::kNull);
      EXPECT_EQ(item->program.code.front().type, type);
      EXPECT_TRUE(item->program.RequiredBindings().Accepts(nullptr, nullptr));
      EXPECT_TRUE(bound.literals.words.empty());
      EXPECT_EQ(item->program.NeedsArena(), type == kNumeric);
      for (bool native : {false, true}) {
        if (native) {
          if (!JitInt64Kernels::Available()) break;
          bound.kernel = JitInt64Kernels::CompileStage(item->program);
          ASSERT_TRUE(bound.kernel);
        }
        bool attempted = false;

        ASSIGN_OR_ASSERT_FAIL(ColumnVector, out,
                              TestEvalBound(bound, input, schema, &attempted));

        EXPECT_EQ(attempted, native);
        EXPECT_EQ(out.Type(), type);
        ASSERT_EQ(out.Size(), input.Size());
        for (size_t i = 0; i < input.Size(); ++i) {
          ASSIGN_OR_ASSERT_FAIL(Value, expected,
                                expr->TryEvaluate(input.RowAt(i), schema));
          EXPECT_TRUE(expected.IsNull());
          EXPECT_TRUE(out.ValueAt(i).IsNull());
        }
      }
    }
  }
  auto param = std::make_shared<ParameterSlot>(0, Value());
  EXPECT_FALSE(
      LambProjectionStage::Match(0, CastExpressionExp(param, "INT64"), schema));
  for (auto target : {"JSON", "INTERVAL", "DATETIME", "VECTOR"})
    EXPECT_FALSE(LambProjectionStage::Match(
        0, CastExpressionExp(ConstantValueExp(Value()), target), schema))
        << target;
}

TEST(HighProgramTest, TypedNullRootsShareByTypeAndPreserveRowDomain) {
  auto null = [](std::string type) {
    return CastExpressionExp(ConstantValueExp(Value()), std::move(type));
  };
  std::vector<NamedExpression> outputs{
      {"n", null("INT64")},
      {"again", null("INT64")},
      {"bytes", FunctionCallExp("byte_length", {null("BYTES")})},
      {"date", null("DATE")},
      {"x", null("DOUBLE")}};
  auto source = Input("t");
  auto plan = std::make_shared<ProjectionPlan>(source, outputs);
  auto high = ImportHigh(plan);
  ASSERT_SUCCESS(high.GetStatus());
  auto stage = high.Instructions().back().ProjectionStage();
  ASSERT_TRUE(stage);
  ASSERT_EQ(stage->items.size(), 1U);
  const auto& graph = stage->items.front().program;
  EXPECT_EQ(graph.outputs, (std::vector<uint32_t>{0, 0, 2, 3, 4}));
  EXPECT_TRUE(graph.RequiredBindings().Accepts(nullptr, nullptr));
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create("high_null_" + RandomString()));
  auto ctx = db->BeginReadOnlyContext();

  ASSIGN_OR_ASSERT_FAIL(Executor, exec,
                        PipelineLowering::LowerToExecutor(plan, ctx));
  DataChunk out;
  size_t rows = 0;
  while (exec->NextBatch(&out, 2)) {
    ASSERT_EQ(out.ColumnCount(), outputs.size());
    for (size_t i = 0; i < out.Size(); ++i)
      for (size_t j = 0; j < outputs.size(); ++j)
        EXPECT_TRUE(out.ColumnAt(j).ValueAt(i).IsNull());
    rows += out.Size();
  }

  ASSERT_SUCCESS(exec->GetStatus());
  EXPECT_EQ(rows, 3U);
}

TEST(HighProgramTest, FixedLiteralOutputsRebindIndependentlyWithoutRowInputs) {
  const Schema schema("t", {Column("x", ValueType::kInt64)});
  DataChunk input(schema);
  input.Append(Row({Value()}));
  input.Append(Row({Value(9)}));
  input.SetSelection(std::array<uint32_t, 3>{1, 0, 1});

  for (const auto& constant :
       {Value(-7), Value(-0.0), Value::DateFromDays(-1)}) {
    LambProjectionStage::Bound binding{};
    auto item = LambProjectionStage::Match(0, ConstantValueExp(constant),
                                           schema, &binding.literals);
    ASSERT_TRUE(item);
    EXPECT_TRUE(item->inputs.empty());
    binding.stage = *item;
    for (bool native : {false, true}) {
      if (native) {
        if (!JitInt64Kernels::Available()) break;
        binding.kernel = JitInt64Kernels::CompileStage(item->program);
        ASSERT_TRUE(binding.kernel);
      }
      bool attempted = false;
      ASSIGN_OR_ASSERT_FAIL(ColumnVector, output,
                            TestEvalBound(binding, input, schema, &attempted));
      ASSERT_EQ(output.Size(), 3U);
      EXPECT_EQ(attempted, native);
      for (size_t i = 0; i < output.Size(); ++i) {
        EXPECT_EQ(output.ValueAt(i).type, constant.type);
        EXPECT_EQ(output.ValueAt(i), constant);
        if (constant.type == ValueType::kDouble)
          EXPECT_TRUE(std::signbit(output.ValueAt(i).AsDouble()));
      }
    }
  }

  LambProjectionStage::Bound a{}, b{};
  const auto lit17 = ConstantValueExp(Value(17));
  auto first = LambProjectionStage::Match(0, lit17, schema, &a.literals);
  auto last = LambProjectionStage::Match(1, lit17, schema, &b.literals);
  ASSERT_TRUE(first && last);
  a.stage = *first;
  b.stage = *last;
  const LambProjectionStage::Bound* bindings[] = {&a, &b};
  const auto shared = LambProjectionStage::Merge(bindings);
  ASSERT_TRUE(shared);
  EXPECT_EQ(shared->stage.program.outputs, (std::vector<uint32_t>{0, 0}));
  const auto dag =
      LambProjectionStage::Merge(bindings, /*share_equal_literals=*/false);
  ASSERT_TRUE(dag);
  const auto& program = dag->stage.program;
  ASSERT_EQ(program.outputs, (std::vector<uint32_t>{0, 1}));
  if (!JitInt64Kernels::Available()) return;
  auto kernel = JitInt64Kernels::CompileStage(program);
  ASSERT_TRUE(kernel);
  int64_t words[] = {1, 2}, left[3]{}, right[3]{};
  uint64_t nl[1]{}, nr[1]{};
  const LambScalar::Output out[] = {{nullptr, words, left, nl},
                                    {nullptr, words, right, nr}};
  for (int64_t n : {1, 4}) {
    words[0] = n;
    ASSERT_EQ(kernel->RunStage(out, input.Selection().data(), 3), 3U);
    for (size_t i = 0; i < 3; ++i) {
      EXPECT_EQ(left[i], n);
      EXPECT_EQ(right[i], 2);
      EXPECT_FALSE((((nl[0] | nr[0]) >> i) & 1U) != 0);
    }
  }
}

TEST(HighProgramTest, SliceLiteralResultsOutliveReboundFrames) {
  const Schema schema("t", {Column("x", ValueType::kInt64)});
  DataChunk input(schema);
  input.Append(Row({Value(5)}));
  input.SetSelection(std::array<uint32_t, 2>{0, 0});
  for (bool bytes : {false, true}) {
    for (bool native : {false, true}) {
      if (native && !JitInt64Kernels::Available()) continue;
      LambProjectionStage::Bound binding{};
      std::vector<ColumnVector> results;
      for (const auto& text :
           {std::string("first\0payload", 13), std::string()}) {
        const auto value =
            bytes ? Value::Bytes(text) : Value(std::string(text));
        auto item = LambProjectionStage::Match(0, ConstantValueExp(value),
                                               schema, &binding.literals);
        ASSERT_TRUE(item);
        ASSERT_TRUE(item->program.NeedsArena());
        if (results.empty()) {
          binding.stage = *item;
          if (native) {
            binding.kernel = JitInt64Kernels::CompileStage(item->program);
            ASSERT_TRUE(binding.kernel);
          }
        }
        bool attempted = false;
        ASSIGN_OR_ASSERT_FAIL(
            ColumnVector, output,
            TestEvalBound(binding, input, schema, &attempted));
        EXPECT_EQ(attempted, native);
        ASSERT_EQ(output.Size(), 2U);
        results.push_back(std::move(output));
        binding.literals = {};
      }

      const std::string first("first\0payload", 13);
      for (size_t i = 0; i < 2; ++i) {
        EXPECT_EQ(results[0].ValueAt(i),
                  bytes ? Value::Bytes(first) : Value(std::string(first)));
        EXPECT_EQ(results[1].ValueAt(i), bytes ? Value::Bytes("") : Value(""));
      }
    }
  }
}

TEST(HighProgramTest, FusedSelectionProjectsOnlyPassingLogicalRows) {
  if (JitDefaultThresholdRows() > 1000000) GTEST_SKIP();
  const ScopedEnvVar sync_jit("TINYLAMB_JIT_SYNC", "1");
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create("pair_" + RandomString()));
  const ScopeExit cleanup([&] { db->DeleteAll(); });
  auto tx = db->BeginReadOnlyContext();
  const Schema schema(
      "t", {Column("k", ValueType::kInt64), Column("x", ValueType::kInt64)});
  auto source = std::make_shared<ValuesPlan>(
      schema, std::vector<Row>{Row({Value(1), Value(9)})});
  Plan selected = std::make_shared<SelectionPlan>(
      source,
      BinaryExpressionExp(ColumnValueExp("t.k"), BinaryOperation::kGreaterThan,
                          ConstantValueExp(Value(0))),
      source->GetStats());
  Plan plan = std::make_shared<ProjectionPlan>(
      selected, std::vector<NamedExpression>{
                    {"v", BinaryExpressionExp(ColumnValueExp("t.x"),
                                              BinaryOperation::kMultiply,
                                              ConstantValueExp(Value(2)))}});
  std::optional<HighQuery> retained;
  ASSIGN_OR_ASSERT_FAIL(PipelineGraph, graph,
                        PipelineLowering::Lower(plan, tx, {}, &retained));
  ASSERT_TRUE(retained);
  const auto view = retained->program.Instructions();
  auto stage = view.back().ProjectionStage();
  ASSERT_TRUE(stage && stage->HasFusedFilter());
  HighProgram::Tail broken(view.begin(), view.end());
  auto invalid = std::make_shared<LambProjectionStage>(*stage);
  invalid->stage_program.domains.push_back({});
  broken.back().Stage()->attrs = invalid;
  EXPECT_FALSE(VerifyLamb(broken, retained->program.Output()).ok());

  ASSERT_FALSE(graph.stages.empty());
  auto& ops = graph.stages.front().operators;
  ASSERT_EQ(ops.size(), 2U);
  PipelineContext ctx(nullptr, QueryMemoryGrant{});
  DataChunk scratch;
  bool exhausted = false;
  DataChunk warm(schema);
  for (size_t i = 0; i < 1024; ++i) warm.Append(Row({Value(1), Value(4)}));
  for (size_t i = 0; i < JitDefaultThresholdRows(); i += warm.Size()) {
    auto batch = warm;
    ASSERT_SUCCESS(
        TestApplyOperatorChain(&ctx, ops, &batch, &scratch, &exhausted));
    ASSERT_EQ(batch.Size(), warm.Size());
  }
  auto calls = ctx.lamb_fused_jit_batches.load();
  DataChunk input(schema);
  input.Append(Row({Value(-1), Value(INT64_MAX)}));
  input.Append(Row({Value(2), Value(9)}));
  input.Append(Row({Value(4), Value()}));
  input.Append(Row({Value(), Value(INT64_MAX)}));
  input.SetPositionAt(1, RowPosition{12, 7});
  input.SetSelection(std::array<uint32_t, 5>{2, 0, 1, 3, 1});

  ASSERT_SUCCESS(
      TestApplyOperatorChain(&ctx, ops, &input, &scratch, &exhausted));

  ASSERT_EQ(input.Size(), 3U);
  EXPECT_TRUE(input.RowAt(0)[0].IsNull());
  for (size_t i : {1U, 2U}) {
    EXPECT_EQ(input.RowAt(i)[0], Value(18));
    EXPECT_EQ(input.PositionAt(i), RowPosition(12, 7));
  }
  if (StageEvalEnabled() && JitInt64Kernels::Available()) ++calls;
  EXPECT_EQ(ctx.lamb_fused_jit_batches.load(), calls);
  DataChunk overflow(schema);
  overflow.Append(Row({Value(1), Value(3)}));
  overflow.Append(Row({Value(1), Value(INT64_MAX)}));
  EXPECT_NE(TestApplyOperatorChain(&ctx, ops, &overflow, &scratch, &exhausted),
            Status::kSuccess);
  EXPECT_EQ(ctx.lamb_fused_jit_batches.load(), calls);
}

TEST(HighProgramTest, FilterProjectResumesAtPullBoundariesAndStopsOnce) {
  if (JitDefaultThresholdRows() > 1000000) GTEST_SKIP();
  const ScopedEnvVar sync_jit("TINYLAMB_JIT_SYNC", "1");
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create("pull_pair_" + RandomString()));
  const ScopeExit cleanup([&] { db->DeleteAll(); });
  const bool jit = JitInt64Kernels::Available() && StageEvalEnabled();
  const size_t warm =
      (JitDefaultThresholdRows() / kDefaultVectorSize + 1) * kDefaultVectorSize;
  for (bool overflow : {false, true}) {
    auto tx = db->BeginReadOnlyContext();
    std::vector<Row> rows(warm, Row({Value(1)}));
    for (int64_t x : std::array<int64_t, 7>{INT64_MIN, 0, 2, 3, 4, 5,
                                            overflow ? INT64_MAX : 6})
      rows.emplace_back(Row({Value(x)}));
    auto source = std::make_shared<ValuesPlan>(
        Schema("t", {Column("k", ValueType::kInt64)}), std::move(rows));
    Plan selected = std::make_shared<SelectionPlan>(
        source,
        BinaryExpressionExp(ColumnValueExp("t.k"),
                            BinaryOperation::kGreaterThan,
                            ConstantValueExp(Value(0))),
        source->GetStats());
    Plan plan = std::make_shared<ProjectionPlan>(
        selected, std::vector<NamedExpression>{
                      {"v", BinaryExpressionExp(ColumnValueExp("t.k"),
                                                BinaryOperation::kMultiply,
                                                ConstantValueExp(Value(2)))}});
    ASSIGN_OR_ASSERT_FAIL(PipelineGraph, graph,
                          PipelineLowering::Lower(plan, tx));
    PipelineExecutor exec(&tx, std::move(graph));
    DataChunk out;
    for (size_t i = 0; i < warm; i += kDefaultVectorSize)
      ASSERT_EQ(exec.NextBatch(&out, kDefaultVectorSize), kDefaultVectorSize);
    const auto before = exec.Metrics().lamb_fused_jit_batches;

    // An entirely rejected batch must not look like EOF. Small (<64-row)
    // dense pulls execute in Tier C0 rather than SIMD LLVM, so they must not
    // inflate lamb_fused_jit_batches beyond the warmed full-batch count.
    if (jit) EXPECT_GT(before, 0U);
    ASSERT_EQ(exec.NextBatch(&out, 2), 2U);
    EXPECT_EQ(out.RowAt(0)[0], Value(4));
    EXPECT_EQ(out.RowAt(1)[0], Value(6));
    ASSERT_EQ(exec.NextBatch(&out, 1), 1U);
    EXPECT_EQ(out.RowAt(0)[0], Value(8));
    ASSERT_SUCCESS(exec.GetStatus());
    EXPECT_EQ(exec.Metrics().lamb_fused_jit_batches, before);

    // Overflow must discard the passing prefix when the pair falls back.
    if (!overflow) {
      ASSERT_EQ(exec.NextBatch(&out, 2), 2U);
      EXPECT_EQ(out.RowAt(0)[0], Value(10));
      EXPECT_EQ(out.RowAt(1)[0], Value(12));
    }
    EXPECT_EQ(exec.NextBatch(&out, 2), 0U);
    EXPECT_TRUE(out.Empty());
    const auto status = exec.GetStatus();
    EXPECT_EQ(status.ok(), !overflow);
    if (overflow) {
      EXPECT_EQ(status.GetCode(), StatusCode::kIsInfinity);
    }
    EXPECT_EQ(exec.NextBatch(&out, 1), 0U);
    EXPECT_TRUE(out.Empty());
    EXPECT_EQ(exec.GetStatus().GetCode(), status.GetCode());
    EXPECT_EQ(exec.Metrics().lamb_fused_jit_batches, before);
    ASSERT_SUCCESS(tx.PreCommit());
  }
}

TEST(HighProgramTest, SharedDecimalIntermediatesStayInsideOneLane) {
  const ScopedEnvVar sync_jit("TINYLAMB_JIT_SYNC", "1");
  const ScopedEnvVar eager_jit("TINYLAMB_JIT_THRESHOLD_ROWS", "1");
  if (!StageEvalEnabled()) GTEST_SKIP();
  using enum BinaryOperation;
  const Schema schema("t", {Column("n", ValueType::kNumeric)});
  const auto n = ColumnValueExp("t.n");
  const auto sum = BinaryExpressionExp(n, kAdd, n);
  const auto integer = CastExpressionExp(sum, "INT64");
  const auto ratio = BinaryExpressionExp(sum, kDivide, n);
  std::vector<NamedExpression> outputs{
      {"rounded", integer},
      {"ratio", CastExpressionExp(ratio, "DOUBLE")},
      {"same", integer}};
  const Row first({Value::Numeric(Numeric128::FromInt64(-7, 2))});
  auto high = ImportHigh(std::make_shared<ProjectionPlan>(
      std::make_shared<ValuesPlan>(schema, std::vector<Row>{first}), outputs));
  ASSERT_SUCCESS(high.GetStatus());
  const auto stage = high.Instructions().back().ProjectionStage();
  ASSERT_TRUE(stage);
  ASSERT_EQ(stage->items.size(), 1U);
  const auto& graph = stage->items.front().program;
  ASSERT_EQ(graph.outputs, (std::vector<uint32_t>{2, 4, 2}));
  EXPECT_TRUE(graph.NeedsArena());
  EXPECT_FALSE(graph.BorrowsOutput());
  auto mixed = graph;
  mixed.outputs[0] = 1;
  ASSERT_TRUE(mixed.Valid());
  EXPECT_TRUE(mixed.BorrowsOutput());

  DataChunk input(schema), bad(schema);
  input.Append(first);
  input.Append(Row({Value()}));
  input.Append(Row({Value::Numeric(Numeric128::FromInt64(11))}));
  input.SetSelection(std::array<uint32_t, 4>{2, 0, 1, 2});
  ASSIGN_OR_ASSERT_FAIL(Numeric128, huge,
                        Numeric128::Parse("10000000000000000000"));
  bad.Append(Row({Value::Numeric(Numeric128::Zero())}));
  bad.Append(Row({Value::Numeric(huge)}));
  auto error = integer->TryEvaluate(bad.RowAt(1), schema);
  ASSERT_FALSE(error.HasValue());
  ProjectOp project(outputs, schema, stage);
  PipelineContext ctx(nullptr, QueryMemoryGrant{});
  bool exhausted = false;
  for (auto* context : std::array<PipelineContext*, 2>{nullptr, &ctx}) {
    DataChunk result;
    ASSERT_SUCCESS(
        TestProcessChunk(project, context, input, &result, &exhausted));
    ASSERT_EQ(result.Size(), input.Size());
    for (size_t i = 0; i < input.Size(); ++i)
      for (size_t j = 0; j < outputs.size(); ++j) {
        ASSIGN_OR_ASSERT_FAIL(
            Value, expected,
            outputs[j].expression->TryEvaluate(input.RowAt(i), schema));
        EXPECT_EQ(result.RowAt(i)[j], expected);
      }
    const auto status =
        TestProcessChunk(project, context, bad, &result, &exhausted);
    EXPECT_EQ(status.GetCode(), error.GetStatus().GetCode());
    EXPECT_EQ(status.GetMessage(), error.GetStatus().GetMessage());
    EXPECT_TRUE(result.Empty());
  }
  if (JitInt64Kernels::Available()) {
    EXPECT_GT(ctx.lamb_project_jit_batches.load(), 0U);
  }
}

TEST(HighProgramTest, EarlierDecimalRootsSurviveLaterLanesAndFixedOutputs) {
  TestTileBindPool tile_bind_pool;
  const Schema schema("t", {Column("n", ValueType::kNumeric)});
  const auto n = ColumnValueExp("t.n");
  const auto sum = BinaryExpressionExp(n, BinaryOperation::kAdd, n);
  const auto masked = FunctionCallExp("nullif", {sum, n});
  const auto fixed = CastExpressionExp(sum, "INT64", true);
  std::array<LambProjectionStage::Bound, 3> children{};
  std::vector<const LambProjectionStage::Bound*> maps;
  for (const auto& expr : {sum, masked, fixed}) {
    auto& bound = children[maps.size()];
    auto item =
        LambProjectionStage::Match(maps.size(), expr, schema, &bound.literals);
    ASSERT_TRUE(item);
    bound.stage = *item;
    maps.push_back(&bound);
  }
  const auto dag = LambProjectionStage::Merge(maps);
  ASSERT_TRUE(dag);
  const auto& graph = dag->stage.program;
  EXPECT_EQ(graph.outputs, (std::vector<uint32_t>{1, 2, 3}));
  ASSERT_TRUE(graph.BorrowsOutput());
  ASSERT_EQ(graph.code.back().type, ValueType::kInt64);

  DataChunk input(schema);
  ASSIGN_OR_ASSERT_FAIL(Numeric128, large,
                        Numeric128::Parse("12345678901234567890.1200"));
  input.Append(Row({Value::Numeric(large)}));
  input.Append(Row({Value::Numeric(Numeric128::Zero(3))}));
  input.Append(Row({Value()}));
  input.Append(Row({Value::Numeric(Numeric128::FromInt64(-17, 4))}));
  input.SetSelection(std::array<uint32_t, 5>{3, 0, 2, 0, 1});
  std::vector<LambScalar::Input> views;
  ASSERT_TRUE(tile_bind_pool.Bind(input, dag->stage, views));
  std::array<std::array<int64_t, 5>, 3> bits{};
  std::array<std::array<uint64_t, 1>, 3> nulls{};
  std::array<LambScalar::Output, 3> results{};
  for (size_t i = 0; i < results.size(); ++i)
    results[i] = {views.data(), nullptr, bits[i].data(), nulls[i].data()};

  EXPECT_EQ(TestInterpretNumericRoots(input, *dag, results).GetCode(),
            StatusCode::kInvalidArgument);
  QueryMemoryCoordinator coord(nullptr);
  ASSIGN_OR_ASSERT_FAIL(QueryMemoryGrant, small, coord.AcquireGrant(1));
  LambStageArena tight(&small);
  EXPECT_EQ(TestInterpretNumericRoots(input, *dag, results, &tight).GetCode(),
            StatusCode::kMemoryLimitExceeded);
  for (bool native : {false, true}) {
    if (native && !JitInt64Kernels::Available()) continue;
    LambStageArena arena;
    bits = {};
    nulls = {};
    if (native) {
      const auto kernel = JitInt64Kernels::CompileStage(graph);
      ASSERT_TRUE(kernel);
      ASSERT_EQ(
          kernel->RunStage(results, input.Selection().data(), input.Size(),
                           nullptr, nullptr, nullptr, &arena),
          input.Size());
    } else {
      ASSERT_SUCCESS(TestInterpretNumericRoots(input, *dag, results, &arena));
    }
    ASSERT_SUCCESS(arena.GetStatus());
    std::vector<ColumnVector> cols;
    for (size_t j = 0; j < results.size(); ++j)
      cols.push_back(StageResult(graph.code[graph.outputs[j]].type,
                                 bits[j].data(), nulls[j].data(),
                                 input.Size()));
    arena.Reset();
    size_t col = 0;
    for (const auto& expr : {sum, masked, fixed}) {
      for (size_t lane = 0; lane < input.Size(); ++lane) {
        ASSIGN_OR_ASSERT_FAIL(Value, expected,
                              expr->TryEvaluate(input.RowAt(lane), schema));
        auto value = cols[col].ValueAt(lane);
        ASSERT_EQ(value, expected);
        if (expected.IsNumeric())
          EXPECT_EQ(value.AsNumeric().Scale(), expected.AsNumeric().Scale());
      }
      ++col;
    }
  }
}

TEST(HighProgramTest, DecimalDagRebasesTextAndDecimalBodiesIndependently) {
  const Schema schema("t", {Column("n", ValueType::kNumeric)});
  auto bind = [&](size_t slot, int64_t number, std::string text) {
    LambProjectionStage::Bound item{};
    const auto decimal =
        ConstantValueExp(Value::Numeric(Numeric128::FromInt64(number)));
    const auto parsed =
        CastExpressionExp(ConstantValueExp(Value(std::move(text))), "NUMERIC");
    const auto sum =
        BinaryExpressionExp(decimal, BinaryOperation::kAdd, parsed);
    auto stage = LambProjectionStage::Match(
        slot, CastExpressionExp(sum, "INT64"), schema, &item.literals);
    if (stage) item.stage = *stage;
    return item;
  };
  auto a = bind(0, -10, "1.5"), b = bind(1, 20, "00000000002.25");
  const LambProjectionStage::Bound* items[]{&a, &b};
  auto first = LambProjectionStage::Merge(items);
  ASSERT_TRUE(first);
  a = bind(0, 5, "000000003.75");
  b = bind(1, -17, "4");
  auto next = LambProjectionStage::Merge(items);
  ASSERT_TRUE(next);
  ASSERT_EQ(first->stage.program, next->stage.program);
  LambProjectionStage::Bound broken{b.stage, b.literals, {}};
  const LambProjectionStage::Bound* malformed[]{&a, &broken};
  broken.literals.words[0] = 2;
  EXPECT_FALSE(LambProjectionStage::Merge(malformed));
  broken.literals = b.literals;
  broken.literals.words.back() = Numeric128::kMaxScale + 1;
  EXPECT_FALSE(LambProjectionStage::Merge(malformed));
  broken.literals = b.literals;
  broken.literals.words.pop_back();
  EXPECT_FALSE(LambProjectionStage::Merge(malformed));

  DataChunk input(schema);
  input.Append(Row({Value()}));
  input.Append(Row({Value()}));
  const auto kernel = JitInt64Kernels::CompileStage(first->stage.program);
  if (JitInt64Kernels::Available()) {
    ASSERT_TRUE(kernel);
    ASSERT_TRUE(kernel->WarmStageVariantForTest(/*variant=*/1));
  }
  for (const auto* dag : {&*first, &*next}) {
    const std::array<int64_t, 2> expected =
        dag == &*first ? std::array<int64_t, 2>{-9, 22}
                       : std::array<int64_t, 2>{9, -13};
    std::array<std::array<int64_t, 2>, 2> values{};
    std::array<std::array<uint64_t, 1>, 2> nulls{};
    std::array<LambScalar::Output, 2> results{};
    for (size_t i = 0; i < 2; ++i)
      results[i] = {nullptr, dag->literals.data(), values[i].data(),
                    nulls[i].data()};
    ASSERT_SUCCESS(TestInterpretNumericRoots(input, *dag, results));
    for (size_t i = 0; i < 2; ++i)
      EXPECT_EQ(values[i], (std::array<int64_t, 2>{expected[i], expected[i]}));
    if (!kernel) continue;
    EXPECT_EQ(kernel->RunStage(results, nullptr, 2), UINT64_MAX);
    QueryMemoryCoordinator coord(nullptr);
    ASSIGN_OR_ASSERT_FAIL(QueryMemoryGrant, grant, coord.AcquireGrant(1));
    LambStageArena tight(&grant);
    EXPECT_EQ(kernel->RunStage(results, nullptr, 2, nullptr, nullptr, nullptr,
                               &tight),
              UINT64_MAX);
    EXPECT_EQ(tight.GetStatus().GetCode(), StatusCode::kMemoryLimitExceeded);
    EXPECT_EQ(grant.UsedBytes(), 0U);
    values = {};
    LambStageArena arena;
    ASSERT_EQ(kernel->RunStage(results, nullptr, 2, nullptr, nullptr, nullptr,
                               &arena),
              2U);
    ASSERT_SUCCESS(arena.GetStatus());
    for (size_t i = 0; i < 2; ++i) {
      EXPECT_EQ(values[i], (std::array<int64_t, 2>{expected[i], expected[i]}));
      EXPECT_EQ(nulls[i], (std::array<uint64_t, 1>{0}));
    }
  }
}

TEST(HighProgramTest, SharedNumericRootsReplayInProjectionOrder) {
  const ScopedEnvVar sync_jit("TINYLAMB_JIT_SYNC", "1");
  const ScopedEnvVar eager_jit("TINYLAMB_JIT_THRESHOLD_ROWS", "1");
  if (!StageEvalEnabled()) GTEST_SKIP();
  using enum BinaryOperation;
  const Schema schema(
      "t", {Column("a", ValueType::kInt64), Column("b", ValueType::kInt64)});
  const auto a = ColumnValueExp("t.a"), b = ColumnValueExp("t.b");
  auto product = [&] { return BinaryExpressionExp(a, kMultiply, b); };
  std::vector<NamedExpression> outputs{
      {"ab", product()},
      {"a", a},
      {"plus",
       BinaryExpressionExp(product(), kAdd, ConstantValueExp(Value(1)))},
      {"ratio", BinaryExpressionExp(product(), kDivide, b)},
      {"copy", product()}};
  const auto high = ImportHigh(std::make_shared<ProjectionPlan>(
      std::make_shared<ValuesPlan>(schema,
                                   std::vector<Row>{Row({Value(2), Value(3)})}),
      outputs));
  ASSERT_SUCCESS(high.GetStatus());
  const auto stage = high.Instructions().back().ProjectionStage();
  ASSERT_TRUE(stage);
  ASSERT_EQ(stage->items.size(), 1U);
  EXPECT_EQ(stage->result_slots, (std::vector<size_t>{0, 2, 3, 4}));
  EXPECT_EQ(stage->items.front().program.outputs,
            (std::vector<uint32_t>{2, 4, 5, 2}));
  EXPECT_NE(high.Explain().find("dag_instructions=6"), std::string::npos);
  ProjectOp project(outputs, schema, stage);
  std::ostringstream explain;
  project.DumpExplain(explain, 0);
  EXPECT_NE(
      explain.str().find("lamb_scalar_dag outputs=4 inputs=2 instructions=6"),
      std::string::npos)
      << explain.str();
  EXPECT_NE(explain.str().find("ComputeScalar slots=1 uses=4"),
            std::string::npos);
  DataChunk input(schema), bad(schema);
  input.Append(Row({Value(2), Value(3)}));
  input.Append(Row({Value(), Value(7)}));
  input.Append(Row({Value(-4), Value(-2)}));
  input.SetSelection(std::array<uint32_t, 4>{2, 0, 1, 2});
  bad.Append(Row({Value(4), Value(0)}));
  bad.Append(Row({Value(INT64_MAX), Value(2)}));
  const auto expected =
      outputs.front().expression->TryEvaluate(bad.RowAt(1), schema);
  ASSERT_FALSE(expected.HasValue());
  PipelineContext ctx(nullptr, QueryMemoryGrant{});
  bool exhausted = false;
  for (auto* context : std::array<PipelineContext*, 2>{nullptr, &ctx}) {
    DataChunk result;
    ASSERT_SUCCESS(
        TestProcessChunk(project, context, input, &result, &exhausted));
    ASSERT_EQ(result.Size(), input.Size());
    for (size_t row = 0; row < input.Size(); ++row)
      for (size_t col = 0; col < outputs.size(); ++col) {
        ASSIGN_OR_ASSERT_FAIL(
            Value, value,
            outputs[col].expression->TryEvaluate(input.RowAt(row), schema));
        EXPECT_EQ(result.RowAt(row)[col], value) << row << " " << col;
      }

    const auto status =
        TestProcessChunk(project, context, bad, &result, &exhausted);
    EXPECT_EQ(status.GetCode(), expected.GetStatus().GetCode());
    EXPECT_EQ(status.GetMessage(), expected.GetStatus().GetMessage());
    EXPECT_TRUE(result.Empty());
  }
  if (JitInt64Kernels::Available())
    EXPECT_GT(ctx.lamb_project_jit_batches.load(), 0U);
}

TEST(HighProgramTest, SharedPredicatesKeepNullsAndEagerBooleanDomains) {
  const ScopedEnvVar sync_jit("TINYLAMB_JIT_SYNC", "1");
  const ScopedEnvVar eager_jit("TINYLAMB_JIT_THRESHOLD_ROWS", "1");
  if (!StageEvalEnabled()) GTEST_SKIP();
  using enum BinaryOperation;
  const Schema schema(
      "t", {Column("a", ValueType::kInt64), Column("b", ValueType::kInt64)});
  const auto a = ColumnValueExp("t.a"), b = ColumnValueExp("t.b");
  auto product = [&] { return BinaryExpressionExp(a, kMultiply, b); };
  auto greater = [&] {
    return BinaryExpressionExp(product(), kGreaterThan, a);
  };
  auto missing = [&] {
    return UnaryExpressionExp(product(), UnaryOperation::kIsNull);
  };
  std::vector<NamedExpression> outputs{
      {"product", product()},
      {"cmp", greater()},
      {"missing", missing()},
      {"xor", BinaryExpressionExp(greater(), kXor, missing())},
      {"distinct", BinaryExpressionExp(product(), kIsDistinctFrom, a)},
      {"rem", BinaryExpressionExp(product(), kModulo, b)},
      {"shift", BinaryExpressionExp(a, kShiftLeft, b)},
      {"again", greater()}};
  const auto source = std::make_shared<ValuesPlan>(
      schema, std::vector<Row>{Row({Value(1), Value(2)})});
  const auto high =
      ImportHigh(std::make_shared<ProjectionPlan>(source, outputs));
  ASSERT_SUCCESS(high.GetStatus());
  const auto stage = high.Instructions().back().ProjectionStage();
  ASSERT_TRUE(stage);
  ASSERT_EQ(stage->items.size(), 1U);
  const auto& graph = stage->items.front().program;
  EXPECT_EQ(graph.outputs, (std::vector<uint32_t>{2, 3, 4, 5, 6, 7, 8, 3}));
  EXPECT_EQ(graph.code.size(), 9U);
  auto guarded = graph;
  // Explicit-mask SSA permits kAnd/kOr in multi-root DAGs when both predicate
  // operands dominate their use edge (kRootMask dominates both refinements).
  guarded.code[5].op = kAnd;
  EXPECT_TRUE(guarded.Valid());
  guarded.code[5].op = kOr;
  EXPECT_TRUE(guarded.Valid());
  guarded.code[5].lhs = 2;
  EXPECT_FALSE(guarded.Valid());
  // A right operand under the opposite refinement mask fails dominance.
  auto masked = graph;
  masked.masks.assign(masked.code.size(), LambScalar::kRootMask);
  const auto m_id = static_cast<uint32_t>(masked.code.size());
  masked.code.push_back(
      LambScalar::Inst::MakeMask(LambScalar::MaskOp::kOrRight, 3));
  masked.masks.push_back(LambScalar::kRootMask);
  const auto rhs_id = static_cast<uint32_t>(masked.code.size());
  masked.code.push_back({LambScalar::Kind::kUnary,
                         2,
                         0,
                         {},
                         ValueType::kInt64,
                         UnaryOperation::kIsNull});
  masked.masks.push_back(m_id + 1);
  masked.code.push_back(
      {LambScalar::Kind::kBinary, 3, rhs_id, kAnd, ValueType::kInt64});
  masked.masks.push_back(LambScalar::kRootMask);
  masked.outputs.push_back(static_cast<uint32_t>(masked.code.size() - 1));
  EXPECT_FALSE(masked.Valid());
  masked.code.back().op = kOr;
  EXPECT_TRUE(masked.Valid());
  ProjectOp project(outputs, schema, stage);
  DataChunk input(schema), bad(schema);
  input.Append(Row({Value(3), Value(2)}));
  input.Append(Row({Value(), Value(2)}));
  input.Append(Row({Value(-1), Value(1)}));
  input.Append(Row({Value(3), Value()}));
  input.SetSelection(std::array<uint32_t, 5>{3, 0, 2, 1, 0});
  bad.Append(Row({Value(2), Value(0)}));
  bad.Append(Row({Value(INT64_MAX), Value(2)}));
  const auto expected =
      outputs[0].expression->TryEvaluate(bad.RowAt(1), schema);
  ASSERT_FALSE(expected.HasValue());
  PipelineContext ctx(nullptr, QueryMemoryGrant{});
  for (auto* context : std::array<PipelineContext*, 2>{nullptr, &ctx}) {
    DataChunk result;
    bool exhausted = false;
    ASSERT_SUCCESS(
        TestProcessChunk(project, context, input, &result, &exhausted));
    ASSERT_EQ(result.Size(), input.Size());
    for (size_t r = 0; r < input.Size(); ++r)
      for (size_t c = 0; c < outputs.size(); ++c) {
        ASSIGN_OR_ASSERT_FAIL(
            Value, value,
            outputs[c].expression->TryEvaluate(input.RowAt(r), schema));
        EXPECT_EQ(result.RowAt(r)[c], value) << r << " " << c;
      }
    const auto status =
        TestProcessChunk(project, context, bad, &result, &exhausted);
    EXPECT_EQ(status.GetCode(), expected.GetStatus().GetCode());
    EXPECT_EQ(status.GetMessage(), expected.GetStatus().GetMessage());
    EXPECT_TRUE(result.Empty());
  }
  if (JitInt64Kernels::Available())
    EXPECT_GT(ctx.lamb_project_jit_batches.load(), 0U);
}

TEST(HighProgramTest, SharedNumericCastsPreserveRecoveryAndUnaryIdentity) {
  const ScopedEnvVar sync_jit("TINYLAMB_JIT_SYNC", "1");
  const ScopedEnvVar eager_jit("TINYLAMB_JIT_THRESHOLD_ROWS", "1");
  if (!StageEvalEnabled()) GTEST_SKIP();
  const Schema schema("t", {Column("d", ValueType::kDouble)});
  auto cast = [](bool safe) {
    return CastExpressionExp(ColumnValueExp("t.d"), "INT64", safe);
  };
  std::vector<NamedExpression> outputs{
      {"safe", cast(true)},
      {"neg", UnaryExpressionExp(cast(true), UnaryOperation::kMinus)},
      {"bits", UnaryExpressionExp(cast(true), UnaryOperation::kBitwiseNot)},
      {"strict", cast(false)}};
  const auto high = ImportHigh(std::make_shared<ProjectionPlan>(
      std::make_shared<ValuesPlan>(schema, std::vector<Row>{Row({Value(2.5)})}),
      outputs));
  ASSERT_SUCCESS(high.GetStatus());
  const auto stage = high.Instructions().back().ProjectionStage();
  ASSERT_TRUE(stage);
  ASSERT_EQ(stage->items.size(), 1U);
  const auto& graph = stage->items.front().program;
  EXPECT_EQ(graph.outputs, (std::vector<uint32_t>{1, 2, 3, 4}));
  EXPECT_EQ(graph.code.size(), 5U);
  ProjectOp project(outputs, schema, stage);
  DataChunk input(schema), bad(schema);
  input.Append(Row({Value(-2.5)}));
  input.Append(Row({Value()}));
  input.SetSelection(std::array<uint32_t, 2>{0, 1});
  bad.Append(Row({Value(1e100)}));
  PipelineContext ctx(nullptr, QueryMemoryGrant{});
  bool exhausted = false;

  for (auto* context : std::array<PipelineContext*, 2>{nullptr, &ctx}) {
    DataChunk result;
    ASSERT_SUCCESS(
        TestProcessChunk(project, context, input, &result, &exhausted));
    ASSERT_EQ(result.Size(), input.Size());
    for (size_t row = 0; row < input.Size(); ++row)
      for (size_t col = 0; col < outputs.size(); ++col) {
        ASSIGN_OR_ASSERT_FAIL(
            Value, expected,
            outputs[col].expression->TryEvaluate(input.RowAt(row), schema));
        EXPECT_EQ(result.RowAt(row)[col], expected);
      }
    const auto expected =
        outputs.back().expression->TryEvaluate(bad.RowAt(0), schema);
    ASSERT_FALSE(expected.HasValue());
    EXPECT_EQ(
        TestProcessChunk(project, context, bad, &result, &exhausted).GetCode(),
        expected.GetStatus().GetCode());
    EXPECT_TRUE(result.Empty());
  }
  if (JitInt64Kernels::Available())
    EXPECT_GT(ctx.lamb_project_jit_batches.load(), 0U);
}

TEST(HighProgramTest, SharedBuiltinCallsKeepFunctionArityAndOperandOrder) {
  const ScopedEnvVar sync_jit("TINYLAMB_JIT_SYNC", "1");
  const ScopedEnvVar eager_jit("TINYLAMB_JIT_THRESHOLD_ROWS", "1");
  if (!StageEvalEnabled()) GTEST_SKIP();
  const Schema schema(
      "t", {Column("a", ValueType::kInt64), Column("b", ValueType::kInt64)});
  auto a = ColumnValueExp("t.a"), b = ColumnValueExp("t.b");
  std::vector<NamedExpression> outputs{
      {"magnitude", FunctionCallExp("abs", {a})},
      {"single", FunctionCallExp("greatest", {b})},
      {"maximum", FunctionCallExp("greatest", {b, a})},
      {"minimum", FunctionCallExp("least", {b, a})},
      {"forward", FunctionCallExp("safe_subtract", {b, a})},
      {"reverse", FunctionCallExp("safe_subtract", {a, b})},
      {"same", FunctionCallExp("safe_subtract", {a, a})},
      {"repeat", FunctionCallExp("greatest", {b, a})},
      {"remainder", FunctionCallExp("mod", {b, a})}};
  const auto high = ImportHigh(std::make_shared<ProjectionPlan>(
      std::make_shared<ValuesPlan>(schema,
                                   std::vector<Row>{Row({Value(3), Value(2)})}),
      outputs));
  ASSERT_SUCCESS(high.GetStatus());
  const auto stage = high.Instructions().back().ProjectionStage();
  ASSERT_TRUE(stage);
  ASSERT_EQ(stage->items.size(), 1U);
  const auto& graph = stage->items.front().program;
  ASSERT_EQ(graph.outputs, (std::vector<uint32_t>{1, 3, 4, 5, 6, 7, 8, 4, 9}));
  ASSERT_EQ(graph.code.size(), 10U);
  EXPECT_EQ(graph.code[3].rhs, 0U);
  EXPECT_EQ(graph.code[4].rhs, 0U);
  EXPECT_EQ(graph.code[3].arity, 1);
  EXPECT_EQ(graph.code[4].arity, 2);
  auto invalid = graph;
  invalid.code[4].arity = 0;
  EXPECT_FALSE(invalid.Valid());
  invalid = graph;
  invalid.code[7].arity = 1;
  EXPECT_FALSE(invalid.Valid());
  ProjectOp project(outputs, schema, stage);
  DataChunk input(schema), bad(schema);
  input.Append(Row({Value(7), Value(2)}));
  input.Append(Row({Value(), Value(5)}));
  input.Append(Row({Value(-1), Value(INT64_MAX)}));
  input.SetSelection(std::array<uint32_t, 4>{2, 0, 1, 2});
  bad.Append(Row({Value(0), Value(1)}));
  bad.Append(Row({Value(INT64_MIN), Value(2)}));
  auto expected = outputs.front().expression->TryEvaluate(bad.RowAt(1), schema);
  ASSERT_FALSE(expected.HasValue());
  PipelineContext ctx(nullptr, QueryMemoryGrant{});
  bool exhausted = false;

  for (auto* context : std::array<PipelineContext*, 2>{nullptr, &ctx}) {
    DataChunk result;
    ASSERT_SUCCESS(
        TestProcessChunk(project, context, input, &result, &exhausted));
    ASSERT_EQ(result.Size(), input.Size());
    for (size_t row = 0; row < input.Size(); ++row)
      for (size_t col = 0; col < outputs.size(); ++col) {
        ASSIGN_OR_ASSERT_FAIL(
            Value, value,
            outputs[col].expression->TryEvaluate(input.RowAt(row), schema));
        EXPECT_EQ(result.RowAt(row)[col], value) << row << " " << col;
      }
    auto status = TestProcessChunk(project, context, bad, &result, &exhausted);
    EXPECT_EQ(status.GetCode(), expected.GetStatus().GetCode());
    EXPECT_EQ(status.GetMessage(), expected.GetStatus().GetMessage());
    EXPECT_TRUE(result.Empty());
  }
  if (JitInt64Kernels::Available())
    EXPECT_GT(ctx.lamb_project_jit_batches.load(), 0U);
}

TEST(HighProgramTest, SharedScalarDefinitionsKeepQuerySlotsIndependent) {
  using enum BinaryOperation;
  const Schema schema("t", {Column("a", ValueType::kInt64)});
  auto bind = [&](size_t slot, int n) {
    LambProjectionStage::Bound bound{};
    auto item = LambProjectionStage::Match(
        slot,
        BinaryExpressionExp(ColumnValueExp("t.a"), kAdd,
                            ConstantValueExp(Value(n))),
        schema, &bound.literals);
    EXPECT_TRUE(item);
    if (item) bound.stage = *item;
    return bound;
  };
  auto left = bind(0, 3), right = bind(1, 3);
  const LambProjectionStage::Bound* items[] = {&left, &right};
  // Default E8 merge shares bit-identical literals (a + 3, a + 3 -> 1 add).
  auto shared = LambProjectionStage::Merge(items);
  ASSERT_TRUE(shared);
  EXPECT_EQ(shared->literals.words, (std::vector<int64_t>{3}));
  EXPECT_EQ(shared->stage.program.outputs, (std::vector<uint32_t>{2, 2}));
  // Unshared fallback keeps independent frame slots across rebinding.
  auto first =
      LambProjectionStage::Merge(items, /*share_equal_literals=*/false);
  ASSERT_TRUE(first);
  auto& graph = first->stage.program;
  ASSERT_TRUE(graph.Valid());
  EXPECT_EQ(first->stage.inputs.size(), 1U);
  EXPECT_EQ(first->literals.words, (std::vector<int64_t>{3, 3}));
  EXPECT_EQ(graph.outputs, (std::vector<uint32_t>{2, 4}));

  right = bind(1, 8);
  auto second = LambProjectionStage::Merge(items);
  ASSERT_TRUE(second);
  EXPECT_EQ(first->stage, second->stage);
  EXPECT_NE(shared->stage, second->stage);
  EXPECT_EQ(second->literals.words, (std::vector<int64_t>{3, 8}));
  right.literals.words.clear();
  EXPECT_FALSE(LambProjectionStage::Merge(items));
  graph.outputs = {4, 4};
  EXPECT_FALSE(graph.Valid());
  graph.outputs = {2, 5};
  EXPECT_FALSE(graph.Valid());
  graph.outputs = {2, 4};
  graph.code.back().op = kEquals;
  EXPECT_TRUE(graph.Valid());
  EXPECT_FALSE(graph.IsPredicate());
  graph.code.push_back({LambScalar::Kind::kBinary, 4, 2, kAdd});
  graph.outputs.push_back(5);
  EXPECT_FALSE(graph.Valid());
}

TEST(HighProgramTest, FilterProductFeedsSharedProjectionRootsOnPassingRows) {
  if (!StageEvalEnabled()) GTEST_SKIP();
  const ScopedEnvVar sync_jit("TINYLAMB_JIT_SYNC", "1");
  ScopedEnvVar threshold("TINYLAMB_JIT_THRESHOLD_ROWS", "64");
  using enum BinaryOperation;
  const Schema schema(
      "t", {Column("a", ValueType::kInt64), Column("b", ValueType::kInt64)});
  auto multiply = [] {
    return BinaryExpressionExp(ColumnValueExp("t.a"), kMultiply,
                               ColumnValueExp("t.b"));
  };
  auto predicate =
      BinaryExpressionExp(multiply(), kGreaterThan, ConstantValueExp(Value(0)));
  std::vector<NamedExpression> outputs{
      {"product", multiply()},
      {"next",
       BinaryExpressionExp(multiply(), kAdd, ConstantValueExp(Value(1)))}};
  auto source = std::make_shared<ValuesPlan>(
      schema, std::vector<Row>{Row({Value(2), Value(3)})});
  auto filter =
      std::make_shared<SelectionPlan>(source, predicate, source->GetStats());
  auto high = ImportHigh(std::make_shared<ProjectionPlan>(filter, outputs));
  ASSERT_SUCCESS(high.GetStatus());
  const auto stage = high.Instructions().back().ProjectionStage();
  ASSERT_TRUE(stage && stage->HasFusedFilter());
  ASSERT_EQ(stage->items.size(), 1U);
  ASSERT_EQ(stage->items[0].program.outputs.size(), 2U);
  FilterOp select(predicate, schema, LambFilterStage::Match(predicate, schema),
                  FilterOp::Estimate{high.Instructions()[1].origin, 4, 2});
  ProjectOp project(outputs, schema, stage);
  PipelineContext ctx(nullptr, QueryMemoryGrant{});
  DataChunk warm(schema), input(schema), out;
  input.Append(Row({Value(), Value(8)}));
  input.Append(Row({Value(-3), Value(-4)}));
  input.Append(Row({Value(0), Value(8)}));
  input.SetPositionAt(1, RowPosition(9, 2));
  input.SetSelection(std::array<uint32_t, 4>{1, 0, 2, 1});

  ASSIGN_OR_ASSERT_FAIL(bool, ran,
                        RunFusedStageChunk(project, &ctx, input, select, &out));

  ASSERT_TRUE(ran);
  ASSERT_EQ(out.Size(), 2U);
  EXPECT_EQ(out.RowAt(0), Row({Value(12), Value(13)}));
  EXPECT_EQ(out.RowAt(1), out.RowAt(0));
  EXPECT_EQ(out.PositionAt(1), RowPosition(9, 2));
  EXPECT_EQ(select.FusedJitBatches(), 0U);
  EXPECT_EQ(ctx.lamb_fused_jit_batches.load(), 0U);
  const auto observed = select.ObservedRows();
  ASSERT_TRUE(observed);
  EXPECT_EQ(observed->input, 4U);
  EXPECT_EQ(observed->output, 2U);

  QueryMemoryCoordinator coord(nullptr);
  ASSIGN_OR_ASSERT_FAIL(QueryMemoryGrant, small, coord.AcquireGrant(1));
  PipelineContext tight(nullptr, std::move(small));
  ASSIGN_OR_ASSERT_FAIL(
      bool, admitted, RunFusedStageChunk(project, &tight, input, select, &out));
  EXPECT_FALSE(admitted);
  EXPECT_EQ(tight.grant.UsedBytes(), 0U);

  DataChunk bad(schema);
  bad.Append(Row({Value(INT64_MAX), Value(1)}));
  bad.Append(Row({Value(INT64_MAX), Value(2)}));
  ASSIGN_OR_ASSERT_FAIL(bool, committed,
                        RunFusedStageChunk(project, &ctx, bad, select, &out));
  EXPECT_FALSE(committed);
  ASSERT_EQ(out.Size(), 2U);
  EXPECT_EQ(out.RowAt(0), Row({Value(12), Value(13)}));
  EXPECT_EQ(select.ObservedRows()->input, 4U);
  EXPECT_EQ(select.ObservedRows()->output, 2U);
  EXPECT_EQ(ctx.grant.UsedBytes(), 0U);

  bool exhausted = false;
  for (size_t i = 0; i < kDefaultVectorSize; ++i)
    warm.Append(Row({Value(2), Value(3)}));
  for (size_t i = 0; i < JitDefaultThresholdRows(); i += warm.Size())
    ASSERT_SUCCESS(TestProcessChunk(select, &ctx, warm, &out, &exhausted));
  ASSIGN_OR_ASSERT_FAIL(bool, again,
                        RunFusedStageChunk(project, &ctx, input, select, &out));
  ASSERT_TRUE(again);
  ASSERT_EQ(out.Size(), 2U);
  EXPECT_EQ(out.RowAt(1), Row({Value(12), Value(13)}));
  EXPECT_EQ(select.FusedJitBatches(), JitInt64Kernels::Available() ? 1U : 0U);
}

TEST(HighProgramTest, PassingRowsReuseOnlyDemandedShortCircuitOperands) {
  if (!StageEvalEnabled()) GTEST_SKIP();
  const ScopedEnvVar sync_jit("TINYLAMB_JIT_SYNC", "1");
  ScopedEnvVar threshold("TINYLAMB_JIT_THRESHOLD_ROWS", "64");
  using enum BinaryOperation;
  const Schema schema(
      "t", {Column("a", ValueType::kInt64), Column("b", ValueType::kInt64)});
  const auto a = ColumnValueExp("t.a"), b = ColumnValueExp("t.b");
  const auto zero = ConstantValueExp(Value(0));
  const auto square = BinaryExpressionExp(b, kMultiply, b);
  const auto left = BinaryExpressionExp(a, kGreaterThan, zero);
  const auto right = BinaryExpressionExp(square, kGreaterThan, zero);
  const auto disjunction = BinaryExpressionExp(left, kOr, right);
  const auto negated = UnaryExpressionExp(disjunction, UnaryOperation::kNot);
  const auto conjunction = BinaryExpressionExp(left, kAnd, right);
  const auto negative = UnaryExpressionExp(a, UnaryOperation::kMinus);
  const auto recovered =
      FunctionCallExp("iserror", {BinaryExpressionExp(negative, kAdd, square)});
  const auto projection = LambProjectionStage::Match(0, square, schema);
  ASSERT_TRUE(projection);
  const LambScalar* programs[] = {&projection->program};
  auto check = [&](const Expression& expr, uint32_t source) {
    auto filter = LambFilterStage::Match(expr, schema);
    ASSERT_TRUE(filter);
    const auto& item = *filter->predicate;
    const std::span<const size_t> columns[] = {item.inputs, projection->inputs};
    const auto links = item.program.LinkPassingRows(programs, columns);
    ASSERT_TRUE(links);
    EXPECT_EQ(links->sources.front().back(), source);
    if (!source)
      EXPECT_EQ(links->sources.front(), (std::vector<uint32_t>{0, 0}));
  };
  // Explicit kMask at index 3 plus deduplicated kInput(b) at index 4 places
  // b * b at index 5 (1-based 6).
  check(conjunction, 6U);
  check(negated, 6U);
  check(disjunction, 0U);
  check(recovered, 0U);

  std::vector<NamedExpression> outputs{
      {"a2", BinaryExpressionExp(a, kMultiply, a)}, {"b2", square}};
  auto source = std::make_shared<ValuesPlan>(
      schema, std::vector<Row>{Row({Value(2), Value(3)})});
  auto run = [&](const Expression& predicate, const DataChunk& input,
                 const std::vector<Row>& expected) {
    auto filter =
        std::make_shared<SelectionPlan>(source, predicate, source->GetStats());
    auto high = ImportHigh(std::make_shared<ProjectionPlan>(filter, outputs));
    ASSERT_SUCCESS(high.GetStatus());
    const auto stage = high.Instructions().back().ProjectionStage();
    ASSERT_TRUE(stage && stage->HasFusedFilter());
    FilterOp select(predicate, schema,
                    LambFilterStage::Match(predicate, schema),
                    FilterOp::Estimate{high.Instructions()[1].origin, 4, 2});
    ProjectOp project(outputs, schema, stage);
    PipelineContext ctx(nullptr, QueryMemoryGrant{});
    DataChunk warm(schema), out;
    for (size_t i = 0; i < kDefaultVectorSize; ++i)
      warm.Append(Row({Value(1), Value(1)}));
    for (bool native : {false, true}) {
      if (native) {
        if (!JitInt64Kernels::Available()) break;
        bool exhausted = false;
        ASSERT_SUCCESS(TestProcessChunk(select, &ctx, warm, &out, &exhausted));
      }
      ASSIGN_OR_ASSERT_FAIL(
          bool, ran, RunFusedStageChunk(project, &ctx, input, select, &out));
      ASSERT_TRUE(ran);
      EXPECT_EQ(select.FusedJitBatches(), native ? 1U : 0U);
      ASSERT_EQ(out.Size(), expected.size());
      for (size_t i = 0; i < expected.size(); ++i)
        EXPECT_EQ(out.RowAt(i), expected[i]);
    }
  };
  DataChunk input(schema);
  input.Append(Row({Value(0), Value(INT64_MAX)}));
  input.Append(Row({Value(2), Value(3)}));
  input.Append(Row({Value(), Value(4)}));
  input.SetSelection(std::array<uint32_t, 4>{1, 0, 2, 1});
  run(conjunction, input,
      {Row({Value(4), Value(9)}), Row({Value(4), Value(9)})});

  DataChunk other(schema);
  other.Append(Row({Value(0), Value(3)}));
  other.Append(Row({Value(2), Value(5)}));
  other.Append(Row({Value(2), Value()}));
  other.SetSelection(std::array<uint32_t, 3>{0, 1, 2});
  run(disjunction, other,
      {Row({Value(0), Value(9)}), Row({Value(4), Value(25)}),
       Row({Value(4), Value()})});
}

TEST(HighProgramTest, PassingRowReplayReportsLaterFilterFailureFirst) {
  if (!StageEvalEnabled()) GTEST_SKIP();
  ScopedEnvVar threshold("TINYLAMB_JIT_THRESHOLD_ROWS", "64");
  using enum BinaryOperation;
  const Schema schema(
      "t", {Column("a", ValueType::kInt64), Column("b", ValueType::kInt64),
            Column("c", ValueType::kInt64)});
  auto product = BinaryExpressionExp(ColumnValueExp("t.a"), kMultiply,
                                     ColumnValueExp("t.b"));
  auto predicate =
      BinaryExpressionExp(product, kGreaterThan, ConstantValueExp(Value(0)));
  auto remainder = FunctionCallExp("mod", {product, ColumnValueExp("t.c")});
  std::vector<NamedExpression> outputs{{"r", remainder}};
  auto source = std::make_shared<ValuesPlan>(
      schema, std::vector<Row>{Row({Value(2), Value(3), Value(1)})});
  auto filter =
      std::make_shared<SelectionPlan>(source, predicate, source->GetStats());
  auto high = ImportHigh(std::make_shared<ProjectionPlan>(filter, outputs));
  ASSERT_SUCCESS(high.GetStatus());
  const auto stage = high.Instructions().back().ProjectionStage();
  ASSERT_TRUE(stage && stage->HasFusedFilter());
  auto select = std::make_shared<FilterOp>(
      predicate, schema, LambFilterStage::Match(predicate, schema),
      FilterOp::Estimate{high.Instructions()[1].origin, 2, 1});
  auto project = std::make_shared<ProjectOp>(outputs, schema, stage);
  std::vector<std::shared_ptr<PipelineOperator>> ops{select, project};
  PipelineContext ctx(nullptr, QueryMemoryGrant{});
  DataChunk input(schema), scratch;
  input.Append(Row({Value(2), Value(3), Value(0)}));
  input.Append(Row({Value(INT64_MAX), Value(2), Value(1)}));
  const auto first = remainder->TryEvaluate(input.RowAt(0), schema);
  const auto second = predicate->TryEvaluate(input.RowAt(1), schema);
  ASSERT_FALSE(first.HasValue());
  ASSERT_FALSE(second.HasValue());
  ASSERT_TRUE(first.GetStatus().GetCode() != second.GetStatus().GetCode() ||
              first.GetStatus().GetMessage() !=
                  second.GetStatus().GetMessage());
  bool exhausted = false;

  const auto status =
      TestApplyOperatorChain(&ctx, ops, &input, &scratch, &exhausted);

  EXPECT_EQ(status.GetCode(), second.GetStatus().GetCode());
  EXPECT_EQ(status.GetMessage(), second.GetStatus().GetMessage());
  EXPECT_EQ(select->FusedJitBatches(), 0U);
}

TEST(HighProgramTest, FusedProjectionCommitsMixedOutputsTogether) {
  if (JitDefaultThresholdRows() > 1000000) GTEST_SKIP();
  const ScopedEnvVar sync_jit("TINYLAMB_JIT_SYNC", "1");
  const Schema schema(
      "t", {Column("k", ValueType::kInt64), Column("n", ValueType::kInt64),
            Column("d", ValueType::kDouble), Column("s", ValueType::kVarChar)});
  auto predicate =
      BinaryExpressionExp(ColumnValueExp("t.k"), BinaryOperation::kGreaterThan,
                          ConstantValueExp(Value(0)));
  std::vector<NamedExpression> outputs{
      {"s1", ColumnValueExp("t.s")},
      {"half",
       BinaryExpressionExp(ColumnValueExp("t.d"), BinaryOperation::kMultiply,
                           ConstantValueExp(Value(0.5)))},
      {"original", ColumnValueExp("t.n")},
      {"s2", ColumnValueExp("t.s")},
      {"inc", BinaryExpressionExp(ColumnValueExp("t.n"), BinaryOperation::kAdd,
                                  ConstantValueExp(Value(1)))},
      {"repeated", FunctionCallExp("repeat", {ColumnValueExp("t.s"),
                                              ColumnValueExp("t.k")})}};
  auto source = std::make_shared<ValuesPlan>(
      schema,
      std::vector<Row>{Row({Value(1), Value(7), Value(2.5), Value("abc")})});
  auto filter =
      std::make_shared<SelectionPlan>(source, predicate, source->GetStats());
  auto high = ImportHigh(std::make_shared<ProjectionPlan>(filter, outputs));
  ASSERT_SUCCESS(high.GetStatus());
  const auto stage = high.Instructions().back().ProjectionStage();
  ASSERT_TRUE(stage && stage->HasFusedFilter());
  ASSERT_EQ(stage->items.size(), 1U);
  ASSERT_EQ(stage->OutputCount(), 3U);
  EXPECT_EQ(stage->OutputSlot(0), 1U);
  EXPECT_EQ(stage->OutputSlot(1), 4U);
  EXPECT_EQ(stage->OutputSlot(2), 5U);
  FilterOp select(predicate, schema, LambFilterStage::Match(predicate, schema),
                  FilterOp::Estimate{high.Instructions()[1].origin, 6, 4});
  ProjectOp project(outputs, schema, stage);
  PipelineContext ctx(nullptr, QueryMemoryGrant{});
  DataChunk warm(schema), out;
  bool exhausted = false;
  for (size_t i = 0; i < kDefaultVectorSize; ++i)
    warm.Append(Row({Value(1), Value(4), Value(4.0), Value("w")}));
  for (size_t i = 0; i < JitDefaultThresholdRows(); i += warm.Size())
    ASSERT_SUCCESS(TestProcessChunk(select, &ctx, warm, &out, &exhausted));
  DataChunk input(schema);
  input.Append(Row({Value(-1), Value(INT64_MAX), Value(2.0), Value("reject")}));
  input.Append(Row({Value(), Value(INT64_MAX), Value(4.0), Value("unknown")}));
  input.Append(Row({Value(1), Value(7), Value(2.5),
                    Value("a long string beyond inline storage")}));
  input.Append(Row({Value(2), Value(), Value(8.0), Value()}));
  input.Append(Row({Value(3), Value(4), Value(), Value("xyz")}));
  input.Append(
      Row({Value(4), Value(INT64_MAX), Value(1.0), Value("overflow")}));
  input.SetPositionAt(2, RowPosition{12, 7});
  input.SetPositionAt(3, RowPosition{23, 8});
  input.SetPositionAt(4, RowPosition{34, 9});
  input.SetSelection(std::array<uint32_t, 6>{4, 0, 2, 3, 1, 2});
  const auto before = select.ObservedRows();
  QueryMemoryCoordinator coord(nullptr);
  ASSIGN_OR_ASSERT_FAIL(QueryMemoryGrant, small, coord.AcquireGrant(1));
  PipelineContext tight(nullptr, std::move(small));
  ASSIGN_OR_ASSERT_FAIL(
      bool, admitted, RunFusedStageChunk(project, &tight, input, select, &out));
  EXPECT_FALSE(admitted);
  EXPECT_EQ(tight.grant.UsedBytes(), 0U);
  EXPECT_EQ(select.FusedJitBatches(), 0U);

  ASSIGN_OR_ASSERT_FAIL(bool, fused,
                        RunFusedStageChunk(project, &ctx, input, select, &out));

  const bool jit = StageEvalEnabled() && JitInt64Kernels::Available();
  ASSERT_EQ(fused, StageEvalEnabled());
  if (!fused) return;
  ASSERT_EQ(out.Size(), 4U);
  ASSERT_EQ(out.ColumnCount(), outputs.size());
  EXPECT_EQ(out.RowAt(0), Row({Value("xyz"), Value(), Value(4), Value("xyz"),
                               Value(5), Value("xyzxyzxyz")}));
  EXPECT_EQ(out.PositionAt(0), RowPosition(34, 9));
  EXPECT_EQ(out.RowAt(2),
            Row({Value(), Value(4.0), Value(), Value(), Value(), Value()}));
  EXPECT_EQ(out.PositionAt(2), RowPosition(23, 8));
  const Value text("a long string beyond inline storage");
  for (size_t i : {1U, 3U}) {
    EXPECT_EQ(out.RowAt(i),
              Row({text, Value(1.25), Value(7), text, Value(8), text}));
    EXPECT_EQ(out.PositionAt(i), RowPosition(12, 7));
  }
  auto observed = select.ObservedRows();
  ASSERT_TRUE(observed);
  EXPECT_EQ(observed->input, (before ? before->input : 0) + 6);
  EXPECT_EQ(observed->output, (before ? before->output : 0) + 4);

  // Only the last expression fails. Nothing from this call may replace
  // the previous output or become visible in observations before replay.
  const auto previous = out;
  input.SetSelection(std::array<uint32_t, 3>{3, 5, 2});
  ASSIGN_OR_ASSERT_FAIL(bool, committed,
                        RunFusedStageChunk(project, &ctx, input, select, &out));

  EXPECT_FALSE(committed);
  ASSERT_EQ(out.Size(), previous.Size());
  for (size_t i = 0; i < out.Size(); ++i) {
    EXPECT_EQ(out.RowAt(i), previous.RowAt(i));
    EXPECT_EQ(out.PositionAt(i), previous.PositionAt(i));
  }
  ASSERT_TRUE(select.ObservedRows());
  EXPECT_EQ(select.ObservedRows()->input, observed->input);
  EXPECT_EQ(select.ObservedRows()->output, observed->output);
  EXPECT_EQ(select.FusedJitBatches(), jit ? 1U : 0U);
  EXPECT_EQ(ctx.lamb_fused_jit_batches.load(), jit ? 1U : 0U);
  EXPECT_EQ(ctx.lamb_project_jit_batches.load(), 0U);
  ASSERT_EQ(input.Size(), 3U);
  EXPECT_EQ(input.MapRowIndex(1), 5U);
  EXPECT_EQ(input.RowAt(1)[3], Value("overflow"));
  EXPECT_EQ(TestProcessChunk(project, &ctx, input, &out, &exhausted).GetCode(),
            StatusCode::kIsInfinity);
  EXPECT_TRUE(out.Empty());
}

TEST(HighProgramTest, TypedScalarStageBindsMixedInputsBeforeFusion) {
  if (JitDefaultThresholdRows() > 1000000) GTEST_SKIP();
  const Schema schema(
      "t", {Column("n", ValueType::kInt64), Column("x", ValueType::kDouble)});
  auto expr = [](double c) {
    return BinaryExpressionExp(
        ColumnValueExp("t.x"), BinaryOperation::kMultiply,
        BinaryExpressionExp(ConstantValueExp(Value(c)),
                            BinaryOperation::kSubtract, ColumnValueExp("t.n")));
  };
  auto predicate =
      BinaryExpressionExp(ColumnValueExp("t.n"), BinaryOperation::kLessThan,
                          ConstantValueExp(Value(1.5)));
  auto source = std::make_shared<ValuesPlan>(
      schema, std::vector<Row>{Row({Value(1), Value(1.0)})});
  Plan filter =
      std::make_shared<SelectionPlan>(source, predicate, source->GetStats());
  auto high = ImportHigh(std::make_shared<ProjectionPlan>(
      filter, std::vector<NamedExpression>{{"v", expr(-1.5)}}));
  ASSERT_SUCCESS(high.GetStatus());
  const auto view = high.Instructions();
  auto stage = view.back().ProjectionStage();
  ASSERT_TRUE(stage && stage->HasFusedFilter());
  ASSERT_EQ(stage->items.size(), 1U);
  EXPECT_EQ(stage->items[0].program.code.back().type, ValueType::kDouble);
  EXPECT_NE(high.Explain().find("project_f64="), std::string::npos);
  FilterOp select(predicate, schema, LambFilterStage::Match(predicate, schema),
                  FilterOp::Estimate{view[1].origin, 4, 2});
  ProjectOp project({{"v", expr(3.5)}}, schema, stage);
  PipelineContext ctx(nullptr, QueryMemoryGrant{});
  DataChunk input(schema), out;
  input.Append(Row({Value(9), Value(std::numeric_limits<double>::max())}));
  input.Append(Row({Value(1), Value(0.5)}));
  input.Append(Row({Value(0), Value()}));
  input.SetSelection(std::array<uint32_t, 3>{1, 2, 1});
  bool exhausted = false;

  ASSERT_SUCCESS(TestProcessChunk(project, &ctx, input, &out, &exhausted));
  ASSERT_EQ(out.Size(), 3U);
  EXPECT_EQ(out.ColumnAt(0).Type(), ValueType::kDouble);
  EXPECT_EQ(out.RowAt(0)[0], Value(1.25));
  EXPECT_TRUE(out.RowAt(1)[0].IsNull());
  EXPECT_EQ(out.RowAt(2)[0], Value(1.25));

  if (StageEvalEnabled() && JitInt64Kernels::Available()) {
    DataChunk warm(schema);
    for (size_t i = 0; i < kDefaultVectorSize; ++i)
      warm.Append(Row({Value(1), Value(2.0)}));
    for (size_t i = 0; i < JitDefaultThresholdRows(); i += warm.Size())
      ASSERT_SUCCESS(TestProcessChunk(select, &ctx, warm, &out, &exhausted));
    input.SetSelection(std::array<uint32_t, 4>{1, 0, 2, 1});
    ASSIGN_OR_ASSERT_FAIL(
        bool, fused, RunFusedStageChunk(project, &ctx, input, select, &out));
    ASSERT_TRUE(fused);
    ASSERT_EQ(out.Size(), 3U);
    EXPECT_EQ(out.RowAt(0)[0], Value(1.25));
    EXPECT_TRUE(out.RowAt(1)[0].IsNull());
    EXPECT_EQ(out.RowAt(2)[0], Value(1.25));
  }
  input.SetSelection(std::array<uint32_t, 2>{1, 0});
  EXPECT_EQ(TestProcessChunk(project, &ctx, input, &out, &exhausted).GetCode(),
            StatusCode::kIsInfinity);
  EXPECT_TRUE(out.Empty());
}

TEST(HighProgramTest, NestedLogicalStagesShortCircuitInSelectionOrder) {
  using enum BinaryOperation;
  const Schema schema(
      "t", {Column("a", ValueType::kInt64), Column("b", ValueType::kInt64),
            Column("d", ValueType::kInt64)});
  auto positive = [](Expression expr) {
    return BinaryExpressionExp(expr, kGreaterThan, ConstantValueExp(Value(0)));
  };
  const auto quotient = BinaryExpressionExp(ConstantValueExp(Value(12)),
                                            kDivide, ColumnValueExp("t.d"));
  const ScopedEnvVar sync_jit("TINYLAMB_JIT_SYNC", "1");
  for (const auto outer : {kAnd, kOr}) {
    SCOPED_TRACE(outer == kAnd ? "AND/OR" : "OR/AND");
    const auto inner = outer == kAnd ? kOr : kAnd;
    const auto predicate =
        BinaryExpressionExp(positive(ColumnValueExp("t.a")), outer,
                            BinaryExpressionExp(positive(ColumnValueExp("t.b")),
                                                inner, positive(quotient)));
    LambLiteralFrame literals;
    auto filter = LambFilterStage::Match(predicate, schema, &literals);
    ASSERT_TRUE(filter);
    const auto& program = filter->predicate->program;
    ASSERT_TRUE(program.Valid());
    ASSERT_TRUE(program.IsPredicate());
    using MO = LambScalar::MaskOp;
    // Shared literal eq_group + GVN deduplicates the three `0` constants to
    // code[1], leaving 13 instructions instead of 15.
    ASSERT_EQ(program.code.size(), 13U);
    EXPECT_EQ(program.code[3],
              LambScalar::Inst::MakeMask(
                  outer == kAnd ? MO::kAndRight : MO::kOrRight, 2));
    EXPECT_EQ(program.code[6],
              LambScalar::Inst::MakeMask(
                  inner == kAnd ? MO::kAndRight : MO::kOrRight, 5));
    EXPECT_EQ(program.code[11],
              (LambScalar::Inst{LambScalar::Kind::kBinary, 5, 10, inner,
                                ValueType::kInt64}));
    EXPECT_EQ(program.code[12],
              (LambScalar::Inst{LambScalar::Kind::kBinary, 2, 11, outer,
                                ValueType::kInt64}));
    auto invalid = program;
    invalid.code[11].op = kAdd;
    EXPECT_FALSE(invalid.Valid());
    invalid = program;
    invalid.code[5].op = kAdd;
    EXPECT_FALSE(invalid.Valid());

    DataChunk input(schema);
    std::vector<uint32_t> safe, errors;
    const std::array<Value, 3> truth{Value(), Value(0), Value(1)};
    for (const auto& a : truth)
      for (const auto& b : truth)
        for (const auto& d : {Value(), Value(0), Value(-1), Value(1)}) {
          Row row({a, b, d});
          auto result = predicate->TryEvaluate(row, schema);
          (result.GetStatus().ok() ? safe : errors).push_back(input.Size());
          input.Append(row);
        }
    // A NULL left operand still needs the right side. Only the two
    // decisive truth values (outer or inner) can skip division by zero.
    ASSERT_EQ(errors.size(), 4U);
    std::ranges::reverse(safe);
    safe.push_back(safe.front());
    input.SetSelection(safe);
    std::vector<Value> expected;
    std::vector<uint32_t> passed;
    for (size_t i = 0; i < input.Size(); ++i) {
      ASSIGN_OR_ASSERT_FAIL(Value, flag,
                            predicate->TryEvaluate(input.RowAt(i), schema));
      expected.push_back(flag);
      if (!flag.IsNull() && flag.Truthy()) passed.push_back(safe[i]);
    }

    LambProjectionStage::Bound bound{*filter->predicate, literals, {}};
    for (bool jit : {false, true}) {
      if (jit) {
        if (!JitInt64Kernels::Available()) break;
        bound.kernel = JitInt64Kernels::CompileStage(program);
        ASSERT_TRUE(bound.kernel);
      }
      bool attempted = false;
      input.SetSelection(safe);
      ASSIGN_OR_ASSERT_FAIL(ColumnVector, flags,
                            TestEvalBound(bound, input, schema, &attempted));
      EXPECT_EQ(attempted, jit);
      for (size_t i = 0; i < expected.size(); ++i) {
        if (expected[i].IsNull())
          EXPECT_TRUE(flags.ValueAt(i).IsNull()) << i;
        else
          EXPECT_EQ(flags.ValueAt(i), expected[i]) << i;
      }
      for (auto bad : errors) {
        input.SetSelection(
            std::array<uint32_t, 3>{safe.front(), bad, safe.back()});
        const auto ast = predicate->TryEvaluate(input.RowAt(1), schema);
        EXPECT_EQ(TestEvalBound(bound, input, schema, &attempted)
                      .GetStatus()
                      .GetCode(),
                  ast.GetStatus().GetCode());
        EXPECT_EQ(attempted, jit);
      }
    }

    if (!StageEvalEnabled() || !JitInt64Kernels::Available() ||
        JitDefaultThresholdRows() > 1000000)
      continue;
    const auto increment = BinaryExpressionExp(ColumnValueExp("t.d"), kAdd,
                                               ConstantValueExp(Value(1)));
    const auto item = LambProjectionStage::Match(0, increment, schema);
    ASSERT_TRUE(item);
    auto project = std::make_shared<LambProjectionStage>();
    project->items.push_back(*item);
    project->stage_program = project->BuildStageProgram(&*filter->predicate);
    ProjectOp map({{"v", increment}}, schema, project);
    FilterOp select(predicate, schema, filter,
                    FilterOp::Estimate{LambOrigin{3, 7}, 36, 12});
    PipelineContext ctx(nullptr, QueryMemoryGrant{});
    bool exhausted = false, handled = false;
    DataChunk output;
    input.SetSelection(safe);
    for (size_t i = 0; i < JitDefaultThresholdRows(); i += safe.size())
      ASSERT_SUCCESS(
          TestProcessChunk(select, &ctx, input, &output, &exhausted));
    ASSIGN_OR_ASSERT_FAIL(
        bool, fused, RunFusedStageChunk(map, &ctx, input, select, &output));
    ASSERT_TRUE(fused);
    ASSERT_EQ(output.Size(), passed.size());
    ASSERT_SUCCESS(ProcessInPlaceSelectionChunk(select, &ctx, &input,
                                                &exhausted, &handled));
    ASSERT_TRUE(handled);
    EXPECT_GT(select.DirectJitBatches(), 0U);
    ASSERT_EQ(input.Size(), passed.size());
    for (size_t i = 0; i < passed.size(); ++i) {
      EXPECT_EQ(input.MapRowIndex(i), passed[i]);
      ASSIGN_OR_ASSERT_FAIL(Value, value,
                            increment->TryEvaluate(input.RowAt(i), schema));
      if (value.IsNull())
        EXPECT_TRUE(output.RowAt(i)[0].IsNull());
      else
        EXPECT_EQ(output.RowAt(i)[0], value);
    }
  }
}

TEST(HighProgramTest, ArithmeticPrefixRebindsAndReplaysInLogicalOrder) {
  const Schema schema("t", {Column("a", ValueType::kInt64)});
  DataChunk input(schema);
  input.Append(Row({Value(10)}));
  input.Append(Row({Value()}));
  input.Append(Row({Value(20)}));
  input.SetSelection(std::array<uint32_t, 4>{2, 1, 0, 2});
  const auto add =
      BinaryExpressionExp(ConstantValueExp(Value(4)), BinaryOperation::kAdd,
                          ConstantValueExp(Value(3)));
  const auto expr = BinaryExpressionExp(ColumnValueExp("t.a"),
                                        BinaryOperation::kSubtract, add);
  LambProjectionStage::Bound bound{};
  const auto item =
      LambProjectionStage::Match(0, expr, schema, &bound.literals);
  ASSERT_TRUE(item);
  bound.stage = *item;
  ASSERT_EQ(bound.stage.program.InvariantMask(),
            (std::vector<uint8_t>{0, 1, 1, 1}));
  ASSERT_EQ(bound.literals.words.size(), 2U);
  for (bool jit : {false, true}) {
    if (jit) {
      if (!JitInt64Kernels::Available()) break;
      bound.kernel = JitInt64Kernels::CompileStage(bound.stage.program);
      ASSERT_TRUE(bound.kernel);
    }
    bool attempted{};
    bound.literals.words[0] = INT64_MAX;
    ASSIGN_OR_ASSERT_FAIL(
        ColumnVector, none,
        TestEvalBound(bound, DataChunk(schema), schema, &attempted));
    EXPECT_EQ(none.Size(), 0U);
    EXPECT_EQ(
        TestEvalBound(bound, input, schema, &attempted).GetStatus().GetCode(),
        StatusCode::kIsInfinity);

    for (int n : {4, 7}) {
      bound.literals.words[0] = n;
      ASSIGN_OR_ASSERT_FAIL(ColumnVector, result,
                            TestEvalBound(bound, input, schema, &attempted));
      ASSERT_EQ(result.Size(), 4U);
      EXPECT_EQ(result.ValueAt(0), Value(17 - n));
      EXPECT_TRUE(result.ValueAt(1).IsNull());
      EXPECT_EQ(result.ValueAt(2), Value(7 - n));
      EXPECT_EQ(result.ValueAt(3), Value(17 - n));
    }
  }
}

TEST(HighProgramTest, FixedWidthInvariantsRebindDatesAndFloatingPoint) {
  using enum BinaryOperation;
  const Schema schema("t", {Column("a", ValueType::kInt64)});
  DataChunk input(schema);
  input.Append(Row({Value(10)}));
  input.Append(Row({Value()}));
  input.Append(Row({Value(-1)}));
  input.SetSelection(std::array<uint32_t, 4>{2, 1, 0, 2});
  const auto day = Value::Date("2024-02-29");
  const auto next = Value::Date("2024-03-01");
  const auto a = ColumnValueExp("t.a");
  auto literal = [](Value v) { return ConstantValueExp(std::move(v)); };
  const auto date = BinaryExpressionExp(literal(day), kLessThan, literal(next));
  const auto ratio =
      BinaryExpressionExp(literal(Value(5.0)), kDivide, literal(Value(2)));
  for (const auto& expr : {date, BinaryExpressionExp(a, kAdd, ratio)}) {
    LambProjectionStage::Bound bound{};
    const auto item =
        LambProjectionStage::Match(0, expr, schema, &bound.literals);
    ASSERT_TRUE(item);
    bound.stage = *item;
    const bool comparison = expr == date;
    EXPECT_EQ(item->program.InvariantMask(),
              comparison ? std::vector<uint8_t>({1, 1, 1})
                         : std::vector<uint8_t>({0, 1, 1, 1}));
    ASSERT_EQ(bound.literals.words.size(), comparison ? 2U : 1U);
    for (bool jit : {false, true}) {
      if (jit) {
        if (!JitInt64Kernels::Available()) break;
        bound.kernel = JitInt64Kernels::CompileStage(bound.stage.program);
        ASSERT_TRUE(bound.kernel);
      }
      for (bool rebind : {false, true}) {
        bound.literals.words[0] =
            comparison ? (rebind ? next : day).DateDays()
                       : std::bit_cast<int64_t>(rebind ? -3.0 : 5.0);
        bool attempted{};
        ASSIGN_OR_ASSERT_FAIL(ColumnVector, result,
                              TestEvalBound(bound, input, schema, &attempted));
        EXPECT_EQ(attempted, jit);
        for (size_t i = 0; i < input.Size(); ++i) {
          const auto row = input.RowAt(i);
          const auto expected =
              comparison ? Value(!rebind)
              : row[0].IsNull()
                  ? Value()
                  : Value(static_cast<double>(row[0].value.int_value) +
                          (rebind ? -1.5 : 2.5));
          EXPECT_EQ(result.ValueAt(i), expected);
        }
      }
    }
  }
}

TEST(HighProgramTest, QueryOnlyDivisionRespectsEmptyAndRepeatedRows) {
  const Schema schema("t", {Column("a", ValueType::kInt64)});
  DataChunk input(schema);
  input.Append(Row({Value(10)}));
  input.Append(Row({Value(20)}));
  input.SetSelection(std::array<uint32_t, 3>{1, 0, 1});
  const DataChunk empty(schema);

  for (int divisor : {0, 2}) {
    const auto expr = BinaryExpressionExp(ConstantValueExp(Value(5)),
                                          BinaryOperation::kDivide,
                                          ConstantValueExp(Value(divisor)));
    LambProjectionStage::Bound bound{};
    const auto item =
        LambProjectionStage::Match(0, expr, schema, &bound.literals);
    ASSERT_TRUE(item);
    ASSERT_TRUE(item->inputs.empty());
    EXPECT_EQ(item->program.InvariantMask(), (std::vector<uint8_t>{1, 1, 1}));
    bound.stage = *item;
    for (bool jit : {false, true}) {
      if (jit) {
        if (!JitInt64Kernels::Available()) break;
        bound.kernel = JitInt64Kernels::CompileStage(bound.stage.program);
        ASSERT_TRUE(bound.kernel);
      }
      bool attempted{};
      ASSIGN_OR_ASSERT_FAIL(ColumnVector, none,
                            TestEvalBound(bound, empty, schema, &attempted));
      EXPECT_EQ(none.Size(), 0U);

      auto actual = TestEvalBound(bound, input, schema, &attempted);
      EXPECT_EQ(attempted, jit);
      if (!divisor) {
        auto expected = expr->TryEvaluate(input.RowAt(0), schema);
        ASSERT_FALSE(expected.HasValue());
        EXPECT_EQ(actual.GetStatus().GetCode(), expected.GetStatus().GetCode());
      } else {
        ASSERT_TRUE(actual.HasValue());
        ASSERT_EQ(actual.Value().Size(), 3U);
        for (size_t i = 0; i < 3; ++i)
          EXPECT_EQ(actual.Value().ValueAt(i), Value(2.5));
      }
    }
  }
}

TEST(HighProgramTest, NullableXorEvaluatesBothOperandsOnActiveLanes) {
  using enum BinaryOperation;
  const Schema schema(
      "t", {Column("a", ValueType::kInt64), Column("d", ValueType::kInt64)});
  auto positive = [](Expression e) {
    return BinaryExpressionExp(e, kGreaterThan, ConstantValueExp(Value(0)));
  };
  const auto a = ColumnValueExp("t.a");
  const auto quotient = BinaryExpressionExp(ConstantValueExp(Value(1)), kDivide,
                                            ColumnValueExp("t.d"));
  const auto exclusive =
      BinaryExpressionExp(positive(a), kXor, positive(quotient));
  const auto guard =
      BinaryExpressionExp(a, kEquals, ConstantValueExp(Value(99)));
  const auto guarded = BinaryExpressionExp(guard, kOr, exclusive);
  DataChunk rows(schema);
  const std::array<Value, 3> inputs{Value(-1), Value(1), Value()};
  for (const auto& lhs : inputs)
    for (const auto& rhs : inputs) rows.Append(Row({lhs, rhs}));

  for (const auto& predicate : {exclusive, guarded}) {
    LambProjectionStage::Bound bound{};
    auto stage = LambFilterStage::Match(predicate, schema, &bound.literals);
    ASSERT_TRUE(stage);
    bound.stage = *stage->predicate;
    ASSERT_TRUE(bound.stage.program.IsPredicate());
    for (bool jit : {false, true}) {
      if (jit) {
        if (!JitInt64Kernels::Available()) break;
        bound.kernel = JitInt64Kernels::CompileStage(bound.stage.program);
        ASSERT_TRUE(bound.kernel);
      }
      bool attempted = false;
      ASSIGN_OR_ASSERT_FAIL(ColumnVector, flags,
                            TestEvalBound(bound, rows, schema, &attempted));

      EXPECT_EQ(attempted, jit);
      for (size_t i = 0; i < rows.Size(); ++i) {
        ASSIGN_OR_ASSERT_FAIL(Value, expected,
                              predicate->TryEvaluate(rows.RowAt(i), schema));
        const Value actual = flags.ValueAt(i);
        ASSERT_EQ(actual.IsNull(), i / 3 == 2 || i % 3 == 2) << i;
        ASSERT_EQ(actual.IsNull(), expected.IsNull()) << i;
        if (!actual.IsNull()) {
          EXPECT_EQ(actual.Truthy(), i / 3 != i % 3) << i;
          EXPECT_EQ(actual, expected) << i;
        }
      }
      // Neither FALSE, TRUE nor NULL can suppress XOR's right operand.
      for (const auto& lhs : inputs) {
        DataChunk bad(schema);
        bad.Append(Row({lhs, Value(0)}));
        const auto ast = predicate->TryEvaluate(bad.RowAt(0), schema);
        const auto result = TestEvalBound(bound, bad, schema, &attempted);

        ASSERT_EQ(ast.GetStatus().GetCode(), StatusCode::kIsInfinity);
        EXPECT_EQ(result.GetStatus().GetCode(), ast.GetStatus().GetCode());
        EXPECT_EQ(attempted, jit);
      }
      if (predicate == guarded) {
        DataChunk skipped(schema);
        skipped.Append(Row({Value(99), Value(0)}));
        ASSIGN_OR_ASSERT_FAIL(
            ColumnVector, pass,
            TestEvalBound(bound, skipped, schema, &attempted));

        EXPECT_TRUE(pass.ValueAt(0).Truthy());
        EXPECT_EQ(attempted, jit);
      }
    }
  }
}

TEST(HighProgramTest, SkippedLogicalParentCanShortCircuitItsParent) {
  using enum BinaryOperation;
  const Schema schema("t", {Column("a", ValueType::kInt64)});
  auto positive = [](Expression expr) {
    return BinaryExpressionExp(expr, kGreaterThan, ConstantValueExp(Value(0)));
  };
  auto a = ColumnValueExp("t.a");
  auto division =
      positive(BinaryExpressionExp(ConstantValueExp(Value(1)), kDivide, a));
  auto predicate = BinaryExpressionExp(
      BinaryExpressionExp(positive(a), kAnd, division), kAnd, division);
  LambProjectionStage::Bound bound{};
  ASSIGN_OR_ASSERT_FAIL(Value, zero,
                        predicate->TryEvaluate(Row({Value(0)}), schema));
  auto stage = LambFilterStage::Match(predicate, schema, &bound.literals);
  ASSERT_TRUE(stage);
  bound.stage = *stage->predicate;
  DataChunk input(schema);
  input.Append(Row({Value(1)}));
  input.Append(Row({Value(0)}));

  for (bool jit : {false, true}) {
    if (jit) {
      if (!JitInt64Kernels::Available()) break;
      bound.kernel = JitInt64Kernels::CompileStage(bound.stage.program);
      ASSERT_TRUE(bound.kernel);
    }
    bool attempted = false;
    ASSIGN_OR_ASSERT_FAIL(ColumnVector, flags,
                          TestEvalBound(bound, input, schema, &attempted));

    EXPECT_EQ(attempted, jit);
    EXPECT_TRUE(flags.ValueAt(0).Truthy());
    EXPECT_EQ(flags.ValueAt(1), zero);
  }
}

TEST(HighProgramTest, DatePredicatesRebindDaysAndKeepSelectedNulls) {
  using enum BinaryOperation;
  const Schema schema("t", {Column("day", ValueType::kDate)});
  const auto day = ColumnValueExp("t.day");
  const auto before = [&](int64_t limit) {
    return BinaryExpressionExp(day, kLessThan,
                               ConstantValueExp(Value::DateFromDays(limit)));
  };
  DataChunk input(schema);
  for (auto value : {Value::DateFromDays(-1), Value(), Value::DateFromDays(0),
                     Value::DateFromDays(30)})
    input.Append(Row({value}));
  input.SetSelection(std::array<uint32_t, 5>{2, 1, 0, 3, 0});
  LambProjectionStage::Bound bound{};
  const auto stage = LambFilterStage::Match(before(0), schema);
  ASSERT_TRUE(stage);
  bound.stage = *stage->predicate;

  for (bool native : {false, true}) {
    if (native) {
      if (!JitInt64Kernels::Available()) break;
      bound.kernel = JitInt64Kernels::CompileStage(bound.stage.program);
      ASSERT_TRUE(bound.kernel);
    }
    for (int64_t limit : {-1, 0, 1, 31}) {
      const auto predicate = before(limit);
      ASSERT_EQ(LambFilterStage::Match(predicate, schema, &bound.literals),
                stage);
      bool attempted = false;
      ASSIGN_OR_ASSERT_FAIL(ColumnVector, flags,
                            TestEvalBound(bound, input, schema, &attempted));

      EXPECT_EQ(attempted, native);
      for (size_t i = 0; i < input.Size(); ++i) {
        ASSIGN_OR_ASSERT_FAIL(Value, expected,
                              predicate->TryEvaluate(input.RowAt(i), schema));
        EXPECT_EQ(flags.ValueAt(i), expected);
      }
    }
  }
  EXPECT_FALSE(LambFilterStage::Match(
      BinaryExpressionExp(day, kEquals, ConstantValueExp(Value(0))), schema));
  const auto shifted = LambProjectionStage::Match(
      0, BinaryExpressionExp(day, kAdd, ConstantValueExp(Value(1))), schema);
  ASSERT_TRUE(shifted);
  EXPECT_EQ(shifted->program.code.back().type, ValueType::kDate);
  EXPECT_FALSE(LambProjectionStage::Match(
      0, BinaryExpressionExp(day, kAdd, ConstantValueExp(Value(1.0))), schema));
}

TEST(HighProgramTest, UnaryStagesMatchAstOnSelectedRows) {
  TestTileBindPool tile_bind_pool;
  using enum UnaryOperation;
  const Schema schema(
      "t", {Column("i", ValueType::kInt64), Column("d", ValueType::kDouble)});
  DataChunk rows(schema);
  rows.Append(Row({Value(), Value()}));
  rows.Append(Row({Value(0), Value(-0.0)}));
  rows.Append(Row({Value(1), Value(0.0)}));
  rows.Append(Row({Value(2), Value(-0.25)}));
  rows.Append(Row({Value(-1), Value(std::numeric_limits<double>::infinity())}));
  rows.Append(
      Row({Value(INT64_MIN), Value(std::numeric_limits<double>::quiet_NaN())}));

  for (auto op : {kMinus, kBitwiseNot, kIsNull, kIsNotNull, kNot, kIsTrue,
                  kIsFalse, kIsNotTrue, kIsNotFalse}) {
    for (bool fp : {false, true}) {
      SCOPED_TRACE(static_cast<int>(op));
      SCOPED_TRACE(fp ? "DOUBLE" : "INT64");
      const auto expr =
          UnaryExpressionExp(ColumnValueExp(fp ? "t.d" : "t.i"), op);
      auto item = LambProjectionStage::Match(0, expr, schema);
      auto filter = LambFilterStage::Match(expr, schema);
      if (fp && op != kMinus && op != kIsNull && op != kIsNotNull) {
        EXPECT_FALSE(item);
        EXPECT_FALSE(filter);
        continue;
      }
      ASSERT_TRUE(item);
      const auto type =
          fp && op == kMinus ? ValueType::kDouble : ValueType::kInt64;
      ASSERT_TRUE(item->program.Valid());
      ASSERT_EQ(item->program.code.size(), 2U);
      EXPECT_EQ(
          item->program.code.back(),
          (LambScalar::Inst{LambScalar::Kind::kUnary, 0, 0, {}, type, op}));
      ASSERT_TRUE(filter);
      if (item->program.IsPredicate()) {
        EXPECT_EQ(*filter->predicate, *item);
      } else {
        const auto& predicate = filter->predicate->program;
        ASSERT_TRUE(predicate.IsPredicate());
        ASSERT_EQ(predicate.code.size(), 4U);
        EXPECT_EQ(predicate.code[1], item->program.code[1]);
        EXPECT_EQ(predicate.code[2].type, type);
        EXPECT_EQ(predicate.code.back().op, BinaryOperation::kNotEquals);
      }

      std::vector<uint32_t> safe, errors;
      for (uint32_t i = 0; i < rows.Size(); ++i) {
        const auto ast = expr->TryEvaluate(rows.RowAt(i), schema);
        (ast.HasValue() ? safe : errors).push_back(i);
      }
      std::ranges::reverse(safe);
      safe.push_back(1);
      auto input = rows;
      LambProjectionStage::Bound bound{*item, {}, {}};
      for (bool jit : {false, true}) {
        if (jit) {
          if (!JitInt64Kernels::Available()) break;
          bound.kernel = JitInt64Kernels::CompileStage(item->program);
          ASSERT_TRUE(bound.kernel);
        }
        bool attempted = false;
        input.SetSelection(safe);
        ASSIGN_OR_ASSERT_FAIL(ColumnVector, values,
                              TestEvalBound(bound, input, schema, &attempted));

        EXPECT_EQ(attempted, jit);
        ASSERT_EQ(values.Size(), safe.size());
        for (size_t i = 0; i < safe.size(); ++i) {
          ASSIGN_OR_ASSERT_FAIL(Value, expected,
                                expr->TryEvaluate(input.RowAt(i), schema));
          const auto actual = values.ValueAt(i);
          ASSERT_EQ(actual, expected) << i;
          if (type == ValueType::kDouble && !expected.IsNull() &&
              expected.AsDouble() == 0.0)
            EXPECT_EQ(std::signbit(actual.AsDouble()),
                      std::signbit(expected.AsDouble()));
        }
        for (auto bad : errors) {
          input.SetSelection(std::array<uint32_t, 3>{1, bad, 0});
          const auto ast = expr->TryEvaluate(rows.RowAt(bad), schema);
          const auto result = TestEvalBound(bound, input, schema, &attempted);
          EXPECT_EQ(result.GetStatus(), ast.GetStatus());
          EXPECT_EQ(result.GetStatus().GetMessage(),
                    ast.GetStatus().GetMessage());
          EXPECT_EQ(attempted, jit);
        }
      }
    }
  }
}

void CheckBuiltinStage(const Schema& schema, DataChunk input,
                       const Expression& expr,
                       const std::vector<uint32_t>& safe,
                       const std::vector<uint32_t>& bad,
                       ScalarFunctionId direct = ScalarFunctionId::kUnknown,
                       ValueType result_type = ValueType::kDouble) {
  LambProjectionStage::Bound bound{};
  auto item = LambProjectionStage::Match(0, expr, schema, &bound.literals);
  ASSERT_TRUE(item);
  ASSERT_TRUE(item->program.Valid());
  if ((direct == ScalarFunctionId::kGreatest ||
       direct == ScalarFunctionId::kLeast) &&
      expr->AsFunctionCallExpression().Args().size() > 2) {
    const auto& root = item->program.code.back();
    ASSERT_EQ(root.kind, LambScalar::Kind::kCallBuiltin);
    EXPECT_EQ(root.builtin, direct);
    EXPECT_EQ(root.type, result_type);
    EXPECT_EQ(item->program.code[root.lhs].builtin, direct);
  } else if (direct != ScalarFunctionId::kUnknown) {
    const auto& args = expr->AsFunctionCallExpression().Args();
    const auto arity = args.size();
    const bool nested =
        arity == 2 && args[1]->Type() == TypeTag::kFunctionCallExp;
    const bool has_div_magic = (direct == ScalarFunctionId::kDiv ||
                                direct == ScalarFunctionId::kMod) &&
                               arity == 2 && result_type == ValueType::kInt64 &&
                               item->program.num_derived > 0;
    ASSERT_EQ(item->program.code.size(), arity + 1 + nested + has_div_magic);
    const uint32_t derived_prefix =
        (has_div_magic &&
         item->program.code[0].kind == LambScalar::Kind::kDerivedFrame)
            ? 1U
            : 0U;
    if (has_div_magic) {
      const auto& df = item->program.code[derived_prefix ? 0U : 2U];
      EXPECT_EQ(df.kind, LambScalar::Kind::kDerivedFrame);
      EXPECT_EQ(df.GetDerivedKind(), LambScalar::DerivedKind::kDivMagicI64);
    }
    EXPECT_EQ(item->program.code.back(),
              (LambScalar::Inst{LambScalar::Kind::kCallBuiltin,
                                derived_prefix,
                                arity == 2 ? 1U + nested + derived_prefix : 0U,
                                {},
                                result_type,
                                {},
                                direct,
                                static_cast<uint8_t>(arity)}));
    if (arity == 3) {
      EXPECT_EQ(item->program.extra_operands, (std::vector<uint32_t>{1U, 2U}));
    }
  } else if (expr->Type() == TypeTag::kUnaryExp) {
    ASSERT_EQ(item->program.code.back().kind, LambScalar::Kind::kUnary);
  } else if (expr->Type() == TypeTag::kColumnValue) {
    ASSERT_EQ(item->program.code.size(), 1U);
    ASSERT_EQ(item->program.code.back().kind, LambScalar::Kind::kInput);
  } else if (expr->Type() == TypeTag::kConstantValue) {
    ASSERT_EQ(item->program.code.back().kind, LambScalar::Kind::kFrameSlot);
  } else if (expr->Type() == TypeTag::kCastExp) {
    ASSERT_TRUE(LambScalar::IsCast(item->program.code.back().kind));
  } else if (expr->Type() == TypeTag::kInExp) {
    const auto& root = item->program.code.back();
    using Kind = LambScalar::Kind;
    const auto count = expr->AsInExpression().List().size();
    if (!count) {
      ASSERT_EQ(root.kind, Kind::kEmptyIn);
    } else if (root.kind != Kind::kInSet) {
      ASSERT_EQ(root.kind, Kind::kBinary);
      ASSERT_EQ(root.op,
                count == 1 ? BinaryOperation::kEquals : BinaryOperation::kOr);
    }
  } else if (expr->Type() == TypeTag::kBinaryExp) {
    ASSERT_EQ(item->program.code.back().kind, LambScalar::Kind::kBinary);
    ASSERT_EQ(item->program.code.back().op, expr->AsBinaryExpression().Op());
  } else if (expr->Type() == TypeTag::kFunctionCallExp &&
             expr->AsFunctionCallExpression().FuncId() ==
                 ScalarFunctionId::kNullif) {
    ASSERT_EQ(item->program.code.back().kind, LambScalar::Kind::kNullIf);
  } else {
    ASSERT_TRUE(item->program.HasShortCircuit());
  }
  bound.stage = *item;
  ASSERT_FALSE(safe.empty());
  TestTileBindPool tile_bind_pool;
  for (bool jit : {false, true}) {
    SCOPED_TRACE(jit ? "LLVM" : "C++");
    if (jit) {
      if (!JitInt64Kernels::Available()) break;
      std::vector<LambScalar::Input> init_views;
      std::vector<LambScalar::DecimalInput> init_decimals;
      ASSERT_TRUE(
          tile_bind_pool.Bind(input, *item, init_views, &init_decimals));
      const bool packed = HasPackedDecimal(init_decimals);
      const std::span<const LambScalar::DecimalInput> frame(init_decimals);
      const LambScalar::DecimalInputs frames =
          packed ? LambScalar::DecimalInputs(&frame, 1)
                 : LambScalar::DecimalInputs{};
      bound.kernel =
          JitInt64Kernels::CompileStage(item->program, nullptr, frames);
      ASSERT_TRUE(bound.kernel);
      bound.kernel_decimals = packed ? std::move(init_decimals)
                                     : std::vector<LambScalar::DecimalInput>{};
    }
    // A successful replay alone would hide a spurious kernel rejection.
    auto check_kernel = [&](uint64_t expected) {
      if (!jit) return;
      std::vector<LambScalar::Input> views;
      std::vector<LambScalar::DecimalInput> decimals;
      ASSERT_TRUE(tile_bind_pool.Bind(input, *item, views, &decimals));
      if (!HasPackedDecimal(decimals)) decimals.clear();
      ASSERT_EQ(decimals, bound.kernel_decimals);
      std::vector<int64_t> bits(input.Size());
      std::vector<uint64_t> nulls((input.Size() + 63U) / 64U);
      LambStageArena arena;
      EXPECT_EQ(bound.kernel->RunStage(views.data(), bound.literals.data(),
                                       input.Selection().data(), input.Size(),
                                       bits.data(), nulls.data(), nullptr,
                                       nullptr, nullptr, &arena),
                expected);
      ASSERT_SUCCESS(arena.GetStatus());
    };
    input.SetSelection(safe);
    check_kernel(safe.size());
    bool attempted = false;
    ASSIGN_OR_ASSERT_FAIL(ColumnVector, output,
                          TestEvalBound(bound, input, schema, &attempted));

    EXPECT_EQ(attempted, jit);
    ASSERT_EQ(output.Size(), safe.size());
    for (size_t i = 0; i < safe.size(); ++i) {
      ASSIGN_OR_ASSERT_FAIL(Value, ast,
                            expr->TryEvaluate(input.RowAt(i), schema));
      const auto value = output.ValueAt(i);
      ASSERT_EQ(value.type, ast.type);
      EXPECT_EQ(value, ast) << i;
      if (ast.type == ValueType::kNumeric) {
        const auto actual = value.AsNumeric(), expected = ast.AsNumeric();
        EXPECT_EQ(actual.RawHi(), expected.RawHi()) << i;
        EXPECT_EQ(actual.RawLo(), expected.RawLo()) << i;
        EXPECT_EQ(actual.Scale(), expected.Scale()) << i;
      }
      if (ast.type == ValueType::kDouble && ast.AsDouble() == 0.0)
        EXPECT_EQ(std::signbit(value.AsDouble()), std::signbit(ast.AsDouble()));
    }
    for (size_t i = 0; i < bad.size(); ++i) {
      input.SetSelection(std::array<uint32_t, 3>{safe.front(), bad[i],
                                                 bad[(i + 1) % bad.size()]});
      const auto ast = expr->TryEvaluate(input.RowAt(1), schema);
      ASSERT_FALSE(ast.HasValue());
      check_kernel(UINT64_MAX);

      const auto result = TestEvalBound(bound, input, schema, &attempted);

      EXPECT_EQ(attempted, jit);
      ASSERT_FALSE(result.HasValue());
      EXPECT_EQ(result.GetStatus(), ast.GetStatus());
      EXPECT_EQ(result.GetStatus().GetMessage(), ast.GetStatus().GetMessage());
    }
  }
}

TEST(HighProgramTest, RegexReplacementChecksSelectedPatternsAndBackreferences) {
  using enum ScalarFunctionId;
  for (const bool bytes : {false, true}) {
    const auto type = bytes ? ValueType::kBytes : ValueType::kVarChar;
    const Schema schema(
        "t", {Column("s", type), Column("p", type), Column("r", type)});
    auto text = [bytes](std::string_view s) {
      return bytes ? Value::Bytes(s) : Value(std::string(s));
    };
    DataChunk input(schema);
    input.Append(Row({text("é42a9"), text("([0-9]+)"), text(R"(<\1>)")}));
    input.Append(Row({text("abc"), text("["), text("invalid")}));
    input.Append(Row({text("abc"), text("a"), text(R"(\1)")}));
    input.Append(Row({text("abc"), text("b"), text("\\")}));
    input.Append(Row({Value(), text("["), text("\\")}));
    input.Append(Row({text("abc"), Value(), text("\\")}));
    input.Append(Row({text("abc"), text("["), Value()}));
    input.Append(Row({text("abc"), text("^(a)(bc)$"), text(R"(\2\1\0)")}));
    input.Append(Row({text(std::string_view("a\0b", 3)), text("b"),
                      text(std::string_view("\0x", 2))}));
    input.Append(Row({text("unchanged"), text("z"), text("")}));
    input.Append(Row({text("aaa"), text("a"), text("")}));
    input.Append(
        Row({text("repeat"), text("e"), text("expanded-replacement")}));

    for (auto id : {kRegexpReplace, kByteRegexpReplace}) {
      if (!bytes && id == kByteRegexpReplace) continue;
      const std::string name(ScalarFunctionName(id));
      SCOPED_TRACE(name);
      const auto s = ColumnValueExp("t.s");
      const auto expr = FunctionCallExp(
          name, {s, ColumnValueExp("t.p"), ColumnValueExp("t.r")});

      CheckBuiltinStage(schema, input, expr, {11, 0, 4, 5, 6, 7, 8, 9, 10, 0},
                        {1, 2, 3}, id, type);
      CheckBuiltinStage(schema, input, FunctionCallExp("iferror", {expr, s}),
                        {3, 1, 2, 7, 10, 11, 0, 2}, {});
    }
  }
}

TEST(HighProgramTest, RegexReplacementRebindsPatternAndRewriteTogether) {
  const Schema schema("t", {Column("s", ValueType::kVarChar)});
  DataChunk input(schema);
  input.Append(Row({Value("a12b")}));
  auto bind = [&](const char* pattern, const char* rewrite) {
    return FunctionCallExp(
        "regexp_replace",
        {ColumnValueExp("t.s"), ConstantValueExp(Value(pattern)),
         ConstantValueExp(Value(rewrite))});
  };
  for (bool jit : {false, true}) {
    if (jit && !JitInt64Kernels::Available()) break;
    LambProjectionStage::Bound bound{};
    auto item = LambProjectionStage::Match(0, bind("([0-9]+)", R"([\1])"),
                                           schema, &bound.literals);
    ASSERT_TRUE(item);
    bound.stage = *item;
    if (jit) {
      bound.kernel = JitInt64Kernels::CompileStage(item->program);
      ASSERT_TRUE(bound.kernel);
    }
    bool attempted = false;

    ASSIGN_OR_ASSERT_FAIL(ColumnVector, first,
                          TestEvalBound(bound, input, schema, &attempted));
    EXPECT_EQ(attempted, jit);
    LambLiteralFrame frame;
    auto next = LambProjectionStage::Match(0, bind("[ab]", "replacement"),
                                           schema, &frame);
    ASSERT_TRUE(next);
    ASSERT_EQ(*item, *next);
    bound.literals = std::move(frame);
    ASSIGN_OR_ASSERT_FAIL(ColumnVector, second,
                          TestEvalBound(bound, input, schema, &attempted));

    EXPECT_EQ(attempted, jit);
    EXPECT_EQ(first.ValueAt(0), Value("a[12]b"));
    EXPECT_EQ(second.ValueAt(0), Value("replacement12replacement"));
  }
}

TEST(HighProgramTest, RegexBuiltinsRespectMasksNullsAndRecovery) {
  using enum ScalarFunctionId;
  for (const bool bytes : {false, true}) {
    SCOPED_TRACE(bytes ? "BYTES" : "STRING");
    const auto type = bytes ? ValueType::kBytes : ValueType::kVarChar;
    const Schema schema("t", {Column("s", type), Column("p", type),
                              Column("r", ValueType::kInt64)});
    const auto s = ColumnValueExp("t.s"), p = ColumnValueExp("t.p"),
               r = ColumnValueExp("t.r");
    const auto text = [bytes](std::string_view value) {
      return bytes ? Value::Bytes(value) : Value(std::string(value));
    };
    DataChunk input(schema);
    input.Append(Row({text("é42a9"), text("([0-9]+)"), Value(2)}));
    input.Append(Row({text("abc"), text("["), Value(1)}));
    input.Append(Row({text("no digits"), text("[0-9]+"), Value(1)}));
    input.Append(Row({Value(), text("["), Value(1)}));
    input.Append(Row({text("abc"), Value(), Value(1)}));
    input.Append(Row({text("abc"), text("a(b)c"), Value()}));
    input.Append(Row({text("abc"), text("a(z)?bc"), Value(0)}));
    input.Append(Row({text(std::string_view("a\0b", 3)), text("b"), Value(1)}));

    input.Append(Row({text("abc"), text("a()bc"), Value(1)}));
    input.Append(Row(
        {text("a-long-string-for-borrowed-output"), text("(.+)"), Value(3)}));

    for (auto id : {kRegexpContains, kRegexpMatch, kByteRegexpMatch,
                    kRegexpInstr, kByteRegexpInstr, kRegexpExtract,
                    kByteRegexpExtract, kRegexpSubstr}) {
      if (bytes && id == kRegexpContains) continue;
      if (!bytes && (id == kByteRegexpMatch || id == kByteRegexpInstr ||
                     id == kByteRegexpExtract))
        continue;
      const std::string name(ScalarFunctionName(id));
      SCOPED_TRACE(name);
      const bool slice = id == kRegexpExtract || id == kByteRegexpExtract ||
                         id == kRegexpSubstr;
      const auto result = slice ? type : ValueType::kInt64;
      const auto expr = FunctionCallExp(name, {s, p});

      CheckBuiltinStage(schema, input, expr, {7, 0, 2, 3, 4, 5, 6, 0, 8, 9},
                        {1}, id, result);
      CheckBuiltinStage(schema, input, FunctionCallExp("nulliferror", {expr}),
                        {1, 0, 6, 2, 1, 5, 7, 8, 9}, {});
      if (slice || id == kRegexpInstr || id == kByteRegexpInstr)
        CheckBuiltinStage(schema, input, FunctionCallExp(name, {s, p, r}),
                          {7, 0, 2, 3, 4, 5, 0, 8, 9}, {1, 6}, id, result);
    }
  }
}

TEST(HighProgramTest, CalendarUnitsPreserveNullDefaultsAndErrors) {
  if (!StageEvalEnabled()) GTEST_SKIP();
  using enum ValueType;
  using Id = ScalarFunctionId;
  const Schema schema(
      "t", {Column("a", kDate), Column("b", kDate), Column("part", kVarChar),
            Column("weekday", kVarChar)});
  const auto a = ColumnValueExp("t.a"), b = ColumnValueExp("t.b");
  const auto part = ColumnValueExp("t.part"),
             weekday = ColumnValueExp("t.weekday");
  const auto unit = FunctionCallExp("lower", {part});
  const auto leap = Value::Date("2024-02-29"), jan = Value::Date("2023-01-01");
  DataChunk rows(schema);
  rows.Append(Row({leap, jan, Value("MONTH"), Value("THU")}));
  rows.Append(Row({jan, leap, Value("quarter"), Value("Friday")}));
  rows.Append(Row({leap, jan, Value(), Value()}));
  rows.Append(Row({Value(), jan, Value("bad"), Value("bad")}));
  rows.Append(Row({leap, Value(), Value("bad"), Value("bad")}));
  rows.Append(Row({jan, leap, Value("bad"), Value("bad")}));
  const std::vector<uint32_t> safe{1, 0, 3, 2, 1}, all{4, 1, 2, 0, 5, 3, 0};

  const auto trunc = FunctionCallExp("date_trunc", {a, unit});
  const auto last = FunctionCallExp("last_day", {a, unit});
  const auto next = FunctionCallExp("next_day", {a, weekday});
  const auto diff = FunctionCallExp("date_diff", {a, b, unit});
  CheckBuiltinStage(schema, rows, trunc, safe, {5, 4}, Id::kDateTrunc, kDate);
  CheckBuiltinStage(schema, rows, last, safe, {5, 4}, Id::kLastDay, kDate);
  CheckBuiltinStage(schema, rows, next, safe, {5, 4}, Id::kNextDay, kDate);
  CheckBuiltinStage(schema, rows,
                    BinaryExpressionExp(diff, BinaryOperation::kAdd,
                                        ConstantValueExp(Value(0))),
                    {4, 1, 2, 0, 3, 1}, {5});
  for (const auto& expr : {trunc, last, next, diff}) {
    CheckBuiltinStage(schema, rows, FunctionCallExp("nulliferror", {expr}), all,
                      {});
  }
  // Even a qualified column in a unit position denotes the name token.
  for (const auto& token : {FunctionCallExp("date_trunc", {a, part}),
                            FunctionCallExp("last_day", {a, part}),
                            FunctionCallExp("date_diff", {a, b, part})})
    EXPECT_FALSE(LambProjectionStage::Match(0, token, schema));
}

TEST(HighProgramTest, CalendarThirdArgumentRebindsWithoutRecompilation) {
  if (!StageEvalEnabled()) GTEST_SKIP();
  const Schema schema(
      "t", {Column("a", ValueType::kDate), Column("b", ValueType::kDate)});
  const auto diff = [](const char* unit) {
    return FunctionCallExp("date_diff",
                           {ColumnValueExp("t.a"), ColumnValueExp("t.b"),
                            ConstantValueExp(Value(unit))});
  };
  DataChunk rows(schema);
  rows.Append(Row({Value::Date("2024-02-29"), Value::Date("2024-01-01")}));
  rows.Append(Row({Value(), Value::Date("2024-01-01")}));
  rows.SetSelection(std::array<uint32_t, 3>{0, 1, 0});
  LambProjectionStage::Bound bound{};
  auto item =
      LambProjectionStage::Match(0, diff("month"), schema, &bound.literals);
  ASSERT_TRUE(item);
  LambLiteralFrame other;
  auto rebound = LambProjectionStage::Match(0, diff("day"), schema, &other);
  ASSERT_TRUE(rebound);
  ASSERT_EQ(item->program, rebound->program);
  bound.stage = *item;
  for (bool native : {false, true}) {
    if (native) {
      if (!JitInt64Kernels::Available()) break;
      bound.kernel = JitInt64Kernels::CompileStage(bound.stage.program);
      ASSERT_TRUE(bound.kernel);
    }
    bool attempted = false;

    ASSIGN_OR_ASSERT_FAIL(ColumnVector, months,
                          TestEvalBound(bound, rows, schema, &attempted));
    EXPECT_EQ(attempted, native);
    std::swap(bound.literals, other);
    ASSIGN_OR_ASSERT_FAIL(ColumnVector, days,
                          TestEvalBound(bound, rows, schema, &attempted));
    std::swap(bound.literals, other);

    EXPECT_EQ(attempted, native);
    EXPECT_TRUE(months.ValueAt(1).IsNull());
    EXPECT_TRUE(days.ValueAt(1).IsNull());
    for (size_t lane : {0U, 2U}) {
      EXPECT_EQ(months.ValueAt(lane), Value(1));
      EXPECT_EQ(days.ValueAt(lane), Value(59));
    }
  }
}

TEST(HighProgramTest, CaseIfAndFilterUseTheSameValueTruthiness) {
  using enum ValueType;
  const auto condition = ColumnValueExp("t.c");
  const auto one = ConstantValueExp(Value(1));
  const auto zero = ConstantValueExp(Value(0));
  const auto checked = BinaryExpressionExp(one, BinaryOperation::kModulo,
                                           ColumnValueExp("t.divisor"));
  const auto choose = CaseExpressionExp({{condition, one}}, zero);
  const auto guarded = FunctionCallExp("if", {condition, checked, one});
  const std::vector<uint32_t> order{3, 0, 2, 1, 4, 3};
  const auto check = [&](ValueType type, Value a, Value b, Value c) {
    SCOPED_TRACE(static_cast<int>(type));
    const Schema schema("t", {Column("c", type), Column("divisor", kInt64)});
    DataChunk input(schema);
    input.Append(Row({Value(), Value(0)}));
    input.Append(Row({a, Value(a.Truthy() ? 1 : 0)}));
    input.Append(Row({b, Value(b.Truthy() ? 1 : 0)}));
    input.Append(Row({c, Value(1)}));
    input.Append(Row({c, Value(0)}));

    CheckBuiltinStage(schema, input, choose, order, {});
    CheckBuiltinStage(schema, input, guarded, {3, 0, 2, 1, 3}, {4});
    LambLiteralFrame literals;
    const auto filter = LambFilterStage::Match(condition, schema, &literals);
    ASSERT_TRUE(filter);
    LambProjectionStage::Bound bound{*filter->predicate, literals, {}};
    ASSERT_TRUE(bound.stage.program.IsPredicate());
    input.SetSelection(order);
    for (bool jit : {false, true}) {
      if (jit) {
        if (!JitInt64Kernels::Available()) break;
        bound.kernel = JitInt64Kernels::CompileStage(bound.stage.program);
        ASSERT_TRUE(bound.kernel);
      }
      bool attempted = false;
      ASSIGN_OR_ASSERT_FAIL(ColumnVector, flags,
                            TestEvalBound(bound, input, schema, &attempted));

      EXPECT_EQ(attempted, jit);
      ASSERT_EQ(flags.Size(), input.Size());
      for (size_t i = 0; i < input.Size(); ++i)
        EXPECT_EQ(flags.ValueAt(i).Truthy(), input.RowAt(i)[0].Truthy()) << i;
    }
  };

  check(kInt64, Value(0), Value(2), Value(INT64_MIN));
  check(kDouble, Value(0.0), Value(-0.0),
        Value(std::numeric_limits<double>::quiet_NaN()));
  check(kNumeric, Value::Numeric(Numeric128::Zero(7)),
        Value::Numeric(Numeric128::FromInt64(1, 3)),
        Value::Numeric(Numeric128::FromInt64(-1, 3)));
  check(kVarChar, Value(""), Value("false"), Value("0"));
  check(kBytes, Value::Bytes(""), Value::Bytes("false"), Value::Bytes("0"));
  check(kDate, Value::DateFromDays(0), Value::DateFromDays(-1),
        Value::DateFromDays(1));
}

TEST(HighProgramTest, PredicateBranchesKeepUnknownAndMaskCheckedErrors) {
  using enum BinaryOperation;
  const Schema schema(
      "t", {Column("n", ValueType::kInt64), Column("d", ValueType::kInt64)});
  const auto n = ColumnValueExp("t.n"), d = ColumnValueExp("t.d");
  const auto one = ConstantValueExp(Value(1)),
             zero = ConstantValueExp(Value(0));
  const auto missing = ConstantValueExp(Value());
  const auto positive = BinaryExpressionExp(n, kGreaterThan, zero);
  const auto checked =
      BinaryExpressionExp(BinaryExpressionExp(one, kModulo, d), kEquals, zero);
  DataChunk input(schema);
  input.Append(Row({Value(1), Value(1)}));
  input.Append(Row({Value(0), Value(0)}));
  input.Append(Row({Value(), Value(0)}));
  input.Append(Row({Value(1), Value(0)}));
  input.Append(Row({Value(1), Value(2)}));
  input.Append(Row({Value(1), Value()}));
  input.Append(Row({Value(), Value(1)}));

  // A NULL condition skips the THEN arm, while a NULL first argument
  // requires IFNULL to evaluate its fallback. FALSE is already a value.
  for (const auto& expr :
       {CaseExpressionExp({{positive, checked}}, nullptr),
        FunctionCallExp("if", {positive, checked, missing}),
        FunctionCallExp("if", {positive, checked, positive})})
    CheckBuiltinStage(schema, input, expr, {5, 2, 1, 4, 0, 6, 1}, {3});
  for (const auto& expr :
       {FunctionCallExp("ifnull", {positive, checked}),
        FunctionCallExp("coalesce", {missing, positive, checked})})
    CheckBuiltinStage(schema, input, expr, {6, 3, 1, 4, 0, 5, 3}, {2});

  const auto recover = FunctionCallExp("iferror", {checked, positive});
  const auto nullable = FunctionCallExp("nulliferror", {checked});
  for (const auto& expr :
       {recover, nullable, FunctionCallExp("iserror", {checked}),
        FunctionCallExp("iferror", {checked, missing}),
        FunctionCallExp("coalesce", {nullable, positive})})
    CheckBuiltinStage(schema, input, expr, {5, 1, 2, 3, 0, 4, 6, 2}, {});

  for (const auto& expr :
       {recover, nullable, CaseExpressionExp({{positive, checked}}, nullptr),
        FunctionCallExp("ifnull", {positive, checked})}) {
    auto stage = LambProjectionStage::Match(0, expr, schema);
    ASSERT_TRUE(stage);
    ASSERT_TRUE(stage->program.IsPredicate());
    ASSERT_TRUE(stage->program.code.back().predicate_result);
    stage->program.code.back().predicate_result = false;
    EXPECT_FALSE(stage->program.Valid());
  }

  CheckBuiltinStage(schema, input,
                    FunctionCallExp("if", {positive, checked,
                                           CastExpressionExp(missing, "BOOL")}),
                    {5, 1, 0, 2}, {3});
  for (const auto& fallback : {one, CastExpressionExp(missing, "INT64")})
    EXPECT_FALSE(LambProjectionStage::Match(
        0, FunctionCallExp("if", {positive, checked, fallback}), schema));
}

TEST(HighProgramTest, TextBoolCastsKeepPredicateAndMaskInvalidRows) {
  const Schema schema("t", {Column("s", ValueType::kVarChar)});
  const auto s = ColumnValueExp("t.s");
  const auto strict = CastExpressionExp(s, "BOOL");
  const auto safe = CastExpressionExp(s, "BOOLEAN", true);
  DataChunk input(schema);
  for (auto v : {Value(" True\t"), Value("F"), Value("1"), Value("0"), Value(),
                 Value("2"), Value(""), Value(std::string("t\0", 2)),
                 Value(" fAlSe "), Value("T")})
    input.Append(Row({v}));
  const std::vector<uint32_t> all{5, 0, 9, 4, 2, 6, 7, 8, 1, 3, 5};

  for (const auto& expr : {strict, safe}) {
    const auto item = LambProjectionStage::Match(0, expr, schema);
    ASSERT_TRUE(item);
    EXPECT_TRUE(item->program.IsPredicate());
  }
  CheckBuiltinStage(schema, input, strict, {0, 9, 4, 2, 8, 1, 3, 0}, {5, 6, 7});
  CheckBuiltinStage(schema, input, safe, all, {});
  // The two conversions have the same input, result word and SAFE mode.
  // Alternate them to exercise the code cache with different semantics.
  const auto integer = CastExpressionExp(s, "INT64", true);
  CheckBuiltinStage(schema, input, integer, all, {});
  CheckBuiltinStage(schema, input, safe, all, {});
  CheckBuiltinStage(schema, input, CastExpressionExp(strict, "BOOL", true),
                    {1, 0, 4, 8, 9}, {5, 6, 7});
  const auto valid = UnaryExpressionExp(safe, UnaryOperation::kIsNotNull);
  CheckBuiltinStage(schema, input, FunctionCallExp("if", {valid, strict, safe}),
                    all, {});
  CheckBuiltinStage(schema, input, FunctionCallExp("iserror", {strict}), all,
                    {});
}

TEST(HighProgramTest, NumericBoolCastsKeepUnknownAndOperandFailures) {
  const Schema schema(
      "t", {Column("i", ValueType::kInt64), Column("d", ValueType::kDouble),
            Column("n", ValueType::kNumeric)});
  const auto i = ColumnValueExp("t.i");
  const auto sum =
      BinaryExpressionExp(i, BinaryOperation::kAdd, ConstantValueExp(Value(1)));
  DataChunk input(schema);
  input.Append(
      Row({Value(0), Value(-0.0), Value::Numeric(Numeric128::Zero(3))}));
  input.Append(Row({Value(-2), Value(std::numeric_limits<double>::quiet_NaN()),
                    Value::Numeric(Numeric128::FromInt64(-1, 3))}));
  input.Append(Row({Value(), Value(), Value()}));
  input.Append(Row({Value(INT64_MAX), Value(0.125),
                    Value::Numeric(Numeric128::FromInt64(2))}));

  for (const auto& child : {i, ColumnValueExp("t.d"), ColumnValueExp("t.n"),
                            ConstantValueExp(Value())}) {
    const auto cast = CastExpressionExp(child, "BOOL");
    const auto item = LambProjectionStage::Match(0, cast, schema);
    ASSERT_TRUE(item);
    EXPECT_TRUE(item->program.IsPredicate());
    CheckBuiltinStage(schema, input,
                      UnaryExpressionExp(cast, UnaryOperation::kNot),
                      {2, 1, 0, 3, 1}, {});
  }
  const auto safe = CastExpressionExp(sum, "BOOLEAN", true);
  CheckBuiltinStage(schema, input,
                    UnaryExpressionExp(safe, UnaryOperation::kNot),
                    {0, 2, 1, 0}, {3});
}

TEST(HighProgramTest, ExplicitNumericCastLeavesPredicateDomain) {
  Column flag("b", ValueType::kInt64);
  flag.SetBool(true);
  const Schema schema("t", {flag, Column("x", ValueType::kInt64)});
  const auto b = ColumnValueExp("t.b"), x = ColumnValueExp("t.x");
  const auto one = ConstantValueExp(Value(1));
  const auto checked =
      BinaryExpressionExp(BinaryExpressionExp(x, BinaryOperation::kAdd, one),
                          BinaryOperation::kGreaterThan, one);
  DataChunk input(schema);
  input.Append(Row({Value(0), Value(-1)}));
  input.Append(Row({Value(1), Value(3)}));
  input.Append(Row({Value(), Value()}));
  input.Append(Row({Value(1), Value(INT64_MAX)}));

  for (auto type : {"INT64", "FLOAT64", "NUMERIC(5,2)"}) {
    SCOPED_TRACE(type);
    for (bool safe : {false, true}) {
      const auto cast = CastExpressionExp(checked, type, safe);
      const auto item = LambProjectionStage::Match(0, cast, schema);
      ASSERT_TRUE(item);
      EXPECT_FALSE(item->program.IsPredicate());
      CheckBuiltinStage(schema, input, cast, {2, 1, 0, 1}, {3});
      CheckBuiltinStage(schema, input, CastExpressionExp(b, type, safe),
                        {2, 3, 0, 1, 0}, {});
    }
  }
  CheckBuiltinStage(schema, input,
                    BinaryExpressionExp(CastExpressionExp(checked, "INT64"),
                                        BinaryOperation::kAdd, one),
                    {1, 2, 0, 1}, {3});
  EXPECT_FALSE(LambProjectionStage::Match(0, CastExpressionExp(checked, "DATE"),
                                          schema));
}

TEST(HighProgramTest, SharedBoolInputsKeepCastDomainInEitherOutputOrder) {
  Column flag("b", ValueType::kInt64);
  flag.SetBool(true);
  const Schema schema("t", {flag});
  const auto b = ColumnValueExp("t.b");
  LambProjectionStage::Bound cast{}, missing{};
  auto x = LambProjectionStage::Match(0, CastExpressionExp(b, "INT64"), schema,
                                      &cast.literals);
  auto y = LambProjectionStage::Match(
      1, UnaryExpressionExp(b, UnaryOperation::kIsNull), schema,
      &missing.literals);
  ASSERT_TRUE(x && y);
  cast.stage = *x;
  missing.stage = *y;

  for (bool reverse : {false, true}) {
    const LambProjectionStage::Bound* items[] = {reverse ? &missing : &cast,
                                                 reverse ? &cast : &missing};
    const auto dag = LambProjectionStage::Merge(items);

    ASSERT_TRUE(dag);
    const auto& program = dag->stage.program;
    ASSERT_EQ(program.outputs.size(), 2U);
    const auto& converted = program.code[program.outputs[reverse ? 1 : 0]];
    EXPECT_TRUE(LambScalar::Predicate(program.code[converted.lhs]));
    EXPECT_FALSE(LambScalar::Predicate(converted));
    if (JitInt64Kernels::Available())
      EXPECT_TRUE(JitInt64Kernels::CompileStage(program));
  }
}

TEST(HighProgramTest, BooleanColumnArmsKeepTheirDomainAcrossRecovery) {
  TestTileBindPool tile_bind_pool;
  Column flag("b", ValueType::kInt64);
  flag.SetBool(true);
  const Schema schema("t", {flag, Column("d", ValueType::kInt64)});
  const auto b = ColumnValueExp("t.b"), d = ColumnValueExp("t.d");
  const auto zero = ConstantValueExp(Value(0));
  const auto checked =
      BinaryExpressionExp(BinaryExpressionExp(ConstantValueExp(Value(1)),
                                              BinaryOperation::kModulo, d),
                          BinaryOperation::kEquals, zero);
  DataChunk input(schema);
  input.Append(Row({Value(0), Value(0)}));
  input.Append(Row({Value(1), Value(0)}));
  input.Append(Row({Value(), Value(1)}));
  input.Append(Row({Value(), Value(0)}));
  input.Append(Row({Value(1), Value()}));

  const auto choose = FunctionCallExp("ifnull", {b, checked});
  CheckBuiltinStage(schema, input, choose, {2, 0, 1, 4, 0}, {3});
  CheckBuiltinStage(schema, input, FunctionCallExp("ifnull", {checked, b}),
                    {2, 4, 2}, {1});
  for (const auto& expr : {FunctionCallExp("iferror", {checked, b}),
                           FunctionCallExp("nulliferror", {b}),
                           CaseExpressionExp({{b, b}}, nullptr)})
    CheckBuiltinStage(schema, input, expr, {3, 1, 2, 0, 4, 1}, {});

  EXPECT_FALSE(
      LambProjectionStage::Match(0, FunctionCallExp("ifnull", {b, d}), schema));
  LambProjectionStage::Bound bound{};
  auto item = LambProjectionStage::Match(0, choose, schema, &bound.literals);
  ASSERT_TRUE(item);
  ASSERT_TRUE(item->program.IsPredicate());
  ASSERT_TRUE(item->program.code.front().predicate_result);
  DataChunk invalid(schema);
  invalid.Append(Row({Value(2), Value(0)}));
  std::vector<LambScalar::Input> views;
  EXPECT_FALSE(tile_bind_pool.Bind(invalid, *item, views));
  bound.stage = *item;
  bound.kernel = JitInt64Kernels::CompileStage(item->program);
  bool attempted = false;
  ASSIGN_OR_ASSERT_FAIL(ColumnVector, output,
                        TestEvalBound(bound, invalid, schema, &attempted));
  EXPECT_FALSE(attempted);
  EXPECT_EQ(output.ValueAt(0), Value(2));
  item->program.code.front().predicate_result = false;
  EXPECT_FALSE(item->program.Valid());
}

TEST(HighProgramTest, NumericOperandsKeepEveryDigitAndScale) {
  using enum BinaryOperation;
  const Schema schema(
      "t", {Column("a", ValueType::kNumeric), Column("b", ValueType::kNumeric),
            Column("i", ValueType::kInt64)});
  const auto a = ColumnValueExp("t.a"), b = ColumnValueExp("t.b"),
             i = ColumnValueExp("t.i");
  ASSIGN_OR_ASSERT_FAIL(Numeric128, large,
                        Numeric128::Parse("9007199254740993.000000001"));
  ASSIGN_OR_ASSERT_FAIL(Numeric128, negative,
                        Numeric128::Parse("-9007199254740993.000000002"));
  ASSIGN_OR_ASSERT_FAIL(Numeric128, small, Numeric128::Parse("-1.200", 38, 3));
  const auto two = Value::Numeric(Numeric128::FromInt64(2));
  const auto zero = Value::Numeric(Numeric128::Zero(6));
  const auto literal = ConstantValueExp(Value::Numeric(negative));
  DataChunk input(schema);
  input.Append(
      Row({Value::Numeric(large), two, Value(INT64_C(9007199254740993))}));
  input.Append(Row({Value::Numeric(small), Value::Numeric(small), Value(-1)}));
  input.Append(Row({Value(), two, Value(INT64_MIN)}));
  input.Append(Row({two, Value(), Value()}));
  input.Append(Row({Value(), Value(), Value(INT64_MAX)}));
  input.Append(Row({two, zero, Value(0)}));
  const std::vector<uint32_t> all{1, 0, 2, 5, 4, 3, 0};

  CheckBuiltinStage(schema, input, literal, all, {});
  for (auto op : {kAdd, kSubtract, kMultiply, kEquals, kLessThan, kGreaterThan,
                  kIsDistinctFrom, kIsNotDistinctFrom}) {
    auto expr = BinaryExpressionExp(a, op, b);
    SCOPED_TRACE(expr->ToString());
    CheckBuiltinStage(schema, input, expr, all, {});
  }
  CheckBuiltinStage(schema, input, BinaryExpressionExp(a, kDivide, b),
                    {0, 2, 1, 4, 3, 0}, {5});
  CheckBuiltinStage(schema, input, BinaryExpressionExp(a, kAdd, literal), all,
                    {});
  for (auto expr :
       {BinaryExpressionExp(a, kEquals, i),
        BinaryExpressionExp(i, kLessThan, a),
        BinaryExpressionExp(i, kSubtract, a), BinaryExpressionExp(a, kAdd, i),
        CastExpressionExp(i, "NUMERIC"), CastExpressionExp(i, "NUMERIC", true),
        UnaryExpressionExp(a, UnaryOperation::kMinus),
        UnaryExpressionExp(a, UnaryOperation::kIsNull),
        UnaryExpressionExp(a, UnaryOperation::kIsNotNull)}) {
    SCOPED_TRACE(expr->ToString());
    CheckBuiltinStage(schema, input, expr, all, {});
  }
  for (auto expr :
       {FunctionCallExp("nullif", {a, b}), FunctionCallExp("nullif", {a, i}),
        FunctionCallExp("nullif", {i, a}),
        FunctionCallExp("nullif", {a, literal})})
    CheckBuiltinStage(schema, input, expr, all, {});
  CheckBuiltinStage(
      schema, input,
      FunctionCallExp("nullif", {a, BinaryExpressionExp(a, kDivide, b)}),
      {0, 1, 2, 3, 4}, {5});
  CheckBuiltinStage(schema, input, BinaryExpressionExp(a, kModulo, b),
                    {0, 1, 2, 3, 4}, {5});
  using F = ScalarFunctionId;
  for (const auto& [name, id] :
       std::vector<std::pair<std::string, F>>{{"abs", F::kAbs},
                                              {"sign", F::kSign},
                                              {"ceil", F::kCeil},
                                              {"ceiling", F::kCeiling},
                                              {"floor", F::kFloor}}) {
    SCOPED_TRACE(name);
    CheckBuiltinStage(schema, input, FunctionCallExp(name, {a}), all, {}, id,
                      ValueType::kNumeric);
  }
}

TEST(HighProgramTest, NumericBranchesMaskAndRecoverCheckedArithmetic) {
  using enum BinaryOperation;
  const Schema schema("t", {Column("a", ValueType::kNumeric),
                            Column("b", ValueType::kNumeric)});
  const auto a = ColumnValueExp("t.a"), b = ColumnValueExp("t.b");
  const auto sum = BinaryExpressionExp(a, kAdd, b);
  const auto ratio = BinaryExpressionExp(a, kDivide, b);
  const auto positive = BinaryExpressionExp(
      b, kGreaterThan, ConstantValueExp(Value::Numeric(Numeric128::Zero())));
  ASSIGN_OR_ASSERT_FAIL(
      Numeric128, max,
      Numeric128::Parse("99999999999999999999999999999.999999999"));
  const auto one = Value::Numeric(Numeric128::FromInt64(1));
  DataChunk input(schema);
  input.Append(Row({Value::Numeric(max), one}));
  input.Append(Row({one, Value::Numeric(Numeric128::Zero())}));
  input.Append(Row({Value(), one}));
  input.Append(Row({one, Value::Numeric(Numeric128::FromInt64(-3))}));
  const std::vector<uint32_t> all{2, 1, 3, 0, 1};
  auto checked = FunctionCallExp("if", {positive, sum, ratio});

  CheckBuiltinStage(schema, input, checked, {2, 3, 2}, {0, 1});
  for (const auto& expr : {CaseExpressionExp({{positive, a}}, sum),
                           FunctionCallExp("if", {positive, ratio, a}),
                           FunctionCallExp("coalesce", {a, sum, b}),
                           FunctionCallExp("iferror", {checked, b}),
                           FunctionCallExp("iserror", {checked}),
                           FunctionCallExp("nulliferror", {checked})}) {
    SCOPED_TRACE(expr->ToString());
    CheckBuiltinStage(schema, input, expr, all, {});
  }
}

TEST(HighProgramTest, ConditionalNumericPromotionRetainsIntegerScale) {
  const Schema schema(
      "t", {Column("a", ValueType::kNumeric), Column("n", ValueType::kInt64)});
  const auto a = ColumnValueExp("t.a"), n = ColumnValueExp("t.n");
  const auto positive = BinaryExpressionExp(n, BinaryOperation::kGreaterThan,
                                            ConstantValueExp(Value(0)));
  const auto doubled = BinaryExpressionExp(n, BinaryOperation::kAdd, n);
  ASSIGN_OR_ASSERT_FAIL(Numeric128, exact,
                        Numeric128::Parse("9007199254740993.005", 38, 3));
  DataChunk input(schema);
  input.Append(Row({Value::Numeric(exact), Value(9)}));
  input.Append(Row({Value::Numeric(exact), Value(-2)}));
  input.Append(Row({Value(), Value(INT64_MAX)}));
  input.Append(Row({Value::Numeric(exact), Value()}));
  const std::vector<uint32_t> rows{0, 2, 3, 1, 0};
  for (const auto& expr :
       {CaseExpressionExp({{positive, n}}, a),
        FunctionCallExp("if", {positive, a, n}),
        FunctionCallExp("coalesce", {a, n}),
        FunctionCallExp("iferror", {doubled, a}),
        FunctionCallExp("if", {positive, a, ConstantValueExp(Value(0.5))}),
        CastExpressionExp(n, "NUMERIC")}) {
    SCOPED_TRACE(expr->ToString());
    CheckBuiltinStage(schema, input, expr, rows, {});
  }
}

TEST(HighProgramTest, XorValidatesRawWordsAfterBothChildrenRun) {
  using enum BinaryOperation;
  const Schema schema(
      "t", {Column("a", ValueType::kInt64), Column("b", ValueType::kInt64)});
  const auto a = ColumnValueExp("t.a"), b = ColumnValueExp("t.b");
  const auto zero = ConstantValueExp(Value(0));
  const auto missing = ConstantValueExp(Value());
  const auto exclusive = BinaryExpressionExp(a, kXor, b);
  DataChunk input(schema);
  std::vector<uint32_t> good, bad, all;
  const std::array<Value, 5> words{Value(), Value(0), Value(1), Value(-1),
                                   Value(2)};
  for (size_t i = 0; i < words.size(); ++i) {
    for (size_t j = 0; j < words.size(); ++j) {
      all.push_back(input.Size());
      (i < 3 && j < 3 ? good : bad).push_back(input.Size());
      input.Append(Row({words[i], words[j]}));
    }
  }

  CheckBuiltinStage(schema, input, exclusive, good, bad);
  CheckBuiltinStage(schema, input, BinaryExpressionExp(missing, kXor, b),
                    {0, 1, 2}, {3, 4});
  CheckBuiltinStage(schema, input, FunctionCallExp("iserror", {exclusive}), all,
                    {});
  CheckBuiltinStage(schema, input, BinaryExpressionExp(zero, kAnd, exclusive),
                    all, {});
  // An invalid left word must not preempt division by zero on the right.
  const auto quotient =
      BinaryExpressionExp(ConstantValueExp(Value(1)), kDivide, b);
  const auto positive = BinaryExpressionExp(quotient, kGreaterThan, zero);
  CheckBuiltinStage(schema, input, BinaryExpressionExp(a, kXor, positive),
                    {2, 5, 12}, {16, 21, 17});
  EXPECT_FALSE(LambProjectionStage::Match(
      0, BinaryExpressionExp(a, kXor, quotient), schema));
}

TEST(HighProgramTest, DateTextCastsRespectMasksAndChildErrors) {
  const Schema schema("t", {Column("s", ValueType::kVarChar)});
  const auto s = ColumnValueExp("t.s");
  const auto strict = CastExpressionExp(s, "DATE");
  const auto safe = CastExpressionExp(s, "DATE", true);
  const auto fallback = ConstantValueExp(Value::Date("1970-01-01"));
  DataChunk input(schema);
  for (auto value :
       {Value("2024-02-29"), Value("2023-02-29"), Value(), Value("0001-01-01"),
        Value("not a date"), Value("2000-02-29 23:59:59"),
        Value(std::string("1970-01-01\0", 11))})
    input.Append(Row({value}));
  const std::vector<uint32_t> all{4, 2, 0, 6, 3, 1, 5, 0};

  CheckBuiltinStage(schema, input, strict, {5, 0, 3, 2, 0}, {1, 4, 6});
  CheckBuiltinStage(schema, input, safe, all, {});
  CheckBuiltinStage(schema, input,
                    FunctionCallExp("iferror", {strict, fallback}), all, {});
  CheckBuiltinStage(
      schema, input,
      FunctionCallExp("if", {UnaryExpressionExp(safe, UnaryOperation::kIsNull),
                             fallback, strict}),
      all, {});
  CheckBuiltinStage(schema, input, CastExpressionExp(strict, "INT64", true),
                    {5, 0, 3, 2, 0}, {1, 4, 6});
  CheckBuiltinStage(
      schema, input,
      CastExpressionExp(ConstantValueExp(Value("2024-02-29 01:02:03")), "DATE"),
      all, {});
}

TEST(HighProgramTest, DateOffsetsCheckRangeBeforePublishingDays) {
  using enum BinaryOperation;
  const Schema schema(
      "t", {Column("d", ValueType::kDate), Column("n", ValueType::kInt64)});
  const auto d = ColumnValueExp("t.d"), n = ColumnValueExp("t.n");
  const auto plus = BinaryExpressionExp(d, kAdd, n);
  const auto minus = BinaryExpressionExp(d, kSubtract, n);
  DataChunk input(schema);
  const auto leap = Value::Date("2024-02-29");
  input.Append(Row({leap, Value(1)}));
  input.Append(Row({Value::DateFromDays(kDateMaxDays), Value(1)}));
  input.Append(Row({Value::DateFromDays(kDateMinDays), Value(1)}));
  input.Append(Row({Value(), Value(INT64_MIN)}));
  input.Append(Row({leap, Value()}));
  input.Append(Row({leap, Value(INT64_MAX)}));
  input.Append(Row({leap, Value(INT64_MIN)}));
  input.Append(Row({Value::DateFromDays(kDateMinDays), Value(-1)}));
  input.Append(Row({Value::DateFromDays(kDateMaxDays), Value(-1)}));
  const std::vector<uint32_t> all{8, 0, 7, 6, 2, 5, 1, 4, 3, 0};

  for (const auto& expr : {plus, BinaryExpressionExp(n, kAdd, d)})
    CheckBuiltinStage(schema, input, expr, {8, 0, 2, 4, 3, 0}, {1, 5, 6, 7});
  CheckBuiltinStage(schema, input, minus, {7, 1, 0, 3, 4, 7}, {2, 5, 6, 8});
  CheckBuiltinStage(schema, input,
                    BinaryExpressionExp(d, kSubtract, ConstantValueExp(leap)),
                    all, {});
  for (const auto& expr : {plus, minus}) {
    CheckBuiltinStage(schema, input, FunctionCallExp("iferror", {expr, d}), all,
                      {});
    CheckBuiltinStage(schema, input, FunctionCallExp("iserror", {expr}), all,
                      {});
  }
}

TEST(HighProgramTest, DateWordCastsDistinguishCivilAndStorageBounds) {
  const Schema schema(
      "t", {Column("i", ValueType::kInt64), Column("d", ValueType::kDate)});
  const auto i = ColumnValueExp("t.i"), d = ColumnValueExp("t.d");
  const int64_t first = Value::Date("0001-01-01").DateDays();
  DataChunk input(schema);
  for (int64_t days : {first, first - 1, kDateMinDays, kDateMaxDays,
                       kDateMaxDays + 1, INT64_MAX, INT64_MIN, int64_t{0}})
    input.Append(Row({Value(days), Value::DateFromDays(days)}));
  input.Append(Row({Value(), Value()}));
  const std::vector<uint32_t> all{8, 6, 3, 4, 7, 1, 2, 5, 0, 3};

  CheckBuiltinStage(schema, input, CastExpressionExp(i, "DATE"),
                    {8, 3, 0, 7, 3}, {1, 2, 4, 5, 6});
  CheckBuiltinStage(schema, input, CastExpressionExp(i, "DATE", true), all, {});
  const auto sum =
      BinaryExpressionExp(i, BinaryOperation::kAdd, ConstantValueExp(Value(1)));
  CheckBuiltinStage(schema, input, CastExpressionExp(sum, "DATE", true),
                    {8, 3, 0, 7, 1, 2, 4, 6}, {5});
  for (bool safe : {false, true}) {
    CheckBuiltinStage(schema, input, CastExpressionExp(d, "INT64", safe), all,
                      {});
    const auto identity = CastExpressionExp(d, "DATE", safe);
    CheckBuiltinStage(
        schema, input,
        BinaryExpressionExp(identity, BinaryOperation::kEquals, d), all, {});
  }
}

TEST(HighProgramTest, FullWidthIdentityCastsKeepTheOperandAndItsErrors) {
  const Schema schema(
      "t", {Column("i", ValueType::kInt64), Column("d", ValueType::kDouble)});
  const auto i = ColumnValueExp("t.i"), d = ColumnValueExp("t.d");
  DataChunk input(schema);
  input.Append(Row({Value(INT64_MIN), Value(-0.0)}));
  input.Append(Row({Value(), Value()}));
  input.Append(
      Row({Value(INT64_MAX), Value(std::numeric_limits<double>::infinity())}));
  input.Append(Row(
      {Value(int64_t{1}), Value(std::numeric_limits<double>::quiet_NaN())}));

  for (bool safe : {false, true}) {
    for (const auto* target : {"INT64", "DOUBLE", "FLOAT64"}) {
      const auto child = std::string_view(target) == "INT64" ? i : d;
      const auto cast = CastExpressionExp(child, target, safe);
      const auto item = LambProjectionStage::Match(0, cast, schema);
      ASSERT_TRUE(item);
      ASSERT_EQ(item->program.code.size(), 1U);
      EXPECT_EQ(item->program.code.front().kind, LambScalar::Kind::kInput);
      CheckBuiltinStage(
          schema, input,
          BinaryExpressionExp(cast, BinaryOperation::kEquals, child),
          {3, 1, 0, 2, 0}, {});
    }
    const auto sum = BinaryExpressionExp(i, BinaryOperation::kAdd, i);
    CheckBuiltinStage(schema, input,
                      BinaryExpressionExp(CastExpressionExp(sum, "INT64", safe),
                                          BinaryOperation::kEquals, i),
                      {1, 3}, {0, 2});
  }
  for (const auto& cast :
       {CastExpressionExp(i, "INT32"), CastExpressionExp(i, "UINT64"),
        CastExpressionExp(d, "FLOAT32")})
    EXPECT_FALSE(LambProjectionStage::Match(0, cast, schema));
}

TEST(HighProgramTest, NumericCastsDistinguishConversionAndOperandErrors) {
  const Schema schema(
      "t", {Column("a", ValueType::kNumeric), Column("x", ValueType::kDouble)});
  const auto a = ColumnValueExp("t.a"), x = ColumnValueExp("t.x");
  ASSIGN_OR_ASSERT_FAIL(
      Numeric128, huge,
      Numeric128::Parse("99999999999999999999999999999.999999999"));
  ASSIGN_OR_ASSERT_FAIL(Numeric128, half, Numeric128::Parse("-2.5"));
  DataChunk input(schema);
  input.Append(Row({Value::Numeric(half), Value(1.125)}));
  input.Append(Row(
      {Value::Numeric(huge), Value(std::numeric_limits<double>::infinity())}));
  input.Append(Row({Value(), Value()}));
  input.Append(Row({Value::Numeric(Numeric128::Zero()),
                    Value(std::numeric_limits<double>::quiet_NaN())}));
  const auto doubled = BinaryExpressionExp(a, BinaryOperation::kAdd, a);
  const std::vector<uint32_t> all{2, 0, 1, 3, 0};

  CheckBuiltinStage(schema, input,
                    BinaryExpressionExp(x, BinaryOperation::kLessThan, a), all,
                    {});
  CheckBuiltinStage(schema, input,
                    BinaryExpressionExp(a, BinaryOperation::kNotEquals, x), all,
                    {});
  CheckBuiltinStage(schema, input,
                    BinaryExpressionExp(a, BinaryOperation::kSubtract, x),
                    {2, 0, 0}, {});
  CheckBuiltinStage(schema, input,
                    BinaryExpressionExp(x, BinaryOperation::kDivide, a),
                    {0, 2, 0}, {});
  CheckBuiltinStage(schema, input, CastExpressionExp(x, "NUMERIC"), {0, 2},
                    {1, 3});
  CheckBuiltinStage(schema, input, CastExpressionExp(x, "NUMERIC", true), all,
                    {});
  CheckBuiltinStage(schema, input, CastExpressionExp(a, "INT64"), {0, 2, 3},
                    {1});
  CheckBuiltinStage(schema, input, CastExpressionExp(a, "INT64", true), all,
                    {});
  CheckBuiltinStage(schema, input, CastExpressionExp(a, "DOUBLE"), all, {});
  CheckBuiltinStage(schema, input, CastExpressionExp(doubled, "INT64", true),
                    {0, 2, 3}, {1});
}

TEST(HighProgramTest, NumericCastPrecisionAndScaleSurviveKernelReuse) {
  const Schema schema(
      "t", {Column("n", ValueType::kNumeric), Column("i", ValueType::kInt64),
            Column("d", ValueType::kDouble)});
  const auto n = ColumnValueExp("t.n"), i = ColumnValueExp("t.i"),
             d = ColumnValueExp("t.d");
  ASSIGN_OR_ASSERT_FAIL(Numeric128, half, Numeric128::Parse("-1.235"));
  ASSIGN_OR_ASSERT_FAIL(Numeric128, carry, Numeric128::Parse("99.999"));
  DataChunk input(schema);
  input.Append(Row({Value::Numeric(half), Value(-12), Value(-1.125)}));
  input.Append(Row({Value::Numeric(carry), Value(100), Value(100.0)}));
  input.Append(Row({Value(), Value(), Value()}));
  const std::vector<uint32_t> all{2, 0, 1, 0};

  for (const auto& source : {n, i, d}) {
    SCOPED_TRACE(source->ToString());
    for (const auto* target :
         {"NUMERIC(5,2)", "NUMERIC(5)", "DECIMAL(5,1)", "BIGNUMERIC(40,12)",
          "BIGDECIMAL(MAX,11)", "NUMERIC(5,2)"}) {
      SCOPED_TRACE(target);
      CheckBuiltinStage(schema, input, CastExpressionExp(source, target), all,
                        {});
    }
    CheckBuiltinStage(schema, input, CastExpressionExp(source, "NUMERIC(4,2)"),
                      {2, 0}, {1});
    CheckBuiltinStage(schema, input,
                      CastExpressionExp(source, "NUMERIC(4,2)", true), all, {});
  }
  const auto checked = BinaryExpressionExp(
      i, BinaryOperation::kMultiply, ConstantValueExp(Value(INT64_MAX / 20)));
  CheckBuiltinStage(schema, input,
                    CastExpressionExp(checked, "NUMERIC(4,2)", true), {0, 2},
                    {1});
}

TEST(HighProgramTest, NumericCastValidatesTargetImmediate) {
  const Schema schema("t", {Column("i", ValueType::kInt64)});
  auto item = LambProjectionStage::Match(
      0, CastExpressionExp(ColumnValueExp("t.i"), "NUMERIC(5,2)"), schema);
  ASSERT_TRUE(item);
  auto& program = item->program;
  auto& cast = program.code.back();

  EXPECT_EQ(cast.rhs, (5U << 8) | 2U);
  for (auto invalid :
       {1U, (5U << 8) | 6U, 39U << 8, (38U << 8) | 9U, 0x10000U | (5U << 8)}) {
    cast.rhs = invalid;
    EXPECT_FALSE(program.Valid());
  }
  cast.rhs = 0;
  EXPECT_TRUE(program.Valid());
  cast.type = ValueType::kDouble;
  cast.rhs = (5U << 8) | 2U;
  EXPECT_FALSE(program.Valid());
}

TEST(HighProgramTest, NumericTextCastsRespectMasksAndRecoverConversionErrors) {
  const Schema schema("t", {Column("s", ValueType::kVarChar)});
  const auto text = ColumnValueExp("t.s");
  const auto strict = CastExpressionExp(text, "NUMERIC(6, 2)");
  const auto safe = CastExpressionExp(text, "NUMERIC(6, 2)", true);
  const auto valid = UnaryExpressionExp(safe, UnaryOperation::kIsNotNull);
  const auto fallback =
      CastExpressionExp(ConstantValueExp(Value("-1.125")), "DECIMAL(6,2)");
  DataChunk input(schema);
  input.Append(Row({Value("-12.345")}));
  input.Append(Row({Value("abc")}));
  input.Append(Row({Value()}));
  input.Append(Row({Value("10000")}));
  input.Append(Row({Value("1.25e2")}));
  const std::vector<uint32_t> all{3, 0, 2, 4, 1, 0};

  CheckBuiltinStage(schema, input, strict, {4, 2, 0, 0}, {1, 3});
  CheckBuiltinStage(schema, input, safe, all, {});
  CheckBuiltinStage(schema, input, CastExpressionExp(text, "NUMERIC"),
                    {4, 2, 0, 3}, {1});
  CheckBuiltinStage(schema, input,
                    FunctionCallExp("if", {valid, strict, fallback}), all, {});
  CheckBuiltinStage(schema, input,
                    FunctionCallExp("iferror", {strict, fallback}), all, {});
}

TEST(HighProgramTest, NumericBuiltinsPreserveScaleAndCheckedArguments) {
  using enum ScalarFunctionId;
  const Schema schema(
      "t", {Column("a", ValueType::kNumeric), Column("b", ValueType::kNumeric),
            Column("i", ValueType::kInt64)});
  const auto a = ColumnValueExp("t.a"), b = ColumnValueExp("t.b"),
             i = ColumnValueExp("t.i");
  ASSIGN_OR_ASSERT_FAIL(Numeric128, exact,
                        Numeric128::Parse("9007199254740993.005", 38, 3));
  ASSIGN_OR_ASSERT_FAIL(Numeric128, negative,
                        Numeric128::Parse("-7.1250", 38, 4));
  const auto two = Value::Numeric(Numeric128::FromInt64(2, 2));
  const auto zero = Value::Numeric(Numeric128::Zero(5));
  DataChunk input(schema);
  input.Append(Row({Value::Numeric(exact), two, Value(2)}));
  input.Append(Row({Value::Numeric(negative), zero, Value(-1)}));
  input.Append(Row({zero, two, Value(0)}));
  input.Append(Row({Value(), zero, Value(INT64_MIN)}));
  input.Append(Row({two, Value(), Value()}));
  input.Append(Row({two, Value::Numeric(negative), Value(INT64_MIN)}));
  const std::vector<uint32_t> all{0, 3, 5, 2, 4, 1, 0};

  for (auto id : {kRound, kTrunc, kTruncate, kSafeNegate, kIsInf, kIsNan}) {
    const std::string name(ScalarFunctionName(id));
    SCOPED_TRACE(name);
    CheckBuiltinStage(
        schema, input, FunctionCallExp(name, {a}), all, {}, id,
        id == kIsInf || id == kIsNan ? ValueType::kInt64 : ValueType::kNumeric);
    if (id == kRound || id == kTrunc || id == kTruncate)
      CheckBuiltinStage(schema, input, FunctionCallExp(name, {a, i}),
                        {0, 1, 2, 4, 0}, {}, id, ValueType::kNumeric);
  }
  for (auto id : {kSafeAdd, kSafeSubtract, kSafeMultiply, kSafeDivide, kMod,
                  kDiv, kGreatest, kLeast}) {
    const std::string name(ScalarFunctionName(id));
    for (const auto& expr :
         {FunctionCallExp(name, {a, b}), FunctionCallExp(name, {a, i}),
          FunctionCallExp(name, {i, a})}) {
      SCOPED_TRACE(expr->ToString());
      std::vector<uint32_t> good, bad;
      for (auto row : all) {
        const auto ast = expr->TryEvaluate(input.RowAt(row), schema);
        (ast.HasValue() ? good : bad).push_back(row);
      }
      CheckBuiltinStage(schema, input, expr, good, bad, id,
                        ValueType::kNumeric);
    }
  }
  const auto checked =
      FunctionCallExp("safe_divide", {a, FunctionCallExp("abs", {i})});
  CheckBuiltinStage(schema, input, checked, {0, 1, 2, 4}, {3, 5}, kSafeDivide,
                    ValueType::kNumeric);
  CheckBuiltinStage(schema, input, FunctionCallExp("iferror", {checked, b}),
                    all, {});
}

TEST(HighProgramTest, NumericSafeMathWithDoubleInEitherPosition) {
  using enum ScalarFunctionId;
  const Schema schema(
      "t", {Column("n", ValueType::kNumeric), Column("d", ValueType::kDouble)});
  const auto n = ColumnValueExp("t.n"), d = ColumnValueExp("t.d");
  DataChunk input(schema);
  input.Append(
      Row({Value::Numeric(Numeric128::FromInt64(3, 2)), Value(-2.25)}));
  input.Append(Row({Value::Numeric(Numeric128::Zero(1)), Value(0.0)}));
  input.Append(Row({Value(), Value(0.5)}));

  for (auto id : {kSafeAdd, kSafeSubtract, kSafeMultiply, kSafeDivide}) {
    const std::string name(ScalarFunctionName(id));
    SCOPED_TRACE(name);
    for (const auto& expr :
         {FunctionCallExp(name, {n, d}), FunctionCallExp(name, {d, n})})
      CheckBuiltinStage(schema, input, expr, {1, 0, 2, 0}, {}, id);
  }
}

TEST(HighProgramTest, NumericResultsOutliveStageArenaAndLiteralRebinding) {
  const Schema schema("t", {Column("a", ValueType::kNumeric)});
  const auto a = ColumnValueExp("t.a");
  ASSIGN_OR_ASSERT_FAIL(Numeric128, first,
                        Numeric128::Parse("987654321012345678.000000001"));
  ASSIGN_OR_ASSERT_FAIL(Numeric128, next,
                        Numeric128::Parse("-0.00000000000000000001", 38, 20));
  const auto add = [&](Numeric128 v) {
    return BinaryExpressionExp(a, BinaryOperation::kAdd,
                               ConstantValueExp(Value::Numeric(v)));
  };
  LambProjectionStage::Bound bound{};
  auto item =
      LambProjectionStage::Match(0, add(first), schema, &bound.literals);
  ASSERT_TRUE(item);
  ASSERT_TRUE(item->program.NeedsArena());
  LambLiteralFrame other;
  auto rebound = LambProjectionStage::Match(0, add(next), schema, &other);
  ASSERT_TRUE(rebound);
  ASSERT_EQ(item->program, rebound->program);
  bound.stage = *item;
  DataChunk batch(schema), second(schema);
  batch.Append(Row({Value::Numeric(Numeric128::Zero())}));
  second.Append(Row({Value()}));
  second.Append(Row({Value::Numeric(Numeric128::Zero())}));
  for (bool native : {false, true}) {
    if (native) {
      if (!JitInt64Kernels::Available()) break;
      bound.kernel = JitInt64Kernels::CompileStage(bound.stage.program);
      ASSERT_TRUE(bound.kernel);
    }
    bool attempted = false;

    ASSIGN_OR_ASSERT_FAIL(ColumnVector, out,
                          TestEvalBound(bound, batch, schema, &attempted));
    EXPECT_EQ(attempted, native);
    std::swap(bound.literals, other);
    ASSIGN_OR_ASSERT_FAIL(ColumnVector, again,
                          TestEvalBound(bound, second, schema, &attempted));
    std::swap(bound.literals, other);

    EXPECT_EQ(attempted, native);
    EXPECT_EQ(out.ValueAt(0), Value::Numeric(first));
    EXPECT_TRUE(again.ValueAt(0).IsNull());
    EXPECT_EQ(again.ValueAt(1), Value::Numeric(next));
    EXPECT_EQ(again.ValueAt(1).AsNumeric().Scale(), next.Scale());
  }
}

TEST(HighProgramTest, NestedRecoveryAndTernaryCallsUseDominatingMasks) {
  TestTileBindPool tile_bind_pool;
  const Schema schema("t", {Column("x", ValueType::kVarChar),
                            Column("y", ValueType::kVarChar)});
  DataChunk input(schema);
  input.Append(Row({Value("bad"), Value("bad")}));
  input.Append(Row({Value("bad"), Value("3")}));
  input.Append(Row({Value("2"), Value("bad")}));
  input.Append(Row({Value(), Value("1")}));
  const auto x = ColumnValueExp("t.x"), y = ColumnValueExp("t.y");
  const auto a = CastExpressionExp(x, "INT64"),
             b = CastExpressionExp(y, "INT64");
  const auto seven = ConstantValueExp(Value(7));
  const auto nested =
      FunctionCallExp("iferror", {FunctionCallExp("iferror", {a, b}), seven});
  CheckBuiltinStage(schema, input, nested, {1, 0, 2, 3, 0}, {});

  const auto text = ConstantValueExp(Value("abc"));
  const auto repeat =
      FunctionCallExp("repeat", {text, ConstantValueExp(Value(4096))});
  const auto len = FunctionCallExp("length", {repeat});
  const auto slice = FunctionCallExp("substr", {x, a, len});
  const auto expr =
      FunctionCallExp("iferror", {FunctionCallExp("length", {slice}), seven});
  LambProjectionStage::Bound bound{};
  auto item = LambProjectionStage::Match(0, expr, schema, &bound.literals);
  ASSERT_TRUE(item);
  const auto meta = item->program.Analyze();
  const auto& code = item->program.code;
  auto third = std::ranges::find_if(
      code, [](const auto& inst) { return inst.arity == 3; });
  ASSERT_NE(third, code.end());
  const auto id = static_cast<size_t>(third - code.begin());
  const auto arg1 = item->program.CallArg(id, 1);
  const auto arg2 = item->program.CallArg(id, 2);
  ASSERT_NE(meta[arg2].mask_id, LambScalar::kRootMask);
  const auto& guard_inst = code[meta[arg2].mask_id - 1];
  EXPECT_EQ(guard_inst.kind, LambScalar::Kind::kMask);
  EXPECT_EQ(guard_inst.GetMaskOp(), LambScalar::MaskOp::kOnOk);
  EXPECT_EQ(guard_inst.lhs, arg1);
  EXPECT_EQ(meta[arg2].value_scope, FreqScopeTag::kQuery);
  EXPECT_EQ(meta[arg2].safe_scope, FreqScopeTag::kRow);
  CheckBuiltinStage(schema, input, expr, {0, 2, 1, 3}, {});
  if (!JitInt64Kernels::Available()) return;
  const auto kernel = JitInt64Kernels::CompileStage(item->program);
  ASSERT_TRUE(kernel);
  std::vector<LambScalar::Input> views;
  ASSERT_TRUE(tile_bind_pool.Bind(input, *item, views));
  QueryMemoryCoordinator coord(nullptr);
  ASSIGN_OR_ASSERT_FAIL(QueryMemoryGrant, grant, coord.AcquireGrant(1));
  LambStageArena arena(&grant);
  int64_t result{};
  uint64_t missing{};

  ASSERT_EQ(
      kernel->RunStage(views.data(), bound.literals.data(), nullptr, 1, &result,
                       &missing, nullptr, nullptr, nullptr, &arena),
      1U);
  ASSERT_SUCCESS(arena.GetStatus());
  EXPECT_EQ(result, 7);
  EXPECT_EQ(missing, 0);
  EXPECT_EQ(grant.UsedBytes(), 0U);
}

TEST(HighProgramTest, InSetRebindsDenseAndSparseKeysWithCopiedFrames) {
  ScopedEnvVar fast("TINYLAMB_DISABLE_FAST_IN", "0");
  const Schema schema("t", {Column("i", ValueType::kInt64)});
  const auto i = ColumnValueExp("t.i");
  auto predicate = [&](bool sparse) {
    return InExpressionExp(
        i, {ConstantValueExp(Value(0)), ConstantValueExp(Value(1)),
            ConstantValueExp(sparse ? Value(INT64_MIN) : Value(2)),
            ConstantValueExp(sparse ? Value(INT64_MAX) : Value(3)),
            ConstantValueExp(sparse ? Value() : Value(3))});
  };
  DataChunk input(schema);
  for (auto value : {Value(), Value(2), Value(INT64_MAX), Value(-1), Value(0)})
    input.Append(Row({value}));
  const std::vector<uint32_t> order{3, 1, 0, 2, 4, 1};
  for (bool sparse : {false, true})
    CheckBuiltinStage(schema, input, predicate(sparse), order, {});
  input.SetSelection(order);
  auto stage = LambProjectionStage::Match(0, predicate(false), schema);
  ASSERT_TRUE(stage);
  ASSERT_EQ(stage->program.code.back().kind, LambScalar::Kind::kInSet);
  LambProjectionStage::Bound bound{};
  bound.stage = *stage;
  if (JitInt64Kernels::Available()) {
    bound.kernel = JitInt64Kernels::CompileStage(stage->program);
    ASSERT_TRUE(bound.kernel);
  }

  for (bool sparse : {false, true, false}) {
    std::vector<Value> expected;
    {
      const auto expr = predicate(sparse);
      LambProjectionStage::Bound temporary{};
      ASSERT_EQ(
          LambProjectionStage::Match(0, expr, schema, &temporary.literals),
          stage);
      bound.literals = temporary.literals;
      for (size_t row = 0; row < input.Size(); ++row) {
        ASSIGN_OR_ASSERT_FAIL(Value, value,
                              expr->TryEvaluate(input.RowAt(row), schema));
        expected.push_back(std::move(value));
      }
    }
    bool attempted = false;
    ASSIGN_OR_ASSERT_FAIL(ColumnVector, result,
                          TestEvalBound(bound, input, schema, &attempted));

    EXPECT_EQ(attempted, bound.kernel.has_value());
    ASSERT_EQ(result.Size(), expected.size());
    for (size_t row = 0; row < input.Size(); ++row)
      EXPECT_EQ(result.ValueAt(row), expected[row]) << row;
  }

  fast.Set("1");
  EXPECT_FALSE(LambProjectionStage::Match(0, predicate(true), schema));

  // Collated VARCHAR probe columns must fail closed out of kInSet.
  Column ci_col("s", ValueType::kVarChar);
  ci_col.SetCollation(static_cast<uint8_t>(Collation::kCaseInsensitive));
  const Schema ci_schema("t", {ci_col});
  const auto ci_in = InExpressionExp(
      ColumnValueExp("t.s"), {ConstantValueExp(Value(std::string("a"))),
                              ConstantValueExp(Value(std::string("b")))});
  fast.Set("0");
  EXPECT_FALSE(LambProjectionStage::Match(0, ci_in, ci_schema));
}

TEST(HighProgramTest,
     ComputedSlicesSurvivePassingRowsAndDistinctThirdOperands) {
  if (!StageEvalEnabled()) GTEST_SKIP();
  const ScopedEnvVar sync_jit("TINYLAMB_JIT_SYNC", "1");
  ScopedEnvVar threshold("TINYLAMB_JIT_THRESHOLD_ROWS", "64");
  const Schema schema(
      "t", {Column("s", ValueType::kVarChar), Column("p", ValueType::kVarChar),
            Column("r", ValueType::kVarChar)});
  auto replace = [](const char* third) {
    return FunctionCallExp(
        "replace",
        {ColumnValueExp("t.s"), ColumnValueExp("t.p"), ColumnValueExp(third)});
  };
  const auto predicate = BinaryExpressionExp(
      FunctionCallExp("length", {replace("t.r")}),
      BinaryOperation::kGreaterThan, ConstantValueExp(Value(0)));
  const std::vector<NamedExpression> outputs{
      {"shared", replace("t.r")},
      {"other", replace("t.s")},
      {"again", replace("t.r")},
      {"size", FunctionCallExp("length", {replace("t.r")})}};
  const Row data({Value("abc"), Value("a"), Value("P")});
  auto source = std::make_shared<ValuesPlan>(schema, std::vector<Row>{data});
  auto filter =
      std::make_shared<SelectionPlan>(source, predicate, source->GetStats());
  auto high = ImportHigh(std::make_shared<ProjectionPlan>(filter, outputs));
  ASSERT_SUCCESS(high.GetStatus());
  auto stage = high.Instructions().back().ProjectionStage();
  ASSERT_TRUE(stage && stage->HasFusedFilter());
  ASSERT_EQ(stage->items.size(), 1U);
  const auto& map = stage->items.front();
  const auto& roots = map.program.outputs;
  ASSERT_EQ(roots.size(), 4U);
  ASSERT_EQ(roots[0], roots[2]);
  ASSERT_NE(roots[0], roots[1]);
  auto match = LambFilterStage::Match(predicate, schema);
  ASSERT_TRUE(match);
  const auto& test = *match->predicate;
  const LambScalar* programs[] = {&map.program};
  const std::span<const size_t> columns[] = {test.inputs, map.inputs};
  const auto links = test.program.LinkPassingRows(programs, columns);
  ASSERT_TRUE(links);
  const auto& ids = links->sources.front();
  ASSERT_NE(ids[roots[0]], 0U);
  EXPECT_EQ(test.program.code.at(ids[roots[0]] - 1).builtin,
            ScalarFunctionId::kReplace);
  EXPECT_EQ(ids[roots[1]], 0U);
  EXPECT_NE(ids[roots[3]], 0U);

  FilterOp select(predicate, schema, match,
                  FilterOp::Estimate{high.Instructions()[1].origin, 5, 3});
  ProjectOp project(outputs, schema, stage);
  PipelineContext ctx(nullptr, QueryMemoryGrant{});
  DataChunk input(schema), warm(schema), out;
  input.Append(Row({Value("x"), Value("x"), Value()}));
  input.Append(Row({Value("z"), Value("z"), Value("")}));
  input.Append(data);
  input.Append(Row({Value("aa"), Value("a"), Value(std::string(128, 'y'))}));
  input.SetSelection(std::array<uint32_t, 5>{3, 1, 2, 0, 3});
  for (bool compiled : {false, true}) {
    if (compiled) {
      bool exhausted = false;
      for (size_t i = 0; i < kDefaultVectorSize; ++i) warm.Append(data);
      for (size_t i = 0; i < JitDefaultThresholdRows(); i += warm.Size())
        ASSERT_SUCCESS(TestProcessChunk(select, &ctx, warm, &out, &exhausted));
    }

    ASSIGN_OR_ASSERT_FAIL(
        bool, ran, RunFusedStageChunk(project, &ctx, input, select, &out));

    ASSERT_TRUE(ran);
    ASSERT_EQ(out.Size(), 3U);
    EXPECT_EQ(out.RowAt(0), Row({Value(std::string(256, 'y')), Value("aaaa"),
                                 Value(std::string(256, 'y')), Value(256)}));
    EXPECT_EQ(out.RowAt(1),
              Row({Value("Pbc"), Value("abcbc"), Value("Pbc"), Value(3)}));
    EXPECT_EQ(out.RowAt(2), out.RowAt(0));
    EXPECT_EQ(select.FusedJitBatches(),
              compiled && JitInt64Kernels::Available() ? 1U : 0U);
  }
}

TEST(HighProgramTest, PassingDecimalSumFeedsRetainedAndNullableRoots) {
  if (!StageEvalEnabled()) GTEST_SKIP();
  const ScopedEnvVar sync_jit("TINYLAMB_JIT_SYNC", "1");
  ScopedEnvVar threshold("TINYLAMB_JIT_THRESHOLD_ROWS", "64");
  using enum BinaryOperation;
  const Schema schema("t", {Column("n", ValueType::kNumeric)});
  const auto n = ColumnValueExp("t.n");
  const auto sum = BinaryExpressionExp(n, kAdd, n);
  const auto predicate = BinaryExpressionExp(sum, kGreaterThanEquals, n);
  std::vector<NamedExpression> outputs{
      {"sum", sum},
      {"masked", FunctionCallExp("nullif", {sum, n})},
      {"again", sum},
      {"rounded", CastExpressionExp(sum, "INT64", true)}};
  const Row data({Value::Numeric(Numeric128::FromInt64(7, 2))});
  auto source = std::make_shared<ValuesPlan>(schema, std::vector<Row>{data});
  auto filter =
      std::make_shared<SelectionPlan>(source, predicate, source->GetStats());
  auto high = ImportHigh(std::make_shared<ProjectionPlan>(filter, outputs));
  ASSERT_SUCCESS(high.GetStatus());
  const auto stage = high.Instructions().back().ProjectionStage();
  ASSERT_TRUE(stage && stage->HasFusedFilter());
  ASSERT_EQ(stage->items.size(), 1U);
  const auto& map = stage->items.front();
  ASSERT_TRUE(map.program.BorrowsOutput());
  ASSERT_EQ(map.program.outputs.size(), outputs.size());
  EXPECT_EQ(map.program.outputs[0], map.program.outputs[2]);
  const auto match = LambFilterStage::Match(predicate, schema);
  ASSERT_TRUE(match && match->predicate);
  const auto& root = *match->predicate;
  const LambScalar* programs[] = {&map.program};
  const std::span<const size_t> columns[] = {root.inputs, map.inputs};
  const auto links = root.program.LinkPassingRows(programs, columns);
  ASSERT_TRUE(links);
  const auto sum_id = root.program.code.back().lhs;
  ASSERT_EQ(root.program.code[sum_id].type, ValueType::kNumeric);
  EXPECT_EQ(links->sources[0][map.program.outputs[0]], sum_id + 1U);

  FilterOp select(predicate, schema, match,
                  FilterOp::Estimate{high.Instructions()[1].origin, 6, 4});
  ProjectOp project(outputs, schema, stage);
  PipelineContext ctx(nullptr, QueryMemoryGrant{});
  DataChunk input(schema), warm(schema), out;
  ASSIGN_OR_ASSERT_FAIL(Numeric128, large,
                        Numeric128::Parse("12345678901234567890.1200"));
  input.Append(Row({Value::Numeric(large)}));
  input.Append(Row({Value::Numeric(Numeric128::Zero(3))}));
  input.Append(Row({Value()}));
  input.Append(Row({Value::Numeric(Numeric128::FromInt64(-17, 4))}));
  input.Append(data);
  input.SetSelection(std::array<uint32_t, 6>{0, 3, 4, 2, 1, 0});
  for (bool compiled : {false, true}) {
    if (compiled) {
      bool exhausted = false;
      for (size_t i = 0; i < kDefaultVectorSize; ++i) warm.Append(data);
      for (size_t i = 0; i < JitDefaultThresholdRows(); i += warm.Size())
        ASSERT_SUCCESS(TestProcessChunk(select, &ctx, warm, &out, &exhausted));
    }

    ASSIGN_OR_ASSERT_FAIL(
        bool, ran, RunFusedStageChunk(project, &ctx, input, select, &out));

    ASSERT_TRUE(ran);
    ASSERT_EQ(out.Size(), 4U);
    size_t row = 0;
    for (size_t lane : {0U, 2U, 4U, 5U}) {
      const auto result = out.RowAt(row++);
      for (size_t j = 0; j < outputs.size(); ++j) {
        ASSIGN_OR_ASSERT_FAIL(
            Value, expected,
            outputs[j].expression->TryEvaluate(input.RowAt(lane), schema));
        ASSERT_EQ(result[j], expected);
        if (expected.IsNumeric())
          EXPECT_EQ(result[j].AsNumeric().Scale(),
                    expected.AsNumeric().Scale());
      }
    }
    EXPECT_EQ(select.FusedJitBatches(),
              compiled && JitInt64Kernels::Available() ? 1U : 0U);
  }
}

TEST(HighProgramTest, BorrowedSliceInputsFeedSharedPassingRows) {
  if (!StageEvalEnabled()) GTEST_SKIP();
  const ScopedEnvVar sync_jit("TINYLAMB_JIT_SYNC", "1");
  ScopedEnvVar threshold("TINYLAMB_JIT_THRESHOLD_ROWS", "64");
  const Schema schema(
      "t", {Column("s", ValueType::kVarChar), Column("b", ValueType::kBytes)});
  const auto s = ColumnValueExp("t.s"), b = ColumnValueExp("t.b");
  auto length = FunctionCallExp("length", {s});
  auto predicate = BinaryExpressionExp(length, BinaryOperation::kGreaterThan,
                                       ConstantValueExp(Value(0)));
  std::vector<NamedExpression> outputs{
      {"chars", length},
      {"bytes", FunctionCallExp("byte_length", {s})},
      {"again", FunctionCallExp("length", {s})},
      {"bin", FunctionCallExp("byte_length", {b})},
      {"pos", FunctionCallExp("strpos", {s, ConstantValueExp(Value("z"))})},
      {"needle",
       FunctionCallExp("byte_strpos", {b, ConstantValueExp(Value::Bytes(
                                              std::string("a\0", 2)))})}};
  const Row data({Value("éz"), Value::Bytes(std::string("ba\0c", 4))});
  auto source = std::make_shared<ValuesPlan>(schema, std::vector<Row>{data});
  auto filter =
      std::make_shared<SelectionPlan>(source, predicate, source->GetStats());
  auto high = ImportHigh(std::make_shared<ProjectionPlan>(filter, outputs));
  ASSERT_SUCCESS(high.GetStatus());
  auto stage = high.Instructions().back().ProjectionStage();
  ASSERT_TRUE(stage && stage->HasFusedFilter());
  ASSERT_EQ(stage->items.size(), 1U);
  const auto& map = stage->items.front();
  ASSERT_EQ(map.program.outputs.size(), 6U);
  EXPECT_EQ(map.program.outputs[0], map.program.outputs[2]);
  EXPECT_EQ(map.inputs, (std::vector<size_t>{0, 1}));
  EXPECT_FALSE(map.program.NeedsArena());
  auto match = LambFilterStage::Match(predicate, schema);
  ASSERT_TRUE(match);
  const LambScalar* programs[] = {&map.program};
  const std::span<const size_t> columns[] = {match->predicate->inputs,
                                             map.inputs};
  auto links = match->predicate->program.LinkPassingRows(programs, columns);
  ASSERT_TRUE(links);
  EXPECT_EQ(links->sources[0][map.program.outputs[0]], 2U);

  FilterOp select(predicate, schema, match,
                  FilterOp::Estimate{high.Instructions()[1].origin, 5, 3});
  ProjectOp project(outputs, schema, stage);
  PipelineContext ctx(nullptr, QueryMemoryGrant{});
  DataChunk input(schema), warm(schema), out;
  input.Append(Row({Value(), Value::Bytes("x")}));
  input.Append(Row({Value(""), Value()}));
  input.Append(data);
  input.Append(Row({Value("z"), Value()}));
  input.SetSelection(std::array<uint32_t, 5>{2, 1, 3, 0, 2});
  for (bool compiled : {false, true}) {
    if (compiled) {
      bool exhausted = false;
      for (size_t i = 0; i < kDefaultVectorSize; ++i) warm.Append(data);
      for (size_t i = 0; i < JitDefaultThresholdRows(); i += warm.Size())
        ASSERT_SUCCESS(TestProcessChunk(select, &ctx, warm, &out, &exhausted));
    }

    ASSIGN_OR_ASSERT_FAIL(
        bool, ran, RunFusedStageChunk(project, &ctx, input, select, &out));

    ASSERT_TRUE(ran);
    ASSERT_EQ(out.Size(), 3U);
    EXPECT_EQ(out.RowAt(0), Row({Value(2), Value(3), Value(2), Value(4),
                                 Value(2), Value(2)}));
    EXPECT_EQ(out.RowAt(1),
              Row({Value(1), Value(1), Value(1), Value(), Value(1), Value()}));
    EXPECT_EQ(out.RowAt(2), out.RowAt(0));
    EXPECT_EQ(select.FusedJitBatches(),
              compiled && JitInt64Kernels::Available() ? 1U : 0U);
  }
}

TEST(HighProgramTest, SharedSliceRootsSurviveLaterLanesAndFixedOutputs) {
  TestTileBindPool tile_bind_pool;
  if (!StageEvalEnabled()) GTEST_SKIP();
  for (auto type : {ValueType::kVarChar, ValueType::kBytes}) {
    SCOPED_TRACE(static_cast<int>(type));
    const Schema schema("t", {Column("x", type)});
    auto upper = [] {
      return FunctionCallExp("upper", {ColumnValueExp("t.x")});
    };
    auto reversed = [&] { return FunctionCallExp("reverse", {upper()}); };
    std::vector<NamedExpression> outputs{
        {"u", upper()},
        {"r", reversed()},
        {"copy", reversed()},
        {"len", FunctionCallExp("length", {reversed()})}};
    const Row first({Value()});
    auto high = ImportHigh(std::make_shared<ProjectionPlan>(
        std::make_shared<ValuesPlan>(schema, std::vector<Row>{first}),
        outputs));
    ASSERT_SUCCESS(high.GetStatus());
    const auto stage = high.Instructions().back().ProjectionStage();
    ASSERT_TRUE(stage);
    ASSERT_EQ(stage->items.size(), 1U);
    const auto& item = stage->items.front();
    const auto& graph = item.program;
    ASSERT_EQ(graph.outputs, (std::vector<uint32_t>{1, 2, 2, 3}));
    ASSERT_EQ(graph.code.size(), 4U);
    EXPECT_EQ(graph.code[1].type, type);
    EXPECT_EQ(graph.code[2].type, type);
    ASSERT_EQ(graph.code.back().type, ValueType::kInt64);
    EXPECT_TRUE(graph.NeedsArena());
    EXPECT_TRUE(graph.BorrowsOutput());

    DataChunk input(schema);
    input.Append(first);
    for (const auto& text :
         std::vector<std::string>{"", "Straßeあ", std::string("a\0z", 3),
                                  std::string(5120, 'q') + "İß"})
      input.Append(Row({type == ValueType::kBytes ? Value::Bytes(text)
                                                  : Value(std::string(text))}));
    constexpr std::array<uint32_t, 6> selection{4, 2, 0, 3, 4, 1};
    input.SetSelection(selection);
    ProjectOp project(outputs, schema, stage);
    bool exhausted = false;
    DataChunk interpreted;
    ASSERT_SUCCESS(
        TestProcessChunk(project, nullptr, input, &interpreted, &exhausted));
    ASSERT_EQ(interpreted.Size(), input.Size());
    for (size_t i = 0; i < input.Size(); ++i)
      for (size_t j = 0; j < outputs.size(); ++j) {
        ASSIGN_OR_ASSERT_FAIL(
            Value, expected,
            outputs[j].expression->TryEvaluate(input.RowAt(i), schema));
        EXPECT_EQ(interpreted.RowAt(i)[j], expected);
      }

    if (!JitInt64Kernels::Available()) continue;
    std::vector<LambScalar::Input> views;
    ASSERT_TRUE(tile_bind_pool.Bind(input, item, views));
    std::array<std::array<int64_t, selection.size()>, 4> bits{};
    std::array<std::array<uint64_t, (selection.size() + 63U) / 64U>, 4> nulls{};
    std::array<LambScalar::Output, 4> results{};
    for (size_t i = 0; i < results.size(); ++i)
      results[i] = {views.data(), nullptr, bits[i].data(), nulls[i].data()};
    const auto kernel = JitInt64Kernels::CompileStage(graph);
    ASSERT_TRUE(kernel);
    LambStageArena arena;
    ASSERT_EQ(kernel->RunStage(results, input.Selection().data(), input.Size(),
                               nullptr, nullptr, nullptr, &arena),
              input.Size());
    ASSERT_SUCCESS(arena.GetStatus());
    std::vector<ColumnVector> cols;
    for (size_t j = 0; j < results.size(); ++j)
      cols.push_back(StageResult(graph.code[graph.outputs[j]].type,
                                 bits[j].data(), nulls[j].data(),
                                 input.Size()));
    arena.Reset();
    for (size_t i = 0; i < input.Size(); ++i)
      for (size_t j = 0; j < results.size(); ++j)
        EXPECT_EQ(cols[j].ValueAt(i), interpreted.RowAt(i)[j]);
  }
}

TEST(HighProgramTest, SliceNullIfPreservesSharedLiteralAndComputedLeft) {
  TestTileBindPool tile_bind_pool;
  const Schema schema("t", {Column("s", ValueType::kVarChar)});
  const auto s = ColumnValueExp("t.s");
  const std::string text = "a long literal outside inline storage";
  auto upper = FunctionCallExp("upper", {s});
  auto bind = [&](size_t output, const auto& expression) {
    LambProjectionStage::Bound item{};
    auto matched =
        LambProjectionStage::Match(output, expression, schema, &item.literals);
    if (matched) item.stage = *matched;
    return item;
  };
  auto left =
      bind(0, FunctionCallExp("nullif",
                              {ConstantValueExp(Value(std::string(text))), s}));
  auto right = bind(1, FunctionCallExp("nullif", {upper, s}));
  auto length = bind(2, FunctionCallExp("length", {upper}));
  const LambProjectionStage::Bound* items[] = {&left, &right, &length};
  auto dag = LambProjectionStage::Merge(items);
  ASSERT_TRUE(dag);
  auto& graph = dag->stage.program;
  const auto literal = graph.code[graph.outputs[0]].lhs;
  ASSERT_EQ(graph.code[literal].kind, LambScalar::Kind::kFrameSlot);
  auto use = graph.code.back();
  use.lhs = literal;
  graph.outputs.push_back(literal);
  graph.outputs.push_back(graph.code.size());
  graph.code.push_back(use);
  graph.outputs.push_back(graph.code.size());
  graph.code.emplace_back(LambScalar::Kind::kBinary,
                          graph.code[graph.outputs[0]].rhs, literal,
                          BinaryOperation::kLike);
  ASSERT_TRUE(graph.Valid());

  DataChunk input(schema);
  input.Append(Row({Value(std::string(text))}));
  input.Append(Row({Value("ab")}));
  input.Append(Row({Value()}));
  std::vector<LambScalar::Input> views;
  ASSERT_TRUE(tile_bind_pool.Bind(input, dag->stage, views));
  std::array<std::array<int64_t, 3>, 6> bits{};
  std::array<std::array<uint64_t, 1>, 6> nulls{};
  std::array<LambScalar::Output, 6> results{};
  for (size_t i = 0; i < results.size(); ++i)
    results[i] = {views.data(), dag->literals.data(), bits[i].data(),
                  nulls[i].data()};
  auto check = [&] {
    auto column = [&](size_t i) {
      return StageResult(ValueType::kVarChar, bits[i].data(), nulls[i].data(),
                         input.Size());
    };
    EXPECT_TRUE(column(0).ValueAt(0).IsNull());
    EXPECT_EQ(column(0).ValueAt(1), Value(std::string(text)));
    EXPECT_EQ(column(0).ValueAt(2), Value(std::string(text)));
    EXPECT_EQ(column(1).ValueAt(1), Value("AB"));
    EXPECT_TRUE(column(1).ValueAt(2).IsNull());
    EXPECT_EQ(bits[2][1], 2);
    EXPECT_EQ(bits[5][0], 1);
    EXPECT_EQ(bits[5][1], 0);
    EXPECT_TRUE(((nulls[5][0] >> 2U) & 1U) != 0);
    for (size_t i = 0; i < input.Size(); ++i) {
      EXPECT_EQ(column(3).ValueAt(i), Value(std::string(text)));
      EXPECT_EQ(bits[4][i], static_cast<int64_t>(text.size()));
    }
  };
  LambStageArena arena;
  ASSERT_FALSE(TestInterpretNumericRoots(input, *dag, results).ok());
  ASSERT_SUCCESS(TestInterpretNumericRoots(input, *dag, results, &arena));
  check();
  arena.Reset();
  if (!JitInt64Kernels::Available()) return;
  const auto kernel = JitInt64Kernels::CompileStage(graph);
  ASSERT_TRUE(kernel);
  ASSERT_EQ(kernel->RunStage(results, nullptr, input.Size(), nullptr, nullptr,
                             nullptr, &arena),
            input.Size());
  ASSERT_SUCCESS(arena.GetStatus());
  check();
}

TEST(HighProgramTest, SliceDagRebasesIndependentLiteralFrames) {
  const Schema schema("t", {Column("s", ValueType::kVarChar)});
  auto bind = [&](size_t output, std::string text) {
    LambProjectionStage::Bound item{};
    auto expr = FunctionCallExp(
        "strpos",
        {ColumnValueExp("t.s"), ConstantValueExp(Value(std::move(text)))});
    auto matched =
        LambProjectionStage::Match(output, expr, schema, &item.literals);
    if (matched) item.stage = *matched;
    return item;
  };
  auto left = bind(0, ""), right = bind(1, "0123456789");
  const LambProjectionStage::Bound* items[] = {&left, &right};
  auto dag = LambProjectionStage::Merge(items);
  ASSERT_TRUE(dag);
  auto graph = dag->stage.program;
  EXPECT_EQ(LambScalar::LiteralText(dag->literals.data() + dag->literals[0]),
            "");
  EXPECT_EQ(LambScalar::LiteralText(dag->literals.data() + dag->literals[1]),
            "0123456789");
  left = bind(0, "longer than a word");
  right = bind(1, "z");
  auto rebound = LambProjectionStage::Merge(items);
  ASSERT_TRUE(rebound);
  EXPECT_EQ(rebound->stage.program, graph);
  EXPECT_EQ(
      LambScalar::LiteralText(rebound->literals.data() + rebound->literals[1]),
      "z");
  graph.outputs.push_back(0);
  EXPECT_FALSE(graph.Valid());
  right.literals.words.pop_back();
  EXPECT_FALSE(LambProjectionStage::Merge(items));
  left.literals.words[0] = -1;
  EXPECT_FALSE(LambProjectionStage::Merge(items));
}

TEST(HighProgramTest, SharedDateDefinitionsKeepDayAndNumericResultsDistinct) {
  TestTileBindPool tile_bind_pool;
  const Schema schema(
      "t", {Column("d", ValueType::kDate), Column("n", ValueType::kInt64)});
  const auto d = ColumnValueExp("t.d"), n = ColumnValueExp("t.n");
  const auto shifted = FunctionCallExp("add_months", {d, n});
  std::vector<NamedExpression> outputs{
      {"shift", shifted},
      {"days", FunctionCallExp("unix_date", {shifted})},
      {"diff", FunctionCallExp("months_between", {shifted, d})},
      {"month", FunctionCallExp("last_day", {shifted})}};
  const auto high = ImportHigh(std::make_shared<ProjectionPlan>(
      std::make_shared<ValuesPlan>(
          schema, std::vector<Row>{Row({Value::DateFromDays(0), Value(1)})}),
      outputs));
  ASSERT_SUCCESS(high.GetStatus());
  const auto stage = high.Instructions().back().ProjectionStage();
  ASSERT_TRUE(stage);
  ASSERT_EQ(stage->items.size(), 1U);
  const auto& graph = stage->items.front().program;
  ASSERT_EQ(graph.outputs, (std::vector<uint32_t>{2, 3, 4, 5}));
  ASSERT_EQ(graph.code.size(), 6U);
  for (size_t i = 3; i <= 5; ++i) EXPECT_EQ(graph.code[i].lhs, 2U);
  const auto predicate =
      BinaryExpressionExp(shifted, BinaryOperation::kGreaterThan, d);
  auto filter = LambFilterStage::Match(predicate, schema);
  ASSERT_TRUE(filter);
  const LambScalar* maps[] = {&graph};
  const auto& root = *filter->predicate;
  const std::span<const size_t> slots[] = {root.inputs,
                                           stage->items.front().inputs};
  const auto links = root.program.LinkPassingRows(maps, slots);
  ASSERT_TRUE(links);
  EXPECT_EQ(links->sources[0][2], 3U);

  DataChunk input(schema);
  input.Append(Row({Value::Date("2024-01-31"), Value(1)}));
  input.Append(Row({Value(), Value(0)}));
  input.Append(Row({Value::DateFromDays(-3), Value(-1)}));
  input.SetSelection(std::array<uint32_t, 4>{2, 0, 1, 0});
  LambProjectionStage::Bound dag{};
  dag.stage = stage->items.front();
  std::vector<LambScalar::Input> views;
  ASSERT_TRUE(tile_bind_pool.Bind(input, dag.stage, views));
  std::array<std::array<int64_t, 4>, 4> values{};
  std::array<std::array<uint64_t, 1>, 4> nulls{};
  std::array<LambScalar::Output, 4> results{};
  for (size_t i = 0; i < results.size(); ++i)
    results[i] = {views.data(), nullptr, values[i].data(), nulls[i].data()};
  ASSERT_SUCCESS(TestInterpretNumericRoots(input, dag, results));
  EXPECT_EQ(values[0][0], Value::Date("1969-11-29").DateDays());
  EXPECT_EQ(values[0][1], Value::Date("2024-02-29").DateDays());
  EXPECT_EQ(values[0], values[1]);
  EXPECT_EQ(nulls[0], (std::array<uint64_t, 1>{4U}));
  if (JitInt64Kernels::Available()) {
    auto kernel = JitInt64Kernels::CompileStage(graph);
    ASSERT_TRUE(kernel);
    const auto interpreted = values;
    const auto missing = nulls;
    values = {};
    nulls = {};
    ASSERT_EQ(kernel->RunStage(results, input.Selection().data(), 4), 4U);
    EXPECT_EQ(nulls, missing);
    for (size_t i = 0; i < results.size(); ++i)
      for (size_t row = 0; row < input.Size(); ++row)
        if (((nulls[i][row >> 6] >> (row & 63U)) & 1U) == 0)
          EXPECT_EQ(values[i][row], interpreted[i][row]);
  }
  ProjectOp project(outputs, schema, stage);
  PipelineContext ctx(nullptr, QueryMemoryGrant{});
  bool exhausted = false;
  for (auto* context : std::array<PipelineContext*, 2>{nullptr, &ctx}) {
    DataChunk result;
    ASSERT_SUCCESS(
        TestProcessChunk(project, context, input, &result, &exhausted));
    ASSERT_EQ(result.Size(), input.Size());
    for (size_t row = 0; row < input.Size(); ++row) {
      for (size_t col = 0; col < outputs.size(); ++col) {
        ASSIGN_OR_ASSERT_FAIL(
            Value, expected,
            outputs[col].expression->TryEvaluate(input.RowAt(row), schema));
        const Value actual = result.RowAt(row)[col];
        EXPECT_EQ(actual.type, expected.type);
        EXPECT_EQ(actual, expected);
      }
    }
  }
}

TEST(HighProgramTest, DateBuiltinsPreserveMonthEndsAndMaskRangeErrors) {
  using F = ScalarFunctionId;
  const Schema schema(
      "t", {Column("d", ValueType::kDate), Column("n", ValueType::kInt64)});
  const auto day = ColumnValueExp("t.d"), n = ColumnValueExp("t.n");
  const auto leap = ConstantValueExp(Value::Date("2024-02-29"));
  const auto shifted = FunctionCallExp("add_months", {day, n});
  const auto decoded = FunctionCallExp("date_from_unix_date", {n});
  const auto days = FunctionCallExp("unix_date", {day});
  const auto one = BinaryExpressionExp(n, BinaryOperation::kEquals,
                                       ConstantValueExp(Value(1)));
  DataChunk input(schema);
  input.Append(Row({Value::Date("2024-01-31"), Value(1)}));
  input.Append(Row({Value::Date("2024-02-29"), Value(-1)}));
  input.Append(Row({Value::Date("2023-03-15"), Value()}));
  input.Append(Row({Value(), Value(1)}));
  input.Append(Row({Value::DateFromDays(kDateMinDays), Value(-1)}));
  input.Append(Row({Value::DateFromDays(kDateMaxDays), Value(2)}));
  input.Append(Row({Value::DateFromDays(0), Value(INT64_MAX)}));
  input.Append(Row({Value::DateFromDays(-1), Value(INT64_MIN)}));
  const std::vector<uint32_t> all{5, 0, 7, 3, 2, 6, 4, 1, 0};

  CheckBuiltinStage(schema, input, days, all, {}, F::kUnixDate,
                    ValueType::kInt64);
  CheckBuiltinStage(schema, input, decoded, {0, 4, 2, 5, 3, 1}, {6, 7},
                    F::kDateFromUnixDate, ValueType::kDate);
  CheckBuiltinStage(schema, input, FunctionCallExp("last_day", {day}), all, {},
                    F::kLastDay, ValueType::kDate);
  CheckBuiltinStage(schema, input, shifted, {1, 3, 0, 2, 1}, {4, 5, 6, 7},
                    F::kAddMonths, ValueType::kDate);
  CheckBuiltinStage(schema, input,
                    FunctionCallExp("months_between", {day, leap}), all, {},
                    F::kMonthsBetween, ValueType::kDouble);
  for (const auto& expr :
       {FunctionCallExp("if", {one, shifted, day}),
        FunctionCallExp("iferror", {shifted, leap}),
        FunctionCallExp("iferror", {decoded, day}),
        FunctionCallExp(
            "ifnull", {FunctionCallExp("date_from_unix_date", {days}), leap})})
    CheckBuiltinStage(schema, input, expr, all, {});
}

TEST(HighProgramTest, DateBranchesKeepDaysAndRecoverOnlySelectedErrors) {
  const Schema schema(
      "t", {Column("d", ValueType::kDate), Column("i", ValueType::kInt64)});
  const auto day = ColumnValueExp("t.d"), n = ColumnValueExp("t.i");
  const auto epoch = ConstantValueExp(Value::DateFromDays(0));
  const auto missing = ConstantValueExp(Value());
  const auto positive = BinaryExpressionExp(n, BinaryOperation::kGreaterThan,
                                            ConstantValueExp(Value(0)));
  const auto negative = BinaryExpressionExp(
      UnaryExpressionExp(n, UnaryOperation::kMinus),
      BinaryOperation::kGreaterThan, ConstantValueExp(Value(0)));
  const auto checked = FunctionCallExp("if", {negative, day, epoch});
  DataChunk input(schema);
  input.Append(Row({Value::DateFromDays(kDateMinDays), Value(INT64_MIN)}));
  input.Append(Row({Value::DateFromDays(kDateMaxDays), Value(-1)}));
  input.Append(Row({Value(), Value(1)}));
  input.Append(Row({Value::DateFromDays(-1), Value()}));
  const std::vector<uint32_t> all{1, 2, 3, 0, 1};

  EXPECT_FALSE(LambProjectionStage::Match(
      0, FunctionCallExp("if", {positive, day, n}), schema));
  CheckBuiltinStage(schema, input, checked, {1, 2, 3}, {0});
  for (const auto& expr : {CaseExpressionExp({{positive, day}}, nullptr),
                           FunctionCallExp("if", {positive, epoch, day}),
                           FunctionCallExp("coalesce", {missing, day, checked}),
                           FunctionCallExp("ifnull", {day, epoch}),
                           FunctionCallExp("iferror", {checked, day}),
                           FunctionCallExp("nulliferror", {checked}),
                           FunctionCallExp("iserror", {checked})})
    CheckBuiltinStage(schema, input, expr, all, {});
}

TEST(HighProgramTest, InSetPreservesDateAndSubstringNullsAndCheckedErrors) {
  ScopedEnvVar fast("TINYLAMB_DISABLE_FAST_IN", "0");
  const Schema schema(
      "t", {Column("d", ValueType::kDate), Column("s", ValueType::kVarChar),
            Column("n", ValueType::kInt64)});
  const auto d = ColumnValueExp("t.d"), s = ColumnValueExp("t.s"),
             n = ColumnValueExp("t.n");
  const auto day = [](int32_t days) {
    return ConstantValueExp(Value::DateFromDays(days));
  };
  const auto missing = ConstantValueExp(Value());
  const auto one = ConstantValueExp(Value(1));
  const auto dates =
      InExpressionExp(d, {day(-1), day(0), day(10), day(90), missing});
  const auto slice = FunctionCallExp("substr", {s, one, n});
  const auto text =
      InExpressionExp(slice, {ConstantValueExp(Value("é")),
                              ConstantValueExp(Value(std::string("a\0", 2))),
                              ConstantValueExp(Value("")),
                              ConstantValueExp(Value("z")), missing});
  DataChunk input(schema);
  input.Append(Row({Value::DateFromDays(-1), Value("éx"), Value(1)}));
  input.Append(Row({Value(), Value(std::string("a\0b", 3)), Value(2)}));
  input.Append(Row({Value::DateFromDays(3), Value("other"), Value(4)}));
  input.Append(Row({Value::DateFromDays(0), Value(), Value(-1)}));
  input.Append(Row({Value::DateFromDays(90), Value("err"), Value(-1)}));
  input.Append(Row({Value::DateFromDays(4), Value("end"), Value(0)}));
  const std::vector<uint32_t> all{4, 0, 1, 5, 2, 3, 0};

  CheckBuiltinStage(schema, input, dates, all, {});
  CheckBuiltinStage(
      schema, input,
      InExpressionExp(
          s, {ConstantValueExp(Value("éx")), ConstantValueExp(Value("err")),
              ConstantValueExp(Value("end")), ConstantValueExp(Value("z"))}),
      all, {});
  CheckBuiltinStage(schema, input, text, {1, 5, 0, 2, 3, 1}, {4});
  const auto active = BinaryExpressionExp(
      n, BinaryOperation::kGreaterThanEquals, ConstantValueExp(Value(0)));
  CheckBuiltinStage(schema, input,
                    BinaryExpressionExp(active, BinaryOperation::kAnd, text),
                    all, {});

  CheckBuiltinStage(schema, input, InExpressionExp(n, {one, one, one}), all,
                    {});
  CheckBuiltinStage(schema, input, InExpressionExp(d, {day(-1)}), all, {});
  CheckBuiltinStage(
      schema, input,
      InExpressionExp(s, {ConstantValueExp(Value("éx")), missing}), all, {});
  CheckBuiltinStage(schema, input, InExpressionExp(n, {missing, missing}), all,
                    {});
  CheckBuiltinStage(schema, input, InExpressionExp(n, {one, one, one, n}), all,
                    {});
  EXPECT_FALSE(LambProjectionStage::Match(
      0, InExpressionExp(n, {day(1), day(2), day(3), day(4)}), schema));
}

TEST(HighProgramTest, DynamicInStopsOnlyOnTrueAndChecksEmptyProbe) {
  const Schema schema(
      "t", {Column("n", ValueType::kInt64), Column("d", ValueType::kInt64)});
  const auto n = ColumnValueExp("t.n"), d = ColumnValueExp("t.d");
  const auto one = ConstantValueExp(Value(1));
  const auto checked = BinaryExpressionExp(ConstantValueExp(Value(10)),
                                           BinaryOperation::kModulo, d);
  DataChunk input(schema);
  input.Append(Row({Value(1), Value(0)}));
  input.Append(Row({Value(2), Value(0)}));
  input.Append(Row({Value(), Value(0)}));
  input.Append(Row({Value(0), Value(2)}));
  input.Append(Row({Value(3), Value(2)}));
  input.Append(Row({Value(), Value(2)}));
  input.Append(Row({Value(3), Value()}));

  const auto predicate = InExpressionExp(n, {one, checked});
  CheckBuiltinStage(schema, input, predicate, {6, 3, 0, 4, 5, 0}, {1, 2});
  CheckBuiltinStage(schema, input, InExpressionExp(n, {checked}), {3, 4, 5, 6},
                    {0, 1, 2});
  CheckBuiltinStage(schema, input, InExpressionExp(checked, {}), {6, 4, 3},
                    {0, 1, 2});

  LambLiteralFrame frame;
  auto stage = LambProjectionStage::Match(0, predicate, schema, &frame);
  ASSERT_TRUE(stage);
  EXPECT_EQ(frame.words, (std::vector<int64_t>{1, 10}));
  EXPECT_TRUE(frame.sets.empty());
  LambLiteralFrame rebound;
  const auto next = InExpressionExp(n, {ConstantValueExp(Value(2)), checked});
  EXPECT_EQ(LambProjectionStage::Match(0, next, schema, &rebound), stage);
  EXPECT_EQ(rebound.words, (std::vector<int64_t>{2, 10}));
  CheckBuiltinStage(schema, input, next, {1, 5, 3}, {0, 2});

  auto& program = stage->program;
  const auto& or_inst = program.code.back();
  ASSERT_EQ(or_inst.op, BinaryOperation::kOr);
  const auto& first = program.code[or_inst.lhs];
  const auto& second = program.code[or_inst.rhs];
  // Dynamic IN shares the dominating probe SSA ID directly under kOrRight.
  EXPECT_EQ(second.lhs, first.lhs);
  const uint32_t rhs_mask = program.MaskOf(or_inst.rhs);
  ASSERT_NE(rhs_mask, LambScalar::kRootMask);
  EXPECT_EQ(program.code[rhs_mask - 1].GetMaskOp(),
            LambScalar::MaskOp::kOrRight);
  EXPECT_EQ(program.code[rhs_mask - 1].lhs, or_inst.lhs);
}

TEST(HighProgramTest, DynamicStringInKeepsProbeAcrossNullableCandidates) {
  ScopedEnvVar fast("TINYLAMB_DISABLE_FAST_IN", "0");
  const Schema schema(
      "t", {Column("s", ValueType::kVarChar), Column("p", ValueType::kVarChar),
            Column("n", ValueType::kInt64)});
  const auto s = ColumnValueExp("t.s"), p = ColumnValueExp("t.p"),
             n = ColumnValueExp("t.n");
  const auto missing = ConstantValueExp(Value());
  const Value key(std::string(48, 'q') + std::string("\0end", 4));
  const auto literal = ConstantValueExp(key);
  const auto q = ConstantValueExp(Value("q"));
  const auto checked = FunctionCallExp("repeat", {q, n});
  const auto computed = FunctionCallExp("lower", {s});
  DataChunk input(schema);
  input.Append(Row({Value("hit"), Value("hit"), Value(-1)}));
  input.Append(Row({Value("miss"), Value("other"), Value(-1)}));
  input.Append(Row({Value(), Value("other"), Value(-1)}));
  input.Append(Row({key, Value(), Value(-1)}));
  input.Append(Row({Value("qq"), Value("x"), Value(2)}));
  input.Append(Row({Value("QQ"), key, Value(2)}));
  input.Append(Row({Value(), Value(), Value(1)}));
  input.Append(Row({key, Value("x"), Value(1)}));
  input.Append(Row({Value("no"), Value("x"), Value(1)}));

  // A successful comparison after UNKNOWN still suppresses the failing tail.
  for (const auto& probe : {s, computed}) {
    auto expr = InExpressionExp(probe, {p, missing, literal, checked});
    CheckBuiltinStage(schema, input, expr, {3, 0, 7, 6, 5, 4, 8, 3}, {1, 2});
    CheckBuiltinStage(schema, input, InExpressionExp(probe, {p, q, checked}),
                      {0, 4, 5, 6, 7, 8, 0}, {1, 2, 3});
  }
  CheckBuiltinStage(schema, input,
                    InExpressionExp(literal, {p, missing, s, checked}),
                    {3, 7, 5, 6, 4, 8, 3}, {0, 1, 2});
  CheckBuiltinStage(schema, input,
                    InExpressionExp(missing, {missing, s, checked}),
                    {7, 6, 4, 5}, {0, 1, 2, 3});
  CheckBuiltinStage(schema, input, InExpressionExp(checked, {}), {7, 6, 4, 5},
                    {0, 1, 2, 3});
  CheckBuiltinStage(schema, input, InExpressionExp(s, {}), {2, 0, 3, 2}, {});

  Column ci("p", ValueType::kVarChar);
  ci.SetCollation(2);
  const Schema collated("t", {Column("s", ValueType::kVarChar), ci});
  EXPECT_FALSE(LambProjectionStage::Match(
      0, InExpressionExp(p, {s, missing, literal}), collated));
  EXPECT_FALSE(LambProjectionStage::Match(
      0, InExpressionExp(s, {literal, missing, p}), collated));
}

TEST(HighProgramTest, DynamicStringInRebindsProbeAndDefersCollationConflict) {
  ScopedEnvVar fast("TINYLAMB_DISABLE_FAST_IN", "0");
  const Schema schema("t", {Column("a", ValueType::kVarChar),
                            Column("b", ValueType::kVarChar)});
  const auto a = ColumnValueExp("a"), b = ColumnValueExp("b");
  const auto literal = [](const char* text) {
    return ConstantValueExp(Value(text));
  };
  const auto predicate = [&](const char* text) {
    return InExpressionExp(literal(text), {a, literal("other"), b});
  };
  auto item = LambProjectionStage::Match(0, predicate("initial"), schema);
  ASSERT_TRUE(item);
  LambProjectionStage::Bound bound{};
  bound.stage = *item;
  if (JitInt64Kernels::Available()) {
    bound.kernel = JitInt64Kernels::CompileStage(item->program);
    ASSERT_TRUE(bound.kernel);
  }
  DataChunk plain(schema);
  plain.Append(Row({Value("x"), Value("y")}));

  for (auto text : {"a long probe outside inline storage", "y", "z"}) {
    {
      LambLiteralFrame frame;
      ASSERT_EQ(LambProjectionStage::Match(0, predicate(text), schema, &frame),
                item);
      bound.literals = frame;
    }
    bool attempted = false;
    ASSIGN_OR_ASSERT_FAIL(ColumnVector, output,
                          TestEvalBound(bound, plain, schema, &attempted));

    EXPECT_EQ(attempted, bound.kernel.has_value());
    EXPECT_EQ(output.ValueAt(0), Value(std::string_view(text) == "y"));
  }

  const auto expr = InExpressionExp(a, {literal("hit"), b});
  item = LambProjectionStage::Match(0, expr, schema, &bound.literals);
  ASSERT_TRUE(item);
  bound.stage = *item;
  bound.kernel = JitInt64Kernels::CompileStage(item->program);
  for (auto text : {"HIT", "miss"}) {
    DataChunk input(schema);
    input.Append(
        Row({Value(text).WithCollation(2), Value("other").WithCollation(1)}));

    const auto ast = expr->TryEvaluate(input.RowAt(0), schema);
    bool attempted = false;
    auto result = TestEvalBound(bound, input, schema, &attempted);

    EXPECT_FALSE(attempted);
    ASSERT_EQ(result.GetStatus().GetCode(), ast.GetStatus().GetCode());
    if (std::string_view(text) == "HIT") {
      ASSERT_TRUE(result.HasValue());
      EXPECT_EQ(result.Value().ValueAt(0), Value(true));
    } else {
      EXPECT_EQ(result.GetStatus().GetCode(), StatusCode::kInvalidArgument);
    }
  }
}

TEST(HighProgramTest, BytesComparisonAndNullIfObserveEveryByte) {
  using Op = BinaryOperation;
  const Schema schema(
      "t", {Column("l", ValueType::kBytes), Column("r", ValueType::kBytes),
            Column("s", ValueType::kVarChar)});
  const auto l = ColumnValueExp("t.l"), r = ColumnValueExp("t.r"),
             s = ColumnValueExp("t.s");
  const auto literal =
      ConstantValueExp(Value::Bytes(std::string("a\0\xff", 3)));
  DataChunk input(schema);
  auto add = [&](Value lhs, Value rhs) {
    input.Append(Row({std::move(lhs), std::move(rhs), Value("x")}));
  };
  add(Value(), Value());
  add(Value::Bytes(""), Value());
  add(Value(), Value::Bytes(""));
  add(Value::Bytes(""), Value::Bytes(""));
  add(Value::Bytes(""), Value::Bytes(std::string("\0", 1)));
  add(Value::Bytes("\x80"), Value::Bytes("\x7f"));
  add(Value::Bytes(std::string("a\0\xfe", 3)),
      Value::Bytes(std::string("a\0\xff", 3)));
  add(Value::Bytes(std::string("a\0\xff", 3)), Value::Bytes("a"));
  add(Value::Bytes("2024-01-01 00:00:00+00"),
      Value::Bytes("2024-01-01 01:00:00+01"));
  for (size_t n : {7U, 8U, 11U, 12U, 13U, 15U, 16U, 17U, 31U, 32U, 33U}) {
    const std::string prefix(n, '\x80');
    add(Value::Bytes(prefix), Value::Bytes(prefix));
    add(Value::Bytes(prefix + '\0'), Value::Bytes(prefix));
    add(Value::Bytes(prefix + '\x7f'), Value::Bytes(prefix + '\xff'));
  }
  std::vector<uint32_t> rows{7, 6, 0};
  for (size_t i = input.Size(); i > 0; --i)
    rows.push_back(static_cast<uint32_t>(i - 1));

  for (auto op : {Op::kEquals, Op::kNotEquals, Op::kLessThan,
                  Op::kLessThanEquals, Op::kGreaterThan, Op::kGreaterThanEquals,
                  Op::kIsDistinctFrom, Op::kIsNotDistinctFrom}) {
    SCOPED_TRACE(static_cast<int>(op));
    CheckBuiltinStage(schema, input, BinaryExpressionExp(l, op, r), rows, {});
    CheckBuiltinStage(schema, input, BinaryExpressionExp(literal, op, l), rows,
                      {});
    CheckBuiltinStage(schema, input, BinaryExpressionExp(r, op, literal), rows,
                      {});
    EXPECT_FALSE(
        LambProjectionStage::Match(0, BinaryExpressionExp(l, op, s), schema));
    EXPECT_FALSE(
        LambProjectionStage::Match(0, BinaryExpressionExp(s, op, r), schema));
  }
  for (const auto& expr : {FunctionCallExp("nullif", {l, r}),
                           FunctionCallExp("nullif", {literal, l}),
                           FunctionCallExp("nullif", {r, literal})})
    CheckBuiltinStage(schema, input, expr, rows, {});
  EXPECT_FALSE(
      LambProjectionStage::Match(0, FunctionCallExp("nullif", {l, s}), schema));
  EXPECT_FALSE(
      LambProjectionStage::Match(0, FunctionCallExp("nullif", {s, r}), schema));
}

TEST(HighProgramTest, DynamicBytesInReusesRawLiteralAfterUnknown) {
  ScopedEnvVar fast("TINYLAMB_DISABLE_FAST_IN", "0");
  const Schema schema(
      "t", {Column("a", ValueType::kBytes), Column("b", ValueType::kBytes),
            Column("n", ValueType::kInt64)});
  const auto a = ColumnValueExp("t.a"), b = ColumnValueExp("t.b"),
             n = ColumnValueExp("t.n");
  const Value key =
      Value::Bytes(std::string(32, '\x80') + std::string("\0\xff", 2));
  const auto literal = ConstantValueExp(key);
  const auto missing = ConstantValueExp(Value());
  const auto empty = ConstantValueExp(Value::Bytes(""));
  const auto checked = FunctionCallExp("repeat", {a, n});
  DataChunk input(schema);
  input.Append(Row({key, Value::Bytes("x"), Value(-1)}));
  input.Append(Row({Value::Bytes("x"), key, Value(-1)}));
  input.Append(
      Row({Value::Bytes(std::string(32, '\x80')), Value(), Value(-1)}));
  input.Append(Row({Value::Bytes(""), Value::Bytes("x"), Value(2)}));
  input.Append(Row({Value(), Value::Bytes(""), Value(1)}));
  input.Append(Row({Value::Bytes("x"), Value::Bytes("xx"), Value(2)}));
  input.Append(Row({Value::Bytes("x"), Value::Bytes("xy"), Value(2)}));

  CheckBuiltinStage(schema, input,
                    InExpressionExp(literal, {empty, missing, a, b, checked}),
                    {1, 0, 4, 5, 6, 3, 1}, {2});
  CheckBuiltinStage(schema, input, InExpressionExp(b, {a, literal, checked}),
                    {1, 3, 4, 5, 6, 5}, {0, 2});
  CheckBuiltinStage(schema, input, InExpressionExp(checked, {empty, a, b}),
                    {6, 3, 4, 5, 3}, {0, 1, 2});
  CheckBuiltinStage(schema, input, InExpressionExp(checked, {}), {6, 4, 5},
                    {0, 1, 2});
  const auto text = ConstantValueExp(Value("x"));
  EXPECT_FALSE(LambProjectionStage::Match(
      0, InExpressionExp(a, {b, missing, text}), schema));
  EXPECT_FALSE(
      LambProjectionStage::Match(0, InExpressionExp(text, {a, b}), schema));
}

TEST(HighProgramTest, DynamicInComparesMixedNumbersAndNullableDates) {
  using enum ValueType;
  const Schema schema("t", {Column("n", kInt64), Column("x", kDouble),
                            Column("a", kNumeric), Column("d", kDate)});
  const auto n = ColumnValueExp("t.n"), x = ColumnValueExp("t.x"),
             a = ColumnValueExp("t.a"), d = ColumnValueExp("t.d");
  const auto missing = ConstantValueExp(Value());
  const auto epoch = ConstantValueExp(Value::DateFromDays(0));
  DataChunk input(schema);
  input.Append(
      Row({Value(1), Value(1.5), Value::Numeric(Numeric128::FromInt64(1, 3)),
           Value::DateFromDays(0)}));
  input.Append(Row({Value(0), Value(-0.0), Value::Numeric(Numeric128::Zero(2)),
                    Value::DateFromDays(-1)}));
  input.Append(Row({Value(2), Value(1.0), Value(), Value()}));
  input.Append(Row({Value(), Value(), Value::Numeric(Numeric128::Zero()),
                    Value::DateFromDays(1)}));

  for (const auto& expr :
       {InExpressionExp(n, {x, missing, a}), InExpressionExp(x, {missing, n}),
        InExpressionExp(a, {missing, n, x}),
        InExpressionExp(d, {missing, epoch, d})})
    CheckBuiltinStage(schema, input, expr, {2, 1, 0, 3, 1}, {});
}

TEST(HighProgramTest,
     ComparisonAndNullIfBindMissingOperandsWithoutSkippingErrors) {
  using enum ValueType;
  const Schema schema(
      "t", {Column("n", kInt64), Column("x", kDouble), Column("a", kNumeric),
            Column("d", kDate), Column("s", kVarChar)});
  const auto missing = ConstantValueExp(Value());
  DataChunk input(schema);
  input.Append(
      Row({Value(2), Value(-0.0), Value::Numeric(Numeric128::FromInt64(5, 2)),
           Value::DateFromDays(-1), Value("text")}));
  input.Append(Row({Value(), Value(), Value(), Value(), Value()}));
  input.Append(Row({Value(0), Value(3.5), Value::Numeric(Numeric128::Zero(4)),
                    Value::DateFromDays(1), Value("")}));
  const std::vector<uint32_t> all{1, 0, 2, 0};
  for (auto name : {"n", "x", "a", "d", "s"}) {
    SCOPED_TRACE(name);
    const auto column = ColumnValueExp(name);
    for (auto op : {BinaryOperation::kEquals, BinaryOperation::kIsDistinctFrom,
                    BinaryOperation::kIsNotDistinctFrom}) {
      CheckBuiltinStage(schema, input, BinaryExpressionExp(column, op, missing),
                        all, {});
      CheckBuiltinStage(schema, input, BinaryExpressionExp(missing, op, column),
                        all, {});
    }
    CheckBuiltinStage(schema, input,
                      FunctionCallExp("nullif", {column, missing}), all, {});
    CheckBuiltinStage(schema, input,
                      FunctionCallExp("nullif", {missing, column}), all, {});
  }
  const auto checked =
      BinaryExpressionExp(ConstantValueExp(Value(10)), BinaryOperation::kModulo,
                          ColumnValueExp("n"));
  for (const auto& expr :
       {BinaryExpressionExp(missing, BinaryOperation::kEquals, checked),
        BinaryExpressionExp(checked, BinaryOperation::kIsDistinctFrom, missing),
        FunctionCallExp("nullif", {missing, checked})})
    CheckBuiltinStage(schema, input, expr, {0, 1}, {2});
}

TEST(HighProgramTest, UntypedNullArithmeticKeepsPromotionAndOperandErrors) {
  using enum BinaryOperation;
  using enum ValueType;
  const Schema schema(
      "t", {Column("i", kInt64), Column("d", kDouble), Column("n", kNumeric)});
  const auto missing = ConstantValueExp(Value());
  const auto i = ColumnValueExp("t.i");
  DataChunk input(schema);
  input.Append(Row(
      {Value(2), Value(-0.0), Value::Numeric(Numeric128::FromInt64(5, 2))}));
  input.Append(Row({Value(), Value(), Value()}));
  input.Append(Row({Value(0), Value(1.5), Value::Numeric(Numeric128::Zero())}));
  input.Append(Row({Value(INT64_MAX), Value(1.0), Value()}));

  for (const auto& arg :
       {i, ColumnValueExp("t.d"), ColumnValueExp("t.n"), missing}) {
    for (auto op : {kAdd, kSubtract, kMultiply, kDivide, kModulo, kShiftLeft,
                    kShiftRight}) {
      const auto tag = arg->ResultType(schema).GetType();
      if (op == kModulo && tag == TypeTag::kDouble) continue;
      if ((op == kShiftLeft || op == kShiftRight) && arg != i && arg != missing)
        continue;
      for (const auto& expr : {BinaryExpressionExp(missing, op, arg),
                               BinaryExpressionExp(arg, op, missing)}) {
        SCOPED_TRACE(expr->ToString());
        const auto item = LambProjectionStage::Match(0, expr, schema);
        ASSERT_TRUE(item);
        const auto result = expr->ResultType(schema).GetType();
        EXPECT_EQ(item->program.code.back().type,
                  result == TypeTag::kNumeric  ? kNumeric
                  : result == TypeTag::kDouble ? kDouble
                                               : kInt64);
        CheckBuiltinStage(schema, input, expr, {2, 1, 0, 2, 3}, {});
      }
    }
  }
  const auto sum = BinaryExpressionExp(i, kAdd, i);
  const auto rem = BinaryExpressionExp(ConstantValueExp(Value(1)), kModulo, i);
  for (const auto& expr : {BinaryExpressionExp(missing, kMultiply, sum),
                           BinaryExpressionExp(sum, kSubtract, missing)})
    CheckBuiltinStage(schema, input, expr, {0, 1, 2}, {3});
  CheckBuiltinStage(schema, input, BinaryExpressionExp(missing, kDivide, rem),
                    {0, 1, 3}, {2});
}

TEST(HighProgramTest, SharedNullIfRetainsLeftLaneAcrossConsumers) {
  TestTileBindPool tile_bind_pool;
  const Schema schema(
      "t", {Column("x", ValueType::kDouble), Column("n", ValueType::kInt64)});
  auto x = ColumnValueExp("t.x"), n = ColumnValueExp("t.n");
  auto missing = FunctionCallExp("nullif", {x, n});
  auto test = UnaryExpressionExp(missing, UnaryOperation::kIsNull);
  auto rhs = FunctionCallExp("nullif", {n, x});
  std::vector<NamedExpression> outputs{
      {"lhs", missing}, {"missing", test}, {"rhs", rhs}, {"dup", missing}};
  auto high = ImportHigh(std::make_shared<ProjectionPlan>(
      std::make_shared<ValuesPlan>(
          schema, std::vector<Row>{Row({Value(1.0), Value(1)})}),
      outputs));
  ASSERT_SUCCESS(high.GetStatus());
  auto stage = high.Instructions().back().ProjectionStage();
  ASSERT_TRUE(stage);
  ASSERT_EQ(stage->items.size(), 1U);
  auto& graph = stage->items.front().program;
  ASSERT_EQ(graph.outputs, (std::vector<uint32_t>{2, 3, 4, 2}));
  EXPECT_EQ(graph.code[3].lhs, 2U);
  EXPECT_EQ(graph.code[4].lhs, 1U);
  EXPECT_EQ(graph.code[4].rhs, 0U);
  auto filter = LambFilterStage::Match(test, schema);
  ASSERT_TRUE(filter);
  const LambScalar* programs[] = {&graph};
  const std::span<const size_t> columns[] = {filter->predicate->inputs,
                                             stage->items.front().inputs};
  auto links = filter->predicate->program.LinkPassingRows(programs, columns);
  ASSERT_TRUE(links);
  EXPECT_EQ(links->sources[0][2], 3U);

  DataChunk input(schema);
  input.Append(Row({Value(-0.0), Value(1)}));
  input.Append(Row({Value(2.0), Value(2)}));
  input.Append(Row({Value(), Value(7)}));
  input.Append(Row({Value(1.5), Value()}));
  input.SetSelection(std::array<uint32_t, 5>{0, 1, 2, 3, 0});
  LambProjectionStage::Bound dag{};
  dag.stage = stage->items.front();
  std::vector<LambScalar::Input> views;
  ASSERT_TRUE(tile_bind_pool.Bind(input, dag.stage, views));
  std::array<std::array<int64_t, 5>, 4> bits{};
  std::array<std::array<uint64_t, 1>, 4> nulls{};
  std::array<LambScalar::Output, 4> results{};
  for (size_t i = 0; i < results.size(); ++i)
    results[i] = {views.data(), nullptr, bits[i].data(), nulls[i].data()};
  auto check = [&] {
    EXPECT_EQ(nulls[0], (std::array<uint64_t, 1>{6U}));
    EXPECT_EQ(nulls[2], (std::array<uint64_t, 1>{10U}));
    EXPECT_EQ(bits[1], (std::array<int64_t, 5>{0, 1, 1, 0, 0}));
    EXPECT_EQ(bits[2][2], 7);
    for (size_t root : {0U, 3U}) {
      EXPECT_EQ(nulls[root], nulls[0]);
      EXPECT_EQ(bits[root][0], std::bit_cast<int64_t>(-0.0));
      EXPECT_EQ(bits[root][3], std::bit_cast<int64_t>(1.5));
    }
  };

  ASSERT_SUCCESS(TestInterpretNumericRoots(input, dag, results));
  check();
  if (JitInt64Kernels::Available()) {
    auto kernel = JitInt64Kernels::CompileStage(graph);
    ASSERT_TRUE(kernel);
    bits = {};
    nulls = {};
    ASSERT_EQ(kernel->RunStage(results, input.Selection().data(), 5), 5U);
    check();
  }
}

TEST(HighProgramTest, SharedNullIfEvaluatesCheckedRightForMissingLeft) {
  TestTileBindPool tile_bind_pool;
  const Schema schema(
      "t", {Column("x", ValueType::kInt64), Column("n", ValueType::kInt64)});
  auto x = ColumnValueExp("t.x"), n = ColumnValueExp("t.n");
  auto checked = BinaryExpressionExp(n, BinaryOperation::kAdd, n);
  auto result = FunctionCallExp("nullif", {x, checked});
  std::vector<NamedExpression> outputs{
      {"conditional", result}, {"sibling", FunctionCallExp("nullif", {x, n})}};
  auto high = ImportHigh(std::make_shared<ProjectionPlan>(
      std::make_shared<ValuesPlan>(
          schema, std::vector<Row>{Row({Value(), Value(INT64_MAX)})}),
      outputs));
  ASSERT_SUCCESS(high.GetStatus());
  auto stage = high.Instructions().back().ProjectionStage();
  ASSERT_TRUE(stage);
  ASSERT_EQ(stage->items.size(), 1U);
  LambProjectionStage::Bound dag{};
  dag.stage = stage->items.front();
  DataChunk input(schema);
  input.Append(Row({Value(), Value(INT64_MAX)}));
  std::vector<LambScalar::Input> views;
  ASSERT_TRUE(tile_bind_pool.Bind(input, dag.stage, views));
  int64_t bits[2]{};
  uint64_t nulls[2]{};
  const LambScalar::Output results[] = {
      {views.data(), nullptr, bits, nulls},
      {nullptr, nullptr, bits + 1, nulls + 1}};

  auto expected = result->TryEvaluate(input.RowAt(0), schema);
  ASSERT_FALSE(expected.HasValue());
  auto status = TestInterpretNumericRoots(input, dag, results);

  EXPECT_EQ(status.GetCode(), expected.GetStatus().GetCode());
  if (JitInt64Kernels::Available()) {
    auto kernel = JitInt64Kernels::CompileStage(dag.stage.program);
    ASSERT_TRUE(kernel);
    EXPECT_EQ(kernel->RunStage(results, nullptr, 1), UINT64_MAX);
  }
}

TEST(HighProgramTest, NullIfChecksBothArgumentsAndReturnsTheOriginalLeftLane) {
  const Schema schema(
      "t", {Column("n", ValueType::kInt64), Column("x", ValueType::kDouble),
            Column("s", ValueType::kVarChar), Column("d", ValueType::kDate)});
  const auto n = ColumnValueExp("t.n"), x = ColumnValueExp("t.x"),
             s = ColumnValueExp("t.s"), d = ColumnValueExp("t.d");
  const auto day = Value::DateFromDays(-1);
  const auto a = ConstantValueExp(Value("a"));
  const auto one = ConstantValueExp(Value(1));
  const auto slice = FunctionCallExp("substr", {a, one, n});
  auto nullif = [](const Expression& left, const Expression& right) {
    return FunctionCallExp("nullif", {left, right});
  };
  DataChunk input(schema);
  input.Append(Row({Value(1), Value(1.0), Value("a"), day}));
  input.Append(
      Row({Value(2), Value(-0.0), Value("ab"), Value::DateFromDays(3)}));
  input.Append(Row({Value(), Value(1.5), Value(), Value()}));
  input.Append(Row({Value(3), Value(), Value("b"), day}));
  input.Append(Row({Value(-1), Value(0.0), Value(), day}));
  const std::vector<uint32_t> order{2, 1, 0, 3, 1, 4};

  CheckBuiltinStage(schema, input, nullif(n, x), order, {});
  CheckBuiltinStage(schema, input, nullif(x, n), order, {});
  CheckBuiltinStage(schema, input, nullif(d, ConstantValueExp(day)), order, {});
  CheckBuiltinStage(schema, input, nullif(s, a), order, {});
  CheckBuiltinStage(schema, input, nullif(a, s), order, {});
  CheckBuiltinStage(schema, input, nullif(nullif(a, s), s), order, {});
  CheckBuiltinStage(schema, input, nullif(s, slice), {2, 1, 0, 3}, {4});
  CheckBuiltinStage(schema, input,
                    FunctionCallExp("iferror", {nullif(s, slice), a}), order,
                    {});

  auto item = LambProjectionStage::Match(0, nullif(x, n), schema);
  ASSERT_TRUE(item);
  auto& root = item->program.code.back();
  ASSERT_EQ(root.kind, LambScalar::Kind::kNullIf);
  root.type = ValueType::kInt64;
  EXPECT_FALSE(item->program.Valid());
  root.type = ValueType::kDouble;
  root.op = BinaryOperation::kAdd;
  EXPECT_FALSE(item->program.Valid());
}

TEST(HighProgramTest, TextDistinctnessEvaluatesBothNullableOperands) {
  using Op = BinaryOperation;
  const Schema schema(
      "t", {Column("s", ValueType::kVarChar), Column("n", ValueType::kInt64)});
  const auto s = ColumnValueExp("t.s");
  const auto slice = FunctionCallExp(
      "substr", {ConstantValueExp(Value("a")), ConstantValueExp(Value(1)),
                 ColumnValueExp("t.n")});
  DataChunk input(schema);
  input.Append(Row({Value(), Value(-1)}));
  input.Append(Row({Value(), Value()}));
  input.Append(Row({Value("a"), Value(1)}));
  input.Append(Row({Value("a"), Value()}));
  input.Append(Row({Value("b"), Value(1)}));
  const std::vector<uint32_t> good{1, 3, 2, 4, 1};

  for (auto op : {Op::kIsDistinctFrom, Op::kIsNotDistinctFrom}) {
    CheckBuiltinStage(schema, input, BinaryExpressionExp(s, op, slice), good,
                      {0});
    CheckBuiltinStage(schema, input, BinaryExpressionExp(slice, op, s), good,
                      {0});
  }
}

TEST(HighProgramTest, TextComparisonsBindRelocatableLiteralsAndMaskNulls) {
  TestTileBindPool tile_bind_pool;
  using Op = BinaryOperation;
  const Schema schema("t", {Column("s", ValueType::kVarChar),
                            Column("r", ValueType::kVarChar)});
  const auto s = ColumnValueExp("t.s"), r = ColumnValueExp("t.r");
  const auto long_text = std::string(87, 'a');
  const auto nul = std::string("a\0z", 3);
  DataChunk input(schema);
  input.Append(Row({Value(), Value("a")}));
  input.Append(Row({Value(""), Value()}));
  input.Append(
      Row({Value(std::string(long_text)), Value(std::string(long_text))}));
  input.Append(Row({Value(std::string(nul)), Value("a")}));
  input.Append(
      Row({Value("2024-01-01T00:00:00Z"), Value("2023-12-31T19:00:00-05:00")}));
  input.Append(Row({Value("あ"), Value("い")}));
  input.Append(Row({Value(), Value()}));
  const std::vector<uint32_t> selected{3, 2, 4, 0, 5, 1, 2, 6};
  input.SetSelection(selected);
  auto check = [&](const Expression& expr) {
    LambProjectionStage::Bound source{};
    auto stage = LambProjectionStage::Match(0, expr, schema, &source.literals);
    ASSERT_TRUE(stage) << expr->ToString();
    source.stage = *stage;
    LambProjectionStage::Bound bound{source.stage, source.literals, {}};
    source.literals = {};
    for (bool jit : {false, true}) {
      if (jit) {
        if (!JitInt64Kernels::Available()) break;
        bound.kernel = JitInt64Kernels::CompileStage(stage->program);
        ASSERT_TRUE(bound.kernel);
        std::vector<LambScalar::Input> views;
        ASSERT_TRUE(tile_bind_pool.Bind(input, *stage, views));
        std::vector<int64_t> bits(input.Size());
        std::vector<uint64_t> nulls((input.Size() + 63U) / 64U);
        ASSERT_EQ(bound.kernel->RunStage(views.data(), bound.literals.data(),
                                         selected.data(), input.Size(),
                                         bits.data(), nulls.data()),
                  input.Size());
      }
      bool attempted = false;
      ASSIGN_OR_ASSERT_FAIL(ColumnVector, out,
                            TestEvalBound(bound, input, schema, &attempted));

      EXPECT_EQ(attempted, jit);
      for (size_t i = 0; i < input.Size(); ++i) {
        ASSIGN_OR_ASSERT_FAIL(Value, ast,
                              expr->TryEvaluate(input.RowAt(i), schema));
        EXPECT_EQ(out.ValueAt(i), ast) << expr->ToString() << " row " << i;
      }
    }
  };
  const auto a = ConstantValueExp(Value(std::string(nul)));
  const auto b = ConstantValueExp(Value(std::string(long_text)));
  for (auto op : {Op::kEquals, Op::kNotEquals, Op::kLessThan,
                  Op::kLessThanEquals, Op::kGreaterThan, Op::kGreaterThanEquals,
                  Op::kIsDistinctFrom, Op::kIsNotDistinctFrom}) {
    check(BinaryExpressionExp(s, op, r));
    check(BinaryExpressionExp(s, op, a));
    check(BinaryExpressionExp(b, op, s));
  }
  check(BinaryExpressionExp(BinaryExpressionExp(s, Op::kEquals, b), Op::kOr,
                            BinaryExpressionExp(s, Op::kEquals, a)));
  for (auto op : {Op::kLike, Op::kNotLike}) {
    for (const char* pattern : {"a%", "%a%", "_", "a_z", R"(a\%)", "%__%"})
      check(BinaryExpressionExp(s, op, ConstantValueExp(Value(pattern))));
    check(BinaryExpressionExp(s, op, r));
  }
  const auto invalid =
      BinaryExpressionExp(s, Op::kLike, ConstantValueExp(Value("bad\\")));
  const auto nonnull = UnaryExpressionExp(s, UnaryOperation::kIsNotNull);
  check(BinaryExpressionExp(nonnull, Op::kOr, invalid));
  LambProjectionStage::Bound bad{};
  auto bad_stage =
      LambProjectionStage::Match(0, invalid, schema, &bad.literals);
  ASSERT_TRUE(bad_stage);
  bad.stage = *bad_stage;
  if (JitInt64Kernels::Available()) {
    bad.kernel = JitInt64Kernels::CompileStage(bad.stage.program);
    ASSERT_TRUE(bad.kernel);
  }
  bool attempted = false;
  const auto expected = invalid->TryEvaluate(input.RowAt(0), schema);
  const auto result = TestEvalBound(bad, input, schema, &attempted);
  ASSERT_FALSE(expected.HasValue());
  ASSERT_FALSE(result.HasValue());
  EXPECT_EQ(result.GetStatus(), expected.GetStatus());
  EXPECT_EQ(result.GetStatus().GetMessage(), expected.GetStatus().GetMessage());
  EXPECT_EQ(attempted, JitInt64Kernels::Available());
  check(UnaryExpressionExp(s, UnaryOperation::kIsNull));
  check(UnaryExpressionExp(s, UnaryOperation::kIsNotNull));
  check(BinaryExpressionExp(s, Op::kEquals, ConstantValueExp(Value(""))));
  Column ci("s", ValueType::kVarChar);
  ci.SetCollation(2);
  EXPECT_FALSE(LambProjectionStage::Match(
      0, BinaryExpressionExp(s, Op::kEquals, a), Schema("t", {ci})));
  EXPECT_FALSE(LambProjectionStage::Match(
      0,
      BinaryExpressionExp(s, Op::kEquals,
                          ConstantValueExp(Value("a").WithCollation(2))),
      schema));
}

TEST(HighProgramTest, LikeKernelRebindsExactPrefixAndEscapedPatterns) {
  TestTileBindPool tile_bind_pool;
  using Op = BinaryOperation;
  ScopedEnvVar fast("TINYLAMB_DISABLE_FAST_IN", "0");
  const Schema schema("t", {Column("s", ValueType::kVarChar),
                            Column("p", ValueType::kVarChar)});
  const auto s = ColumnValueExp("t.s"), p = ColumnValueExp("t.p");
  const std::string nul("z\0x", 3);
  const std::string key = "あいうえ" + nul;
  DataChunk input(schema);
  input.Append(Row({Value(), Value("bad\\")}));
  input.Append(Row({Value(""), Value("")}));
  input.Append(Row({Value("あ%"), Value(R"(あ\%)")}));
  input.Append(Row({Value("あ_"), Value(R"(あ\_%)")}));
  input.Append(Row({Value(std::string(key)), Value(key + "%")}));
  input.Append(Row({Value(key + "!"), Value("あ%_")}));
  input.Append(Row({Value("bad"), Value("bad\\")}));
  input.Append(Row({Value("あいうえ"), Value()}));
  input.Append(Row({Value(std::string(nul)), Value("z_x")}));
  const std::vector<uint32_t> order{5, 7, 3, 8, 0, 4, 2, 1, 4};
  const auto zero = ConstantValueExp(Value(0));
  auto recover = [&](const Expression& predicate) {
    auto result =
        FunctionCallExp("if", {predicate, ConstantValueExp(Value(1)), zero});
    return FunctionCallExp("iferror", {result, ConstantValueExp(Value(-1))});
  };
  for (auto op : {Op::kLike, Op::kNotLike}) {
    SCOPED_TRACE(static_cast<int>(op));
    const auto dynamic = BinaryExpressionExp(s, op, p);
    CheckBuiltinStage(schema, input, dynamic, order, {6});
    auto all = order;
    all.push_back(6);
    CheckBuiltinStage(schema, input, recover(dynamic), all, {});
    const auto skip =
        BinaryExpressionExp(s, Op::kEquals, ConstantValueExp(Value("bad")));
    CheckBuiltinStage(schema, input,
                      BinaryExpressionExp(skip, Op::kOr, dynamic), all, {});

    const auto compare = [&](const std::string& pattern) {
      return BinaryExpressionExp(s, op,
                                 ConstantValueExp(Value(std::string(pattern))));
    };
    const auto invalid = compare("bad\\");
    CheckBuiltinStage(schema, input, invalid, {0}, {1, 6});
    CheckBuiltinStage(schema, input, recover(invalid), all, {});
    if (!JitInt64Kernels::Available()) continue;
    for (bool mixed : {false, true}) {
      SCOPED_TRACE(mixed);
      const auto projection = [&](const std::string& pattern) {
        if (!mixed) return compare(pattern);
        const auto member = InExpressionExp(
            s, {ConstantValueExp(Value(std::string(pattern))),
                ConstantValueExp(Value("bad")), ConstantValueExp(Value("あ%")),
                ConstantValueExp(Value("other"))});
        return BinaryExpressionExp(member, Op::kAnd, compare(pattern));
      };
      const auto stage = LambProjectionStage::Match(0, projection(key), schema);
      ASSERT_TRUE(stage);
      auto kernel = JitInt64Kernels::CompileStage(stage->program);
      ASSERT_TRUE(kernel);
      auto selected = input;
      selected.SetSelection(all);
      std::vector<LambScalar::Input> views;
      ASSERT_TRUE(tile_bind_pool.Bind(selected, *stage, views));
      std::vector<int64_t> bits(all.size());
      std::vector<uint64_t> nulls((all.size() + 63U) / 64U);
      for (const auto& pattern : std::vector<std::string>{
               key, key + "%", "", "%", "あいうえ", "あいうえ%", nul, nul + "%",
               R"(あ\%)", "_%", "bad\\", key}) {
        SCOPED_TRACE(pattern);
        const auto expr = projection(pattern);
        LambProjectionStage::Bound bound{};
        ASSERT_EQ(LambProjectionStage::Match(0, expr, schema, &bound.literals),
                  stage);

        const auto count =
            kernel->RunStage(views.data(), bound.literals.data(), all.data(),
                             all.size(), bits.data(), nulls.data());

        if (pattern == "bad\\") {
          EXPECT_EQ(count, UINT64_MAX);
          continue;
        }
        ASSERT_EQ(count, all.size());
        for (size_t i = 0; i < all.size(); ++i) {
          ASSIGN_OR_ASSERT_FAIL(Value, ast,
                                expr->TryEvaluate(selected.RowAt(i), schema));
          EXPECT_EQ(((nulls[i >> 6] >> (i & 63U)) & 1U) != 0 ? Value()
                                                             : Value(bits[i]),
                    ast)
              << i;
        }
      }
    }
  }
}

TEST(HighProgramTest, LengthStageCountsSelectedUtf8AndRawBytesLikeAst) {
  using enum ScalarFunctionId;
  const Schema schema(
      "t", {Column("s", ValueType::kVarChar), Column("b", ValueType::kBytes)});
  const auto text = ColumnValueExp("t.s"), bytes = ColumnValueExp("t.b");
  std::string utf8;
  for (size_t i = 0; i < 64; ++i)
    utf8 += "a\xc3\xa9\xe2\x82\xac\xf0\x9f\x98\x80";
  DataChunk input(schema);
  input.Append(Row({Value(), Value::Bytes("abc")}));
  input.Append(Row({Value(""), Value::Bytes("")}));
  input.Append(Row({Value(std::string("a\0\xc3\xa9", 4)),
                    Value::Bytes(std::string("\xff\0\x80", 3))}));
  input.Append(Row({Value(std::string(utf8)), Value::Bytes(utf8)}));
  for (size_t i = 4; i < 64; ++i)
    input.Append(Row({Value("ascii"), Value::Bytes("xyz")}));
  input.Append(Row({Value("abc"), Value()}));
  input.Append(Row({Value(), Value()}));
  const std::vector<uint32_t> order{65, 1, 3, 0, 2, 64, 63, 3, 2, 1};

  for (auto id :
       {kLength, kCharLength, kCharacterLength, kByteLength, kOctetLength}) {
    const std::string name(ScalarFunctionName(id));
    SCOPED_TRACE(name);
    for (const auto& column : {text, bytes}) {
      SCOPED_TRACE(column->ToString());
      CheckBuiltinStage(schema, input, FunctionCallExp(name, {column}), order,
                        {}, id, ValueType::kInt64);
    }
  }
  const auto chars = FunctionCallExp("length", {text});
  const auto octets = FunctionCallExp("byte_length", {bytes});
  const auto sum = BinaryExpressionExp(chars, BinaryOperation::kAdd, octets);
  CheckBuiltinStage(schema, input, FunctionCallExp("coalesce", {sum, octets}),
                    order, {});
  const auto zero = ConstantValueExp(Value(0));
  const auto empty = BinaryExpressionExp(chars, BinaryOperation::kEquals, zero);
  const auto ratio =
      BinaryExpressionExp(octets, BinaryOperation::kDivide, chars);
  CheckBuiltinStage(schema, input, FunctionCallExp("if", {empty, zero, ratio}),
                    order, {});
  CheckBuiltinStage(schema, input, FunctionCallExp("if", {empty, ratio, zero}),
                    {2, 3, 65, 0, 64}, {1});
  for (const auto& literal : {Value("text"), Value::Bytes("raw")}) {
    const auto call = FunctionCallExp("length", {ConstantValueExp(literal)});
    CheckBuiltinStage(schema, input, FunctionCallExp("coalesce", {chars, call}),
                      order, {});
  }
}

TEST(HighProgramTest, FixedWidthCallsSeparateNegativeWordsFromErrorsAndNulls) {
  const Schema schema("t", {Column("s", ValueType::kVarChar)});
  const auto s = ColumnValueExp("t.s");
  const auto position =
      FunctionCallExp("strpos", {s, ConstantValueExp(Value("x"))});
  const auto integer = CastExpressionExp(s, "INT64");
  const auto root = FunctionCallExp("sqrt", {CastExpressionExp(s, "DOUBLE")});
  DataChunk input(schema);
  for (const Value& v : {Value("-1"), Value("-2"), Value("xx"), Value(),
                         Value("-9223372036854775808"), Value("4")})
    input.Append(Row({v}));
  const std::vector<uint32_t> all{0, 2, 1, 3, 4, 5, 2, 3};

  CheckBuiltinStage(schema, input,
                    FunctionCallExp("iferror", {integer, position}), all, {});
  CheckBuiltinStage(schema, input, FunctionCallExp("iferror", {root, position}),
                    all, {});
  CheckBuiltinStage(schema, input, FunctionCallExp("nulliferror", {root}), all,
                    {});
}

TEST(HighProgramTest, SliceBuiltinsPreserveArgumentKindsMasksAndErrors) {
  using enum ScalarFunctionId;
  const Schema schema(
      "t", {Column("s", ValueType::kVarChar), Column("b", ValueType::kBytes)});
  const auto s = ColumnValueExp("t.s"), b = ColumnValueExp("t.b");
  const auto str = ConstantValueExp(Value("é"));
  const auto raw = ConstantValueExp(Value::Bytes(std::string("\0x", 2)));
  DataChunk input(schema);
  input.Append(Row({Value(), Value::Bytes("")}));
  input.Append(Row({Value(""), Value()}));
  input.Append(Row({Value("éx"), Value::Bytes(std::string("\xff\0x", 3))}));
  input.Append(Row({Value("aé"), Value::Bytes(std::string("\0x", 2))}));
  input.Append(Row({Value("É"), Value::Bytes("é")}));
  const std::vector<uint32_t> all{1, 4, 2, 0, 3, 2};
  const auto check = [&](ScalarFunctionId id, std::vector<Expression> args) {
    const std::string name(ScalarFunctionName(id));
    SCOPED_TRACE(name);
    CheckBuiltinStage(schema, input, FunctionCallExp(name, args), all, {}, id,
                      ValueType::kInt64);
  };

  for (auto id : {kStrpos, kStartsWith, kEndsWith}) {
    check(id, {s, str});
    check(id, {str, s});
    check(id, {b, raw});
    check(id, {raw, b});
  }
  check(kStrpos, {s, b});
  check(kByteStrpos, {b, s});
  check(kInstr, {s, str});
  check(kContainsSubstr, {s, str});
  check(kUnicode, {s});
  check(kAscii, {b});
  const auto ascii = FunctionCallExp("ascii", {s});
  CheckBuiltinStage(schema, input, ascii, {1, 0, 3}, {2, 4}, kAscii,
                    ValueType::kInt64);
  CheckBuiltinStage(schema, input, FunctionCallExp("iserror", {ascii}), all,
                    {});
  CheckBuiltinStage(
      schema, input,
      FunctionCallExp("if", {FunctionCallExp("starts_with", {s, str}),
                             ConstantValueExp(Value(5)), ascii}),
      {1, 0, 2, 3}, {4});
  EXPECT_FALSE(LambProjectionStage::Match(
      0, FunctionCallExp("ends_with", {s, b}), schema));
  EXPECT_FALSE(
      LambProjectionStage::Match(0, FunctionCallExp("unicode", {b}), schema));
}

TEST(HighProgramTest, SliceBuiltinsCrossWordAndInlineStorageBoundaries) {
  using enum ScalarFunctionId;
  for (const auto type : {ValueType::kVarChar, ValueType::kBytes}) {
    const bool bytes = type == ValueType::kBytes;
    SCOPED_TRACE(bytes ? "BYTES" : "STRING");
    const Schema schema("t", {Column("s", type), Column("p", type)});
    const auto value = [bytes](std::string s) {
      return bytes ? Value::Bytes(s) : Value(std::move(s));
    };
    const auto s = ColumnValueExp("t.s"), p = ColumnValueExp("t.p");
    // Include embedded NUL and continuation bytes on both sides of a word.
    const std::string sample("abc\0def\xc3\xa9\x80\xff", 11);
    const std::string long_text = sample + sample + sample;
    const auto literal = ConstantValueExp(value(long_text));
    DataChunk input(schema);
    input.Append(Row({Value(), value("")}));
    input.Append(Row({value(""), Value()}));
    input.Append(Row({value("\xff" + long_text), value(long_text)}));
    for (size_t n = 0; n <= long_text.size(); ++n) {
      const auto part = long_text.substr(0, n);
      input.Append(Row({value(part), value(part)}));
      input.Append(Row({value(part), value(part + "!")}));
      input.Append(Row({value(part + "!"), value(part)}));
      input.Append(Row({value("!" + part), value(part)}));
      if (n > 0) {
        auto changed = part;
        changed.back() ^= 1;
        input.Append(Row({value(part), value(changed)}));
      }
    }
    std::vector<uint32_t> all{1, 0, 3};
    for (size_t i = input.Size(); i > 0; --i)
      all.push_back(static_cast<uint32_t>(i - 1));

    for (auto id : {kStartsWith, kEndsWith}) {
      const std::string name(ScalarFunctionName(id));
      SCOPED_TRACE(name);
      for (const auto& args :
           {std::vector<Expression>{s, p}, {s, literal}, {literal, p}})
        CheckBuiltinStage(schema, input, FunctionCallExp(name, args), all, {},
                          id, ValueType::kInt64);
    }
    for (auto id : {kLength, kCharLength, kCharacterLength}) {
      const std::string name(ScalarFunctionName(id));
      SCOPED_TRACE(name);
      CheckBuiltinStage(schema, input, FunctionCallExp(name, {s}), all, {}, id,
                        ValueType::kInt64);
    }
    const auto ascii = FunctionCallExp("ascii", {s});
    CheckBuiltinStage(schema, input, FunctionCallExp("iserror", {ascii}), all,
                      {});
    std::vector<uint32_t> bad;
    if (!bytes) {
      bad.push_back(2);
      std::erase(all, 2U);
    }
    CheckBuiltinStage(schema, input, ascii, all, bad, kAscii,
                      ValueType::kInt64);
  }
}

TEST(HighProgramTest, ConcatStagesOwnOutputsAndFeedSliceConsumers) {
  TestTileBindPool tile_bind_pool;
  const Schema schema(
      "t", {Column("s", ValueType::kVarChar), Column("r", ValueType::kVarChar),
            Column("b", ValueType::kBytes)});
  const auto s = ColumnValueExp("t.s"), r = ColumnValueExp("t.r"),
             b = ColumnValueExp("t.b");
  const std::string embedded("a\0z", 3);
  const auto pair = FunctionCallExp("concat", {s, r});
  const auto text = FunctionCallExp(
      "concat", {ConstantValueExp(Value(std::string(embedded))), pair});
  const auto bytes =
      FunctionCallExp("concat", {b, ConstantValueExp(Value::Bytes(embedded))});
  DataChunk input(schema);
  input.Append(Row({Value(), Value("a"), Value::Bytes("")}));
  input.Append(Row({Value("b"), Value(), Value()}));
  input.Append(
      Row({Value(""), Value(""), Value::Bytes(std::string("\xff\0", 2))}));
  input.Append(
      Row({Value("é"), Value(std::string(embedded)), Value::Bytes(embedded)}));
  input.Append(Row({Value(std::string(8901, 'x')), Value("suffix"),
                    Value::Bytes(std::string(5120, 'y'))}));
  input.SetSelection(std::array<uint32_t, 7>{3, 4, 2, 0, 4, 1, 3});

  for (const auto& expr : {pair, text, bytes, FunctionCallExp("length", {text}),
                           FunctionCallExp("length", {bytes}),
                           FunctionCallExp("ascii", {bytes})}) {
    SCOPED_TRACE(expr->ToString());
    LambProjectionStage::Bound bound{};
    auto item = LambProjectionStage::Match(0, expr, schema, &bound.literals);
    ASSERT_TRUE(item);
    bound.stage = *item;
    for (bool native : {false, true}) {
      if (native) {
        if (!JitInt64Kernels::Available()) break;
        bound.kernel = JitInt64Kernels::CompileStage(item->program);
        ASSERT_TRUE(bound.kernel);
        std::vector<LambScalar::Input> views;
        ASSERT_TRUE(tile_bind_pool.Bind(input, *item, views));
        std::vector<int64_t> bits(input.Size());
        std::vector<uint64_t> nulls((input.Size() + 63U) / 64U);
        LambStageArena arena;
        ASSERT_EQ(bound.kernel->RunStage(views.data(), bound.literals.data(),
                                         input.Selection().data(), input.Size(),
                                         bits.data(), nulls.data(), nullptr,
                                         nullptr, nullptr, &arena),
                  input.Size());
        ASSERT_SUCCESS(arena.GetStatus());
      }
      bool attempted = false;
      ASSIGN_OR_ASSERT_FAIL(ColumnVector, output,
                            TestEvalBound(bound, input, schema, &attempted));

      EXPECT_EQ(attempted, native);
      ASSERT_EQ(output.Size(), input.Size());
      for (size_t lane = 0; lane < input.Size(); ++lane) {
        ASSIGN_OR_ASSERT_FAIL(Value, expected,
                              expr->TryEvaluate(input.RowAt(lane), schema));
        const auto result = output.ValueAt(lane);
        EXPECT_EQ(result.type, expected.type);
        EXPECT_EQ(result, expected) << lane;
      }
    }
  }
  EXPECT_FALSE(
      LambProjectionStage::Match(0, FunctionCallExp("concat", {s, b}), schema));
}

TEST(HighProgramTest, TextResultAbiSeparatesCutsetsCountsAndLengths) {
  const Schema schema("t", {Column("s", ValueType::kVarChar),
                            Column("cut", ValueType::kVarChar),
                            Column("n", ValueType::kInt64)});
  DataChunk input(schema);
  input.Append(Row({Value(" é "), Value(""), Value(2)}));
  input.Append(Row({Value("a long borrowed string a"), Value("a"), Value(3)}));
  input.Append(Row({Value("ignored"), Value("x"), Value(-1)}));
  input.Append(Row({Value(), Value(""), Value(-1)}));
  input.Append(Row({Value("x"), Value("x"), Value(0)}));
  const auto n = ColumnValueExp("t.n");
  const auto trimmed =
      FunctionCallExp("trim", {ColumnValueExp("t.s"), ColumnValueExp("t.cut")});
  const auto repeated = FunctionCallExp("repeat", {trimmed, n});
  const auto part =
      FunctionCallExp("substr", {repeated, ConstantValueExp(Value(1)), n});
  const auto joined = FunctionCallExp("concat", {part, trimmed});

  const auto take = BinaryExpressionExp(n, BinaryOperation::kNotEquals,
                                        ConstantValueExp(Value(0)));
  CheckBuiltinStage(schema, input,
                    FunctionCallExp("if", {take, joined, trimmed}),
                    {1, 0, 3, 4, 1}, {2});
  CheckBuiltinStage(
      schema, input,
      FunctionCallExp("iferror", {joined, ConstantValueExp(Value("caught"))}),
      {2, 1, 3, 2, 4, 0}, {});
}

TEST(HighProgramTest, Utf8RepairRequiresBytesAndPreservesEmbeddedZeros) {
  const Schema schema(
      "t", {Column("b", ValueType::kBytes), Column("s", ValueType::kVarChar)});
  const auto convert = [](Expression x) {
    return FunctionCallExp("safe_convert_bytes_to_string", {std::move(x)});
  };
  const auto expr = convert(ColumnValueExp("t.b"));
  DataChunk input(schema);
  input.Append(Row({Value(), Value()}));
  for (const auto& raw :
       std::vector<std::string>{"", "羊", std::string("a\0b", 3), "\xf0\x9f",
                                "\xed\xa0\x80", std::string(512, '\xff')})
    input.Append(Row({Value::Bytes(raw), Value("fallback")}));

  EXPECT_FALSE(
      LambProjectionStage::Match(0, convert(ColumnValueExp("t.s")), schema));
  const std::vector<uint32_t> selection{3, 6, 1, 0, 5, 2, 4, 6};
  CheckBuiltinStage(schema, input, expr, selection, {},
                    ScalarFunctionId::kSafeConvertBytesToString,
                    ValueType::kVarChar);
  const auto length = FunctionCallExp("length", {expr});
  const auto fallback =
      FunctionCallExp("ifnull", {length, ConstantValueExp(Value(-1))});
  CheckBuiltinStage(schema, input, fallback, selection, {});
}

TEST(HighProgramTest, EncodingStagesChangeResultTypeAndReplayDecodeFailures) {
  using enum ScalarFunctionId;
  const Schema schema(
      "t", {Column("s", ValueType::kVarChar), Column("b", ValueType::kBytes)});
  const auto s = ColumnValueExp("t.s"), b = ColumnValueExp("t.b");
  struct Codec {
    ScalarFunctionId encode, decode;
    const char* valid;
    const char* invalid;
  };
  for (const auto& codec : {Codec{kToHex, kFromHex, "a00", "aaX"},
                            Codec{kToBase32, kFromBase32, "m y======", "1"},
                            Codec{kToBase64, kFromBase64, " Zg==", "ab=c"}}) {
    const std::string to(ScalarFunctionName(codec.encode)),
        from(ScalarFunctionName(codec.decode));
    DataChunk input(schema);
    input.Append(Row({Value(), Value()}));
    for (const auto& text : std::vector<std::string>{
             "", codec.valid, codec.invalid, std::string(96, 'A'), "!",
             std::string("\xff\0a", 3)})
      input.Append(Row({Value(std::string(text)), Value::Bytes(text)}));
    const std::vector<uint32_t> all{5, 0, 4, 1, 6, 2, 3, 4};
    for (const auto& column : {s, b}) {
      const auto encode = FunctionCallExp(to, {column});
      const auto decode = FunctionCallExp(from, {column});
      CheckBuiltinStage(schema, input, encode, all, {}, codec.encode,
                        ValueType::kVarChar);
      CheckBuiltinStage(schema, input, decode, {2, 4, 0, 1, 2}, {3, 5, 6},
                        codec.decode, ValueType::kBytes);
      CheckBuiltinStage(schema, input, FunctionCallExp("iferror", {decode, b}),
                        all, {});
      CheckBuiltinStage(
          schema, input,
          FunctionCallExp("ifnull", {FunctionCallExp(from, {encode}), b}), all,
          {});
    }
  }
}

TEST(HighProgramTest, CaseMappingUsesUnicodeForStringsAndAsciiForBytes) {
  const Schema schema(
      "t", {Column("s", ValueType::kVarChar), Column("b", ValueType::kBytes)});
  const auto s = ColumnValueExp("t.s"), b = ColumnValueExp("t.b");
  DataChunk input(schema);
  input.Append(Row({Value(), Value()}));
  for (const auto& text : std::vector<std::string>{
           "", "Straße", "İıK", "ΟΣ ΟΣΑ", std::string("A\0z", 3), "Z\xffq\xc3",
           std::string(5120, 'q') + "İß"})
    input.Append(Row({Value(std::string(text)), Value::Bytes(text)}));
  const std::vector<uint32_t> order{6, 3, 0, 2, 7, 4, 5, 1, 2, 3};

  for (const auto& column : {s, b}) {
    const auto type = column == s ? ValueType::kVarChar : ValueType::kBytes;
    const auto upper = FunctionCallExp("upper", {column});
    const auto lower = FunctionCallExp("lower", {column});
    CheckBuiltinStage(schema, input, upper, order, {}, ScalarFunctionId::kUpper,
                      type);
    CheckBuiltinStage(schema, input, lower, order, {}, ScalarFunctionId::kLower,
                      type);
    const auto nested = FunctionCallExp("lower", {upper});
    const auto fallback = ConstantValueExp(
        type == ValueType::kBytes ? Value::Bytes("NULL") : Value("NULL"));
    CheckBuiltinStage(schema, input,
                      FunctionCallExp("ifnull", {nested, fallback}), order, {});
  }
}

TEST(HighProgramTest,
     EncodingChargesOnlyDemandedResultsAndCannotCatchGrantFailure) {
  const Schema schema(
      "t", {Column("s", ValueType::kVarChar), Column("b", ValueType::kBytes),
            Column("text", ValueType::kVarChar)});
  DataChunk input(schema);
  for (const auto& v : {Value("skip"), Value()})
    input.Append(Row({v, Value::Bytes(std::string(8192, 'a')),
                      Value(std::string(8192, 'x') + "Y")}));
  const auto s = ColumnValueExp("t.s");
  const auto text = ColumnValueExp("t.text");
  for (const auto& encode :
       {FunctionCallExp("to_hex", {ColumnValueExp("t.b")}),
        FunctionCallExp("regexp_replace", {text, ConstantValueExp(Value("x")),
                                           ConstantValueExp(Value("xxxx"))}),
        FunctionCallExp("upper", {text}), FunctionCallExp("lower", {text})}) {
    const auto expr =
        FunctionCallExp("iferror", {FunctionCallExp("ifnull", {s, encode}), s});
    LambProjectionStage::Bound bound{};
    const auto item =
        LambProjectionStage::Match(0, expr, schema, &bound.literals);
    ASSERT_TRUE(item);
    bound.stage = *item;

    for (bool jit : {false, true}) {
      if (jit) {
        if (!JitInt64Kernels::Available()) break;
        bound.kernel = JitInt64Kernels::CompileStage(item->program);
        ASSERT_TRUE(bound.kernel);
      }
      ASSIGN_OR_ASSERT_FAIL(
          QueryMemoryGrant, grant,
          QueryMemoryCoordinator::Global().AcquireGrant(4096, 4096));
      OocQueryMetrics metrics;
      OocQueryScope scope(&metrics, &grant);
      for (uint32_t row : {0U, 1U, 0U}) {
        input.SetSelection(std::array<uint32_t, 1>{row});
        bool attempted = false;
        auto result = TestEvalBound(bound, input, schema, &attempted);

        EXPECT_EQ(attempted, jit);
        EXPECT_EQ(grant.UsedBytes(), 0U);
        if (row) {
          EXPECT_EQ(result.GetStatus(), Status::kMemoryLimitExceeded);
        } else {
          ASSERT_SUCCESS(result.GetStatus());
          EXPECT_EQ(result.Value().ValueAt(0), Value("skip"));
        }
      }
    }
  }
}

TEST(HighProgramTest, ReverseStagesPreserveBytesAndUtf8Boundaries) {
  const Schema schema(
      "t", {Column("s", ValueType::kVarChar), Column("b", ValueType::kBytes)});
  const auto s = ColumnValueExp("t.s"), b = ColumnValueExp("t.b");
  DataChunk input(schema);
  input.Append(Row({Value(), Value()}));
  for (const std::string& str :
       std::vector<std::string>{"", "aあé", std::string("a\0b", 3), "\x80\xbf",
                                "\x80"
                                "x\x80y",
                                std::string(256, 'z') + "é"})
    input.Append(Row({Value(std::string(str)), Value::Bytes(str)}));
  const std::vector<uint32_t> order{5, 0, 2, 4, 1, 3, 6, 2, 5};

  CheckBuiltinStage(schema, input, FunctionCallExp("reverse", {s}), order, {},
                    ScalarFunctionId::kReverse, ValueType::kVarChar);
  CheckBuiltinStage(schema, input, FunctionCallExp("reverse", {b}), order, {},
                    ScalarFunctionId::kReverse, ValueType::kBytes);
  CheckBuiltinStage(schema, input, FunctionCallExp("byte_reverse", {b}), order,
                    {}, ScalarFunctionId::kByteReverse, ValueType::kBytes);
  EXPECT_FALSE(LambProjectionStage::Match(
      0, FunctionCallExp("byte_reverse", {s}), schema));
}

TEST(HighProgramTest, RepeatStagesPreserveCountErrorsAndShortCircuit) {
  const Schema schema(
      "t", {Column("s", ValueType::kVarChar), Column("b", ValueType::kBytes),
            Column("n", ValueType::kInt64)});
  const auto s = ColumnValueExp("t.s"), b = ColumnValueExp("t.b"),
             n = ColumnValueExp("t.n");
  DataChunk input(schema);
  for (auto count : {Value(), Value(-1), Value(0), Value(3), Value(500000),
                     Value(500001), Value(INT64_MAX)})
    input.Append(Row({Value("é"), Value::Bytes(std::string("a\0", 2)), count}));
  input.Append(Row({Value(""), Value::Bytes(""), Value(INT64_MAX)}));
  input.Append(Row({Value(), Value(), Value(-1)}));
  const std::vector<uint32_t> safe{2, 0, 3, 4, 7, 8, 3}, bad{1, 5, 6};
  const std::vector<uint32_t> all{6, 2, 1, 3, 5, 7, 8, 0, 4, 6};
  const auto minus = ConstantValueExp(Value(-1));

  for (const auto& [column, type] :
       {std::pair{s, ValueType::kVarChar}, std::pair{b, ValueType::kBytes}}) {
    const auto repeat = FunctionCallExp("repeat", {column, n});
    CheckBuiltinStage(schema, input, repeat, safe, bad,
                      ScalarFunctionId::kRepeat, type);
    const auto combined = FunctionCallExp("concat", {repeat, column});
    const auto length = FunctionCallExp("length", {combined});
    CheckBuiltinStage(schema, input,
                      FunctionCallExp("iferror", {length, minus}), all, {});
    CheckBuiltinStage(schema, input, FunctionCallExp("iserror", {length}), all,
                      {});
    CheckBuiltinStage(
        schema, input,
        FunctionCallExp("if", {BinaryExpressionExp(n, BinaryOperation::kEquals,
                                                   ConstantValueExp(Value(3))),
                               length, minus}),
        all, {});
  }
  const auto literal =
      FunctionCallExp("repeat", {ConstantValueExp(Value("xy")), n});
  CheckBuiltinStage(schema, input, literal, {0, 2, 3}, bad,
                    ScalarFunctionId::kRepeat, ValueType::kVarChar);
  EXPECT_FALSE(
      LambProjectionStage::Match(0, FunctionCallExp("repeat", {s, s}), schema));
}

TEST(HighProgramTest, PaddingUsesInputUnitsAndPreservesErrorOrder) {
  if (!StageEvalEnabled()) GTEST_SKIP();
  using enum ValueType;
  const Schema schema(
      "t", {Column("s", kVarChar), Column("b", kBytes), Column("n", kInt64),
            Column("p", kVarChar), Column("q", kBytes)});
  const auto n = ColumnValueExp("t.n");
  const auto p = ColumnValueExp("t.p"), q = ColumnValueExp("t.q");
  DataChunk input(schema);
  auto add = [&](std::string s, Value count, std::string pad) {
    input.Append(Row({Value(std::string(s)), Value::Bytes(s), count,
                      Value(std::string(pad)), Value::Bytes(pad)}));
  };
  add("é", Value(6), "猫a");
  add("猫é", Value(1), "ab");
  add("", Value(3), std::string("a\0", 2));
  add("abc", Value(0), "");
  add("abc", Value(-1), "xy");
  add("abc", Value(1), "");
  add("x", Value(3), "\x80");
  add("x", Value(1000001), "a");
  add("abc", Value(), "");
  input.Append(
      Row({Value(), Value(), Value(-1), Value("a"), Value::Bytes("a")}));
  input.Append(
      Row({Value("z"), Value::Bytes("z"), Value(4), Value(), Value()}));
  add("x", Value(400000), "猫");
  const std::vector<uint32_t> all{5, 6, 4, 0, 1, 2, 3, 7, 8, 9, 10, 11, 0};

  for (const auto& [name, id] : {std::pair{"lpad", ScalarFunctionId::kLpad},
                                 std::pair{"rpad", ScalarFunctionId::kRpad}}) {
    SCOPED_TRACE(name);
    for (const auto& [column, type] :
         {std::pair{ColumnValueExp("t.s"), kVarChar},
          std::pair{ColumnValueExp("t.b"), kBytes}}) {
      SCOPED_TRACE(type == kBytes ? "BYTES" : "STRING");
      CheckBuiltinStage(schema, input, FunctionCallExp(name, {column, n}),
                        {0, 1, 2, 3, 5, 6, 8, 9, 10, 0}, {4, 7}, id, type);
      std::vector<uint32_t> safe{0, 2, 1, 3, 8, 9, 10, 0}, bad{4, 5, 7};
      auto& variable = type == kBytes ? safe : bad;
      variable.push_back(6);
      variable.push_back(11);
      for (const auto& pattern : {p, q}) {
        const auto pad = FunctionCallExp(name, {column, n, pattern});
        CheckBuiltinStage(schema, input, pad, safe, bad, id, type);
        CheckBuiltinStage(schema, input, FunctionCallExp("nulliferror", {pad}),
                          all, {});
      }
      EXPECT_FALSE(LambProjectionStage::Match(
          0, FunctionCallExp(name, {column, p}), schema));
      EXPECT_FALSE(LambProjectionStage::Match(
          0, FunctionCallExp(name, {column, n, n}), schema));
    }
  }
}

TEST(HighProgramTest, ReplaceSharesDynamicArgumentsAndBindsLiteralReplacement) {
  TestTileBindPool tile_bind_pool;
  if (!StageEvalEnabled()) GTEST_SKIP();
  for (unsigned mask = 0; mask < 8; ++mask) {
    SCOPED_TRACE(mask);
    auto kind = [mask](unsigned bit) {
      return mask & bit ? ValueType::kBytes : ValueType::kVarChar;
    };
    const auto type = kind(1);
    const Schema schema(
        "t", {Column("s", type), Column("p", kind(2)), Column("r", kind(4))});
    auto make = [](ValueType t) {
      return [t](std::string s) {
        return t == ValueType::kBytes ? Value::Bytes(s) : Value(std::move(s));
      };
    };
    auto text = make(type), pattern = make(kind(2)),
         replacement = make(kind(4));
    DataChunk input(schema);
    input.Append(Row({text("aaaaa"), pattern("aa"), replacement("a")}));
    input.Append(Row({text("abc"), pattern(""), replacement("ignored")}));
    input.Append(Row({text("猫é猫"), pattern("猫"), replacement("犬猫")}));
    input.Append(Row({text(std::string("a\0b\0", 4)),
                      pattern(std::string(1, '\0')), replacement("")}));
    input.Append(Row({Value(), pattern("p"), replacement("x")}));
    input.Append(Row({text("abc"), Value(), replacement("x")}));
    input.Append(Row({text("abc"), pattern("b"), Value()}));
    input.Append(Row({text(std::string(512, 'a')), pattern("a"),
                      replacement("0123456789")}));
    constexpr std::array<uint32_t, 9> selection{7, 0, 2, 4, 3, 1, 5, 6, 7};
    input.SetSelection(selection);
    const auto s = ColumnValueExp("t.s"), p = ColumnValueExp("t.p");
    const auto dynamic =
        FunctionCallExp("replace", {s, p, ColumnValueExp("t.r")});
    const auto literal = FunctionCallExp(
        "replace",
        {s, p,
         ConstantValueExp(replacement(std::string("long literal\0end", 16)))});
    const std::array<Expression, 4> expressions{
        dynamic, literal, dynamic, FunctionCallExp("byte_length", {dynamic})};
    std::array<LambProjectionStage::Bound, 4> bound{};
    std::array<const LambProjectionStage::Bound*, 4> maps{};
    for (size_t j = 0; j < maps.size(); ++j) {
      auto stage = LambProjectionStage::Match(j, expressions[j], schema,
                                              &bound[j].literals);
      ASSERT_TRUE(stage);
      bound[j].stage = *stage;
      maps[j] = &bound[j];
    }
    const auto dag = LambProjectionStage::Merge(maps);
    ASSERT_TRUE(dag);
    const auto& graph = dag->stage.program;
    ASSERT_EQ(graph.outputs.size(), expressions.size());
    EXPECT_EQ(graph.outputs[0], graph.outputs[2]);
    EXPECT_NE(graph.outputs[0], graph.outputs[1]);
    EXPECT_EQ(graph.code[graph.outputs[3]].lhs, graph.outputs[0]);
    ASSERT_EQ(graph.code[graph.outputs[0]].type, type);
    ASSERT_EQ(graph.code[graph.outputs[1]].type, type);
    std::vector<LambScalar::Input> views;
    ASSERT_TRUE(tile_bind_pool.Bind(input, dag->stage, views));

    for (bool native : {false, true}) {
      if (native && !JitInt64Kernels::Available()) continue;
      SCOPED_TRACE(native);
      LambStageArena arena;
      std::array<std::array<int64_t, selection.size()>, 4> bits{};
      std::array<std::array<uint64_t, (selection.size() + 63U) / 64U>, 4>
          nulls{};
      std::array<LambScalar::Output, 4> results{};
      for (size_t j = 0; j < results.size(); ++j)
        results[j] = {views.data(), dag->literals.data(), bits[j].data(),
                      nulls[j].data()};
      if (native) {
        auto kernel = JitInt64Kernels::CompileStage(graph);
        ASSERT_TRUE(kernel);
        ASSERT_EQ(
            kernel->RunStage(results, input.Selection().data(), input.Size(),
                             nullptr, nullptr, nullptr, &arena),
            input.Size());
      } else {
        ASSERT_SUCCESS(TestInterpretNumericRoots(input, *dag, results, &arena));
      }
      ASSERT_SUCCESS(arena.GetStatus());

      for (size_t j = 0; j < expressions.size(); ++j) {
        auto col = StageResult(graph.code[graph.outputs[j]].type,
                               bits[j].data(), nulls[j].data(), input.Size());
        for (size_t lane = 0; lane < input.Size(); ++lane) {
          ASSIGN_OR_ASSERT_FAIL(
              Value, expected,
              expressions[j]->TryEvaluate(input.RowAt(lane), schema));
          EXPECT_EQ(col.ValueAt(lane), expected);
        }
        if (j == 0) {
          EXPECT_EQ(col.ValueAt(1), text("aaa"));
          EXPECT_EQ(col.ValueAt(2), text("犬猫é犬猫"));
          EXPECT_EQ(col.ValueAt(4), text("ab"));
          EXPECT_EQ(col.ValueAt(5), text("abc"));
        }
      }
    }
  }
}

TEST(HighProgramTest, TernaryDagValidatesAndTracksTheLengthDependency) {
  using enum LambScalar::Kind;
  LambScalar graph{{{kInput, 0},
                    {kFrameSlot, 0, 0, {}, ValueType::kVarChar},
                    {kFrameSlot, 1},
                    {kCallBuiltin,
                     1,
                     0,
                     {},
                     ValueType::kVarChar,
                     {},
                     ScalarFunctionId::kSubstr,
                     3}}};
  graph.outputs = {3, 3};
  EXPECT_FALSE(graph.Valid());
  graph.extra_operands = {2, 0};
  ASSERT_TRUE(graph.Valid());
  const auto meta = graph.Analyze();
  EXPECT_EQ(meta.back().value_scope, FreqScopeTag::kRow);
  EXPECT_EQ(meta[2].value_scope, FreqScopeTag::kQuery);

  for (uint32_t invalid : {1U, 3U, UINT32_MAX}) {
    auto broken = graph;
    broken.extra_operands[1] = invalid;
    EXPECT_FALSE(broken.Valid());
  }
  // Replacing arg2 with 2 leaves kInput 0 unreachable in a multi-root DAG.
  {
    auto broken = graph;
    broken.extra_operands[1] = 2U;
    EXPECT_FALSE(broken.Valid());
  }
  graph.extra_operands.pop_back();
  EXPECT_FALSE(graph.Valid());
}

TEST(HighProgramTest, SharedSubstringUsesTheThirdOperandAcrossRebindings) {
  TestTileBindPool tile_bind_pool;
  if (!StageEvalEnabled()) GTEST_SKIP();
  for (auto type : {ValueType::kVarChar, ValueType::kBytes}) {
    SCOPED_TRACE(static_cast<int>(type));
    const Schema schema(
        "t", {Column("s", type), Column("i", ValueType::kInt64),
              Column("n", ValueType::kInt64), Column("m", ValueType::kInt64)});
    const auto s = ColumnValueExp("t.s"), i = ColumnValueExp("t.i");
    const auto n = FunctionCallExp("abs", {ColumnValueExp("t.n")});
    const auto m = FunctionCallExp("abs", {ColumnValueExp("t.m")});
    const auto slice = [&](const Expression& count) {
      return FunctionCallExp("substr", {s, i, count});
    };
    const auto text = [&](const std::string& value) {
      return type == ValueType::kBytes ? Value::Bytes(value)
                                       : Value(std::string(value));
    };
    const Row first({text("abcdef"), Value(2), Value(-1), Value(4)});
    auto source = std::make_shared<ValuesPlan>(schema, std::vector<Row>{first});
    DataChunk input(schema);
    input.Append(first);
    input.Append(Row({text("猫éあbc"), Value(1), Value(2), Value()}));
    input.Append(
        Row({text(std::string("x\0y", 3)), Value(-2), Value(), Value(-2)}));
    input.Append(Row({Value(), Value(2), Value(0), Value(2)}));
    input.Append(
        Row({text(std::string(5120, 'z')), Value(1), Value(5000), Value(0)}));
    input.Append(Row({text("xyz"), Value(), Value(2), Value(1)}));
    constexpr std::array<uint32_t, 7> selection{4, 0, 2, 3, 1, 5, 4};
    input.SetSelection(selection);

    // Both lengths precede the source and position. Swapping only the
    // third operands must distinguish kernels with identical output IDs.
    std::array<std::optional<JitInt64Kernels>, 2> kernels;
    for (bool swap : {false, true}) {
      SCOPED_TRACE(swap);
      const auto& a = swap ? m : n;
      const auto& b = swap ? n : m;
      std::vector<NamedExpression> outputs{
          {"n_abs", n},       {"m_abs", m},
          {"part", slice(a)}, {"other", slice(b)},
          {"copy", slice(a)}, {"len", FunctionCallExp("length", {slice(b)})}};
      const auto high =
          ImportHigh(std::make_shared<ProjectionPlan>(source, outputs));
      ASSERT_SUCCESS(high.GetStatus());
      const auto stage = high.Instructions().back().ProjectionStage();
      ASSERT_TRUE(stage);
      ASSERT_EQ(stage->items.size(), 1U);
      const auto& item = stage->items.front();
      const auto& graph = item.program;
      ASSERT_EQ(graph.outputs.size(), outputs.size());
      EXPECT_NE(graph.outputs[2], graph.outputs[3]);
      EXPECT_EQ(graph.outputs[2], graph.outputs[4]);
      EXPECT_EQ(graph.code[graph.outputs[5]].lhs, graph.outputs[3]);
      EXPECT_EQ(graph.code[graph.outputs[2]].arity, 3U);
      EXPECT_EQ(graph.code[graph.outputs[3]].arity, 3U);

      ProjectOp project(outputs, schema, stage);
      bool exhausted = false;
      DataChunk interpreted;
      ASSERT_SUCCESS(
          TestProcessChunk(project, nullptr, input, &interpreted, &exhausted));
      ASSERT_EQ(interpreted.Size(), input.Size());
      for (size_t lane = 0; lane < input.Size(); ++lane)
        for (size_t j = 0; j < outputs.size(); ++j) {
          ASSIGN_OR_ASSERT_FAIL(
              Value, expected,
              outputs[j].expression->TryEvaluate(input.RowAt(lane), schema));
          EXPECT_EQ(interpreted.RowAt(lane)[j], expected);
        }

      if (!JitInt64Kernels::Available()) continue;
      std::vector<LambScalar::Input> views;
      ASSERT_TRUE(tile_bind_pool.Bind(input, item, views));
      std::array<std::array<int64_t, selection.size()>, 6> bits{};
      std::array<std::array<uint64_t, (selection.size() + 63U) / 64U>, 6>
          nulls{};
      std::array<LambScalar::Output, 6> results{};
      for (size_t j = 0; j < results.size(); ++j)
        results[j] = {views.data(), nullptr, bits[j].data(), nulls[j].data()};
      auto& kernel = kernels[swap];
      kernel = JitInt64Kernels::CompileStage(graph);
      ASSERT_TRUE(kernel);
      LambStageArena arena;
      ASSERT_EQ(
          kernel->RunStage(results, input.Selection().data(), input.Size(),
                           nullptr, nullptr, nullptr, &arena),
          input.Size());
      ASSERT_SUCCESS(arena.GetStatus());
      for (size_t j = 0; j < results.size(); ++j) {
        auto col = StageResult(graph.code[graph.outputs[j]].type,
                               bits[j].data(), nulls[j].data(), input.Size());
        for (size_t lane = 0; lane < input.Size(); ++lane)
          EXPECT_EQ(col.ValueAt(lane), interpreted.RowAt(lane)[j]);
      }
    }
  }
}

TEST(HighProgramTest, TernaryCallValidatesLastOperandAndKeysItsArity) {
  const Schema schema(
      "t", {Column("s", ValueType::kVarChar), Column("p", ValueType::kInt64),
            Column("n", ValueType::kInt64)});
  const auto slice = FunctionCallExp(
      "substr",
      {ColumnValueExp("t.s"), ColumnValueExp("t.p"), ColumnValueExp("t.n")});
  auto item = LambProjectionStage::Match(0, slice, schema);
  ASSERT_TRUE(item);
  const auto& program = item->program;
  ASSERT_EQ(program.code.back().arity, 3);
  auto invalid = program;
  invalid.code.back().rhs = 2;
  EXPECT_FALSE(invalid.Valid());
  invalid = program;
  invalid.extra_operands[1] = 3;
  EXPECT_FALSE(invalid.Valid());
  invalid = program;
  invalid.extra_operands[1] = 0;
  EXPECT_FALSE(invalid.Valid());
  invalid = program;
  invalid.code[1].arity = 3;
  EXPECT_FALSE(invalid.Valid());
  invalid = program;
  invalid.code.back().builtin = ScalarFunctionId::kRepeat;
  EXPECT_FALSE(invalid.Valid());

  // Without short circuit, an unused input in the DAG is legal. Place the
  // ternary args at extra_operands[1..2] with rhs = 1 so only the arity
  // distinguishes these two otherwise identical kernel keys.
  DataChunk input(schema);
  input.Append(Row({Value("abcd"), Value(2), Value(1)}));
  for (bool third : {true, false}) {
    LambProjectionStage::Bound bound{};
    bound.stage = *item;
    bound.stage.program.extra_operands = {0, 1, 2};
    bound.stage.program.code.back().rhs = 1;
    bound.stage.program.code.back().arity = third ? 3 : 2;
    ASSERT_TRUE(bound.stage.program.Valid());
    if (JitInt64Kernels::Available()) {
      bound.kernel = JitInt64Kernels::CompileStage(bound.stage.program);
      ASSERT_TRUE(bound.kernel);
    }
    bool attempted = false;
    ASSIGN_OR_ASSERT_FAIL(ColumnVector, out,
                          TestEvalBound(bound, input, schema, &attempted));

    EXPECT_EQ(attempted, JitInt64Kernels::Available());
    EXPECT_EQ(out.ValueAt(0), Value(third ? "b" : "bcd"));
  }
}

TEST(HighProgramTest, TrimStagesRespectUnitsCutsetsAndMaskedArguments) {
  using enum ScalarFunctionId;
  const Schema schema(
      "t", {Column("s", ValueType::kVarChar), Column("cs", ValueType::kVarChar),
            Column("b", ValueType::kBytes), Column("cb", ValueType::kBytes),
            Column("n", ValueType::kInt64)});
  DataChunk input(schema);
  auto append = [&](const std::string& text, const std::string& cut) {
    input.Append(Row({Value(std::string(text)), Value(std::string(cut)),
                      Value::Bytes(text), Value::Bytes(cut), Value(-1)}));
  };
  append("\t\u3000\u00a0word\u2003\n", "");
  append("é🍎è🍎é", "🍎éé");
  append(std::string("\0a\0b\0", 5), std::string("\0", 1));
  append("\xff\x80x\x80\xff", "\x80\xff");
  append("", "x");
  append("xx", "xx");
  append("αβ" + std::string(48, 'm') + "ζη", "αβγδεζηθικλμνξ");
  input.Append(
      Row({Value(), Value("x"), Value(), Value::Bytes("x"), Value(2)}));
  input.Append(
      Row({Value("x"), Value(), Value::Bytes("x"), Value(), Value(1)}));
  const std::vector<uint32_t> order{6, 3, 0, 7, 1, 4, 8, 2, 5, 0, 6};
  const auto n = ColumnValueExp("t.n");
  const auto negative = BinaryExpressionExp(n, BinaryOperation::kLessThan,
                                            ConstantValueExp(Value(0)));

  for (const auto& [name, id] :
       {std::pair{"trim", kTrim}, std::pair{"ltrim", kLtrim},
        std::pair{"rtrim", kRtrim}}) {
    SCOPED_TRACE(name);
    for (bool bytes : {false, true}) {
      SCOPED_TRACE(bytes);
      const auto type = bytes ? ValueType::kBytes : ValueType::kVarChar;
      const auto source = ColumnValueExp(bytes ? "t.b" : "t.s");
      const auto cut = ColumnValueExp(bytes ? "t.cb" : "t.cs");
      const auto unary = FunctionCallExp(name, {source});
      const auto binary = FunctionCallExp(name, {source, cut});
      if (id == kTrim) {
        const auto row = input.RowAt(0);
        ASSIGN_OR_ASSERT_FAIL(Value, trimmed, unary->TryEvaluate(row, schema));
        ASSIGN_OR_ASSERT_FAIL(Value, unchanged,
                              binary->TryEvaluate(row, schema));
        EXPECT_EQ(trimmed, bytes ? Value::Bytes("word") : Value("word"));
        EXPECT_EQ(unchanged, row[bytes ? 2 : 0]);
      }
      CheckBuiltinStage(schema, input, unary, order, {}, id, type);
      CheckBuiltinStage(schema, input, binary, order, {}, id, type);
      const auto strict =
          FunctionCallExp(name, {source, FunctionCallExp("left", {cut, n})});
      CheckBuiltinStage(schema, input,
                        FunctionCallExp("if", {negative, binary, strict}),
                        order, {});
      EXPECT_FALSE(LambProjectionStage::Match(
          0,
          FunctionCallExp(name,
                          {source, ColumnValueExp(bytes ? "t.cs" : "t.cb")}),
          schema));
      EXPECT_FALSE(LambProjectionStage::Match(
          0, FunctionCallExp(name, {source, cut, n}), schema));
    }
  }
}

TEST(HighProgramTest, TrimmedViewsSurviveInputAndTemporaryArenaDestruction) {
  const Schema schema("t", {Column("s", ValueType::kVarChar)});
  const auto s = ColumnValueExp("t.s");
  const std::string body(96, 'z');
  for (bool temporary : {false, true}) {
    const auto arg = temporary ? FunctionCallExp("concat", {s, s}) : s;
    LambProjectionStage::Bound bound{};
    auto item = LambProjectionStage::Match(0, FunctionCallExp("trim", {arg}),
                                           schema, &bound.literals);
    ASSERT_TRUE(item);
    bound.stage = *item;
    for (bool native : {false, true}) {
      if (native) {
        if (!JitInt64Kernels::Available()) break;
        bound.kernel = JitInt64Kernels::CompileStage(item->program);
        ASSERT_TRUE(bound.kernel);
      }
      ColumnVector result(ValueType::kVarChar);
      {
        DataChunk input(schema);
        input.Append(Row({Value("  " + body + "\t")}));
        bool attempted = false;
        ASSIGN_OR_ASSERT_FAIL(ColumnVector, out,
                              TestEvalBound(bound, input, schema, &attempted));
        EXPECT_EQ(attempted, native);
        result = std::move(out);
      }

      EXPECT_EQ(result.ValueAt(0),
                Value(temporary ? body + "\t  " + body : std::string(body)));
    }
  }
}

TEST(HighProgramTest, SubstringStagesRespectUnitsErrorsAndLazyArguments) {
  using Op = BinaryOperation;
  using enum ScalarFunctionId;
  const Schema schema(
      "t", {Column("s", ValueType::kVarChar), Column("b", ValueType::kBytes),
            Column("p", ValueType::kInt64), Column("n", ValueType::kInt64)});
  const auto s = ColumnValueExp("t.s"), b = ColumnValueExp("t.b"),
             p = ColumnValueExp("t.p"), n = ColumnValueExp("t.n");
  const auto zero = ConstantValueExp(Value(0)),
             one = ConstantValueExp(Value(1));
  DataChunk input(schema);
  const auto text =
      std::string("aé🍎") + std::string("\0z", 2) + std::string(48, 'x');
  auto append = [&](Value pos, Value len) {
    input.Append(Row({Value(std::string(text)), Value::Bytes(text), pos, len}));
  };
  append(Value(2), Value(2));
  append(Value(-51), Value(4));
  append(Value(0), Value(0));
  append(Value(INT64_MIN), Value(INT64_MAX));
  append(Value(INT64_MAX), Value(1));
  append(Value(1), Value(-1));
  append(Value(), Value(-1));
  append(Value(3), Value());
  input.Append(Row({Value(), Value(), Value(1), Value(-1)}));
  input.Append(Row({Value(""), Value::Bytes(""), Value(1), Value(3)}));
  const std::vector<uint32_t> all{4, 7, 2, 0, 6, 8, 3, 1, 5, 9, 0};
  const std::vector<uint32_t> good{7, 2, 0, 6, 8, 3, 1, 4, 9};
  const auto negative = BinaryExpressionExp(n, Op::kLessThan, zero);
  const auto start = BinaryExpressionExp(p, Op::kAdd, one);
  const auto second =
      BinaryExpressionExp(p, Op::kEquals, ConstantValueExp(Value(2)));
  const auto count = BinaryExpressionExp(n, Op::kSubtract, one);

  for (const auto& [name, id] :
       {std::pair{"left", kLeft}, std::pair{"right", kRight},
        std::pair{"byte_left", kByteLeft}, std::pair{"byte_right", kByteRight},
        std::pair{"utf8_left", kUtf8Left},
        std::pair{"utf8_right", kUtf8Right}}) {
    SCOPED_TRACE(name);
    for (bool bytes : {false, true}) {
      const auto column = bytes ? b : s;
      const auto expr = FunctionCallExp(name, {column, n});
      if ((bytes && (id == kUtf8Left || id == kUtf8Right)) ||
          (!bytes && (id == kByteLeft || id == kByteRight))) {
        EXPECT_FALSE(LambProjectionStage::Match(0, expr, schema));
        continue;
      }
      CheckBuiltinStage(schema, input, expr, {0, 9, 8, 4, 2, 3, 7, 1, 0},
                        {5, 6}, id,
                        bytes ? ValueType::kBytes : ValueType::kVarChar);
      CheckBuiltinStage(schema, input,
                        FunctionCallExp("iferror", {expr, column}), all, {});
      CheckBuiltinStage(
          schema, input,
          FunctionCallExp("nulliferror", {FunctionCallExp(name, {column, p})}),
          all, {});
      EXPECT_FALSE(LambProjectionStage::Match(
          0, FunctionCallExp(name, {column, p, n}), schema));
    }
  }

  for (const auto& [name, id] :
       {std::pair{"substr", kSubstr}, std::pair{"substring", kSubstring},
        std::pair{"byte_substr", kByteSubstr}}) {
    SCOPED_TRACE(name);
    for (bool bytes : {false, true}) {
      if (!bytes && id == kByteSubstr) continue;
      SCOPED_TRACE(bytes ? "BYTES" : "STRING");
      const auto column = bytes ? b : s;
      const auto type = bytes ? ValueType::kBytes : ValueType::kVarChar;
      const auto literal = ConstantValueExp(bytes ? Value::Bytes(text)
                                                  : Value(std::string(text)));
      const auto slice = FunctionCallExp(name, {column, p, n});
      const auto strict = BinaryExpressionExp(
          FunctionCallExp("length", {slice}), Op::kGreaterThanEquals, zero);
      const auto nested = FunctionCallExp(name, {literal, start, count});
      CheckBuiltinStage(schema, input,
                        FunctionCallExp("if", {second, nested, column}), all,
                        {});

      CheckBuiltinStage(schema, input, FunctionCallExp(name, {column, p}), all,
                        {}, id, type);
      CheckBuiltinStage(schema, input, strict, good, {5});
      CheckBuiltinStage(schema, input,
                        FunctionCallExp("iferror", {slice, literal}), all, {});
      CheckBuiltinStage(schema, input,
                        FunctionCallExp("if", {negative, column, slice}), all,
                        {});
      CheckBuiltinStage(schema, input, FunctionCallExp("nulliferror", {nested}),
                        all, {});
      CheckBuiltinStage(
          schema, input,
          FunctionCallExp(
              "iferror",
              {FunctionCallExp("concat", {nested, column}), literal}),
          all, {});
    }

    EXPECT_FALSE(
        LambProjectionStage::Match(0, FunctionCallExp(name, {p, n}), schema));
    EXPECT_FALSE(
        LambProjectionStage::Match(0, FunctionCallExp(name, {b, s}), schema));
    EXPECT_FALSE(LambProjectionStage::Match(0, FunctionCallExp(name, {b, p, s}),
                                            schema));
    EXPECT_FALSE(
        LambProjectionStage::Match(0, FunctionCallExp(name, {b}), schema));
    EXPECT_FALSE(LambProjectionStage::Match(
        0, FunctionCallExp(name, {b, p, n, p}), schema));
  }
  EXPECT_FALSE(LambProjectionStage::Match(
      0, FunctionCallExp("byte_substr", {s, p}), schema));
}

TEST(HighProgramTest, SliceBranchesPreserveLiteralsNullsAndLazyErrors) {
  const Schema schema(
      "t", {Column("s", ValueType::kVarChar), Column("b", ValueType::kBytes),
            Column("n", ValueType::kInt64)});
  const auto s = ColumnValueExp("t.s"), b = ColumnValueExp("t.b"),
             n = ColumnValueExp("t.n");
  const auto zero = ConstantValueExp(Value(0));
  const auto positive =
      BinaryExpressionExp(n, BinaryOperation::kGreaterThan, zero);
  const auto negative =
      BinaryExpressionExp(n, BinaryOperation::kLessThan, zero);
  const auto missing = ConstantValueExp(Value());
  DataChunk input(schema);
  for (auto count : {Value(-1), Value(0), Value(9), Value()})
    input.Append(Row({Value("é"), Value::Bytes(std::string("x\0", 2)), count}));
  input.Append(Row({Value(), Value(), Value(2)}));
  input.Append(Row({Value(""), Value::Bytes(""), Value(-1)}));
  const std::vector<uint32_t> all{2, 5, 0, 4, 1, 3, 2, 0};
  const auto payload = std::string(64, 'z') + std::string("\0!", 2);

  for (bool bytes : {false, true}) {
    SCOPED_TRACE(bytes ? "BYTES" : "STRING");
    const auto column = bytes ? b : s;
    const auto literal = ConstantValueExp(bytes ? Value::Bytes(payload)
                                                : Value(std::string(payload)));
    const auto small = ConstantValueExp(bytes ? Value::Bytes("x") : Value("x"));
    const auto repeat = FunctionCallExp("repeat", {column, n});
    const auto pick = FunctionCallExp("if", {positive, repeat, literal});
    const auto recover = FunctionCallExp("iferror", {repeat, literal});
    const auto nullable = FunctionCallExp("nulliferror", {repeat});
    const auto chain =
        FunctionCallExp("coalesce", {missing, nullable, column, literal});

    CheckBuiltinStage(schema, input, pick, all, {});
    CheckBuiltinStage(schema, input, FunctionCallExp("ifnull", {column, small}),
                      all, {});
    CheckBuiltinStage(
        schema, input,
        CaseExpressionExp({{negative, column}, {positive, repeat}}, nullptr),
        all, {});
    CheckBuiltinStage(schema, input,
                      FunctionCallExp("ifnull", {column, repeat}), all, {});
    CheckBuiltinStage(schema, input, recover, all, {});
    CheckBuiltinStage(schema, input, nullable, all, {});
    CheckBuiltinStage(schema, input, FunctionCallExp("iserror", {repeat}), all,
                      {});
    CheckBuiltinStage(schema, input, chain, all, {});
    CheckBuiltinStage(
        schema, input,
        FunctionCallExp("length", {FunctionCallExp("concat", {chain, pick})}),
        all, {});
    CheckBuiltinStage(schema, input,
                      FunctionCallExp("if", {negative, repeat, missing}),
                      {1, 2, 3, 4}, {0, 5});
  }

  EXPECT_FALSE(LambProjectionStage::Match(
      0, FunctionCallExp("if", {positive, s, b}), schema));
}

TEST(HighProgramTest, SliceBranchChargesOnlySelectedLiteralDescriptor) {
  const Schema schema("t", {Column("s", ValueType::kVarChar)});
  const auto s = ColumnValueExp("t.s");
  const Value fallback(std::string(8192, 'x'));
  auto expr = FunctionCallExp(
      "iferror",
      {FunctionCallExp("ifnull", {s, ConstantValueExp(fallback)}), s});
  DataChunk input(schema);
  input.Append(Row({Value("input")}));
  input.Append(Row({Value()}));
  LambProjectionStage::Bound bound{};
  auto item = LambProjectionStage::Match(0, expr, schema, &bound.literals);
  ASSERT_TRUE(item);
  ASSERT_TRUE(item->program.NeedsArena());
  bound.stage = *item;

  for (bool native : {false, true}) {
    if (native) {
      if (!JitInt64Kernels::Available()) break;
      bound.kernel = JitInt64Kernels::CompileStage(item->program);
      ASSERT_TRUE(bound.kernel);
    }
    for (size_t budget : {1024U, 4096U}) {
      ASSIGN_OR_ASSERT_FAIL(
          QueryMemoryGrant, grant,
          QueryMemoryCoordinator::Global().AcquireGrant(budget, budget));
      OocQueryMetrics metrics;
      OocQueryScope scope(&metrics, &grant);
      for (uint32_t row : {0U, 1U}) {
        input.SetSelection(std::array<uint32_t, 1>{row});
        bool attempted = false;
        auto result = TestEvalBound(bound, input, schema, &attempted);

        EXPECT_EQ(attempted, native);
        EXPECT_EQ(grant.UsedBytes(), 0U);
        if (row && budget < StringArena::kDefaultSlabBytes) {
          EXPECT_EQ(result.GetStatus(), Status::kMemoryLimitExceeded);
        } else {
          ASSERT_SUCCESS(result.GetStatus());
          EXPECT_EQ(result.Value().ValueAt(0), row ? fallback : Value("input"));
        }
      }
    }
  }
}

TEST(HighProgramTest, ConcatBorrowsExistingSliceUnderTightGrant) {
  const Schema schema("t", {Column("s", ValueType::kVarChar)});
  const auto s = ColumnValueExp("t.s"), empty = ConstantValueExp(Value(""));
  const Value text(std::string(8192, 'a'));
  ASSIGN_OR_ASSERT_FAIL(
      QueryMemoryGrant, grant,
      QueryMemoryCoordinator::Global().AcquireGrant(1024, 1024));
  OocQueryMetrics metrics;
  OocQueryScope scope(&metrics, &grant);

  for (const auto& expr : {FunctionCallExp("concat", {s, empty}),
                           FunctionCallExp("concat", {empty, s})}) {
    LambProjectionStage::Bound bound{};
    auto item = LambProjectionStage::Match(0, expr, schema, &bound.literals);
    ASSERT_TRUE(item);
    bound.stage = *item;
    for (bool native : {false, true}) {
      if (native) {
        if (!JitInt64Kernels::Available()) break;
        bound.kernel = JitInt64Kernels::CompileStage(item->program);
        ASSERT_TRUE(bound.kernel);
      }
      ColumnVector result(ValueType::kVarChar);
      {
        DataChunk input(schema);
        input.Append(Row({text}));
        input.Append(Row({Value()}));
        bool attempted = false;
        ASSIGN_OR_ASSERT_FAIL(ColumnVector, out,
                              TestEvalBound(bound, input, schema, &attempted));
        EXPECT_EQ(attempted, native);
        result = std::move(out);
      }

      EXPECT_EQ(result.ValueAt(0), text);
      EXPECT_TRUE(result.ValueAt(1).IsNull());
      EXPECT_EQ(grant.UsedBytes(), 0U);
    }
  }
}

TEST(HighProgramTest, FixedWidthResultsReuseOneSlabAcrossLanes) {
  const Schema schema("t", {Column("s", ValueType::kVarChar)});
  const auto s = ColumnValueExp("t.s");
  DataChunk input(schema);
  for (size_t i = 0; i < 64; ++i)
    input.Append(Row({Value(std::string(500 + i, 'a'))}));
  const auto length =
      FunctionCallExp("length", {FunctionCallExp("concat", {s, s})});
  ASSIGN_OR_ASSERT_FAIL(
      QueryMemoryGrant, grant,
      QueryMemoryCoordinator::Global().AcquireGrant(4096, 4096));
  OocQueryMetrics metrics;
  OocQueryScope scope(&metrics, &grant);
  LambProjectionStage::Bound bound{};
  auto item = LambProjectionStage::Match(0, length, schema, &bound.literals);
  ASSERT_TRUE(item);
  bound.stage = *item;

  for (bool native : {false, true}) {
    if (native) {
      if (!JitInt64Kernels::Available()) break;
      bound.kernel = JitInt64Kernels::CompileStage(item->program);
      ASSERT_TRUE(bound.kernel);
    }
    bool attempted = false;
    ASSIGN_OR_ASSERT_FAIL(ColumnVector, out,
                          TestEvalBound(bound, input, schema, &attempted));

    EXPECT_EQ(attempted, native);
    ASSERT_EQ(out.Size(), input.Size());
    for (size_t i = 0; i < input.Size(); ++i)
      EXPECT_EQ(out.ValueAt(i), Value(static_cast<int64_t>(1000 + 2 * i)));
    EXPECT_EQ(grant.UsedBytes(), 0U);
  }
}

TEST(HighProgramTest, ConcatArenaChargesOnlyLiveLanesAndBypassesSqlHandlers) {
  TestTileBindPool tile_bind_pool;
  const Schema schema(
      "t", {Column("s", ValueType::kVarChar), Column("i", ValueType::kInt64)});
  const auto s = ColumnValueExp("t.s"), i = ColumnValueExp("t.i");
  const auto zero = ConstantValueExp(Value(0));
  const auto length =
      FunctionCallExp("length", {FunctionCallExp("concat", {s, s})});
  const auto test = BinaryExpressionExp(i, BinaryOperation::kGreaterThan, zero);
  const auto expr = FunctionCallExp(
      "iferror", {FunctionCallExp("if", {test, length, zero}), zero});
  DataChunk input(schema);
  input.Append(Row({Value(std::string(8192, 'a')), Value(0)}));
  input.Append(Row({Value(), Value(1)}));
  input.Append(Row({Value(std::string(8192, 'b')), Value(1)}));
  LambProjectionStage::Bound bound{};
  auto item = LambProjectionStage::Match(0, expr, schema, &bound.literals);
  ASSERT_TRUE(item);
  bound.stage = *item;
  ASSIGN_OR_ASSERT_FAIL(
      QueryMemoryGrant, grant,
      QueryMemoryCoordinator::Global().AcquireGrant(1024, 1024));
  OocQueryMetrics metrics;
  OocQueryScope scope(&metrics, &grant);

  for (bool native : {false, true}) {
    if (native) {
      if (!JitInt64Kernels::Available()) break;
      bound.kernel = JitInt64Kernels::CompileStage(item->program);
      ASSERT_TRUE(bound.kernel);
    }
    for (bool active : {false, true}) {
      input.SetSelection(std::array<uint32_t, 3>{0, 1, active ? 2U : 0U});
      if (native) {
        std::vector<LambScalar::Input> views;
        ASSERT_TRUE(tile_bind_pool.Bind(input, *item, views));
        std::array<int64_t, 3> bits;
        std::array<uint64_t, 1> nulls;
        LambStageArena arena(&grant);
        auto count = bound.kernel->RunStage(
            views.data(), bound.literals.data(), input.Selection().data(),
            input.Size(), bits.data(), nulls.data(), nullptr, nullptr, nullptr,
            &arena);

        EXPECT_EQ(count, active ? UINT64_MAX : input.Size());
        if (active) {
          EXPECT_EQ(arena.GetStatus().GetCode(),
                    StatusCode::kMemoryLimitExceeded);
        } else {
          ASSERT_SUCCESS(arena.GetStatus());
        }
      }
      bool attempted = false;
      auto result = TestEvalBound(bound, input, schema, &attempted);

      EXPECT_EQ(attempted, native);
      EXPECT_EQ(grant.UsedBytes(), 0U);
      if (active) {
        EXPECT_EQ(result.GetStatus().GetCode(),
                  StatusCode::kMemoryLimitExceeded);
      } else {
        ASSERT_SUCCESS(result.GetStatus());
        ASSERT_EQ(result.Value().Size(), input.Size());
        EXPECT_EQ(result.Value().ValueAt(0), Value(0));
        EXPECT_TRUE(result.Value().ValueAt(1).IsNull());
        EXPECT_EQ(result.Value().ValueAt(2), Value(0));
      }
    }
  }
}

TEST(HighProgramTest, UnaryNumericStagesMatchAstAcrossSignedAndFloatingEdges) {
  using enum ScalarFunctionId;
  const Schema schema(
      "t", {Column("i", ValueType::kInt64), Column("d", ValueType::kDouble)});
  const auto i = ColumnValueExp("t.i"), d = ColumnValueExp("t.d");
  const double inf = std::numeric_limits<double>::infinity();
  DataChunk input(schema);
  input.Append(Row({Value(), Value()}));
  input.Append(Row({Value(INT64_MIN), Value(-0.0)}));
  input.Append(Row({Value(INT64_MAX), Value(0.0)}));
  input.Append(Row({Value(-1), Value(-0.25)}));
  input.Append(Row({Value(0), Value(0.75)}));
  input.Append(Row({Value(3), Value(inf)}));
  input.Append(Row({Value(-7), Value(-inf)}));
  input.Append(
      Row({Value(42), Value(std::numeric_limits<double>::quiet_NaN())}));
  const std::vector<uint32_t> all{7, 3, 0, 2, 4, 1, 6, 5, 1};

  CheckBuiltinStage(schema, input, FunctionCallExp("abs", {i}),
                    {7, 3, 0, 2, 4, 6, 5}, {1}, kAbs, ValueType::kInt64);
  CheckBuiltinStage(schema, input, FunctionCallExp("abs", {d}), all, {}, kAbs);
  CheckBuiltinStage(schema, input, FunctionCallExp("bit_count", {i}), all, {},
                    kBitCount, ValueType::kInt64);
  EXPECT_FALSE(
      LambProjectionStage::Match(0, FunctionCallExp("bit_count", {d}), schema));
  for (auto id :
       {kSign, kSafeNegate, kCeil, kCeiling, kFloor, kIsInf, kIsNan}) {
    const std::string name(ScalarFunctionName(id));
    SCOPED_TRACE(name);
    CheckBuiltinStage(schema, input, FunctionCallExp(name, {i}), all, {}, id,
                      ValueType::kInt64);
    CheckBuiltinStage(
        schema, input, FunctionCallExp(name, {d}), all, {}, id,
        id == kIsInf || id == kIsNan ? ValueType::kInt64 : ValueType::kDouble);
  }
}

TEST(HighProgramTest, SafeArithmeticStagesSuppressOnlyTheirOwnOverflow) {
  using enum ScalarFunctionId;
  const Schema schema(
      "t", {Column("i", ValueType::kInt64), Column("j", ValueType::kInt64),
            Column("x", ValueType::kDouble), Column("y", ValueType::kDouble)});
  const auto i = ColumnValueExp("t.i"), j = ColumnValueExp("t.j");
  const auto x = ColumnValueExp("t.x"), y = ColumnValueExp("t.y");
  const double max = std::numeric_limits<double>::max();
  const double inf = std::numeric_limits<double>::infinity();
  DataChunk input(schema);
  input.Append(Row({Value(INT64_MAX), Value(1), Value(max), Value(max)}));
  input.Append(Row({Value(INT64_MIN), Value(1), Value(-max), Value(max)}));
  input.Append(Row({Value(INT64_MIN), Value(-1), Value(max), Value(2.0)}));
  input.Append(Row({Value(), Value(2), Value(), Value(-0.0)}));
  input.Append(Row({Value(42), Value(), Value(0.0), Value()}));
  input.Append(Row({Value(-3), Value(4), Value(-0.0), Value(0.0)}));
  input.Append(Row({Value(0), Value(-2), Value(inf), Value(-inf)}));
  input.Append(Row({Value(9), Value(7), Value(1.25),
                    Value(std::numeric_limits<double>::quiet_NaN())}));
  const std::vector<uint32_t> all{4, 2, 1, 5, 0, 3, 7, 6, 0};
  const auto magnitude = FunctionCallExp("abs", {i});

  for (auto id : {kSafeAdd, kSafeSubtract, kSafeMultiply}) {
    const std::string name(ScalarFunctionName(id));
    SCOPED_TRACE(name);
    CheckBuiltinStage(schema, input, FunctionCallExp(name, {i, j}), all, {}, id,
                      ValueType::kInt64);
    CheckBuiltinStage(schema, input, FunctionCallExp(name, {x, y}), all, {},
                      id);
    CheckBuiltinStage(schema, input, FunctionCallExp(name, {i, y}), all, {},
                      id);
    CheckBuiltinStage(schema, input, FunctionCallExp(name, {x, j}), all, {},
                      id);
    const auto nested = FunctionCallExp(name, {j, magnitude});
    CheckBuiltinStage(schema, input, nested, {4, 5, 0, 3, 7, 6}, {1, 2}, id,
                      ValueType::kInt64);
    CheckBuiltinStage(schema, input, FunctionCallExp("iserror", {nested}), all,
                      {});
  }
  CheckBuiltinStage(
      schema, input,
      FunctionCallExp("iserror", {FunctionCallExp("safe_negate", {magnitude})}),
      all, {});
}

TEST(HighProgramTest, BitwiseStagesUseLogicalShiftsAndMaskInvalidCounts) {
  const Schema schema(
      "t", {Column("i", ValueType::kInt64), Column("d", ValueType::kInt64)});
  const auto i = ColumnValueExp("t.i"), d = ColumnValueExp("t.d");
  const auto zero = ConstantValueExp(Value(0));
  const auto min = Value(std::numeric_limits<int64_t>::min());
  DataChunk input(schema);
  input.Append(Row({Value(-13), Value(0)}));
  input.Append(Row({Value(-1), Value(63)}));
  input.Append(Row({min, Value(1)}));
  input.Append(Row({Value(-1), Value(64)}));
  input.Append(Row({Value(3), Value(std::numeric_limits<int64_t>::max())}));
  input.Append(Row({Value(), Value(-1)}));
  input.Append(Row({min, Value()}));
  input.Append(Row({Value(2), Value(-1)}));
  input.Append(Row({Value(3), min}));
  const std::vector<uint32_t> safe{6, 1, 0, 3, 2, 4, 5, 1},
      all{8, 6, 1, 0, 3, 7, 2, 4, 5, 1};
  using enum ScalarFunctionId;
  for (auto id : {kInternalBitAnd, kInternalBitOr, kInternalBitXor,
                  kInternalShiftLeft, kInternalShiftRight}) {
    const auto expr =
        FunctionCallExp(std::string(ScalarFunctionName(id)), {i, d});
    SCOPED_TRACE(expr->ToString());
    if (id != kInternalShiftLeft && id != kInternalShiftRight) {
      CheckBuiltinStage(schema, input, expr, all, {}, id, ValueType::kInt64);
      continue;
    }
    CheckBuiltinStage(schema, input, expr, safe, {7, 8}, id, ValueType::kInt64);
    CheckBuiltinStage(schema, input, FunctionCallExp("iferror", {expr, zero}),
                      all, {});
    CheckBuiltinStage(
        schema, input,
        FunctionCallExp(
            "if", {BinaryExpressionExp(d, BinaryOperation::kGreaterThan, zero),
                   expr, zero}),
        all, {});
  }
}

TEST(HighProgramTest, SignedDivModStagesPreserveDiagnosticsAndMaskedLanes) {
  const Schema schema(
      "t", {Column("i", ValueType::kInt64), Column("d", ValueType::kInt64)});
  const auto i = ColumnValueExp("t.i"), d = ColumnValueExp("t.d");
  const auto zero = ConstantValueExp(Value(0));
  const auto min = Value(std::numeric_limits<int64_t>::min());
  DataChunk input(schema);
  input.Append(Row({Value(-13), Value(5)}));
  input.Append(Row({Value(13), Value(-5)}));
  input.Append(Row({Value(), Value(0)}));
  input.Append(Row({min, Value()}));
  input.Append(Row({min, Value(-1)}));
  input.Append(Row({Value(1), Value(0)}));
  input.Append(Row({min, Value(1)}));
  const std::vector<uint32_t> valid{6, 1, 0, 3, 2, 1},
      all{5, 4, 3, 0, 1, 2, 6, 5};

  for (auto id : {ScalarFunctionId::kDiv, ScalarFunctionId::kMod,
                  ScalarFunctionId::kUnknown}) {
    const auto call = [&](const Expression& divisor) {
      return id == ScalarFunctionId::kUnknown
                 ? BinaryExpressionExp(i, BinaryOperation::kModulo, divisor)
                 : FunctionCallExp(std::string(ScalarFunctionName(id)),
                                   {i, divisor});
    };
    const auto expr = call(d);
    SCOPED_TRACE(expr->ToString());
    CheckBuiltinStage(schema, input, expr, valid, {4, 5}, id,
                      ValueType::kInt64);
    CheckBuiltinStage(schema, input, call(ConstantValueExp(Value(-7))), all, {},
                      id, ValueType::kInt64);
    CheckBuiltinStage(schema, input, FunctionCallExp("iferror", {expr, zero}),
                      all, {});
    CheckBuiltinStage(
        schema, input,
        FunctionCallExp(
            "if", {BinaryExpressionExp(d, BinaryOperation::kGreaterThan, zero),
                   expr, zero}),
        all, {});
  }
}

TEST(HighProgramTest, TextCastStageSharesParsingAndMasksConversionErrors) {
  const Schema schema("t", {Column("s", ValueType::kVarChar)});
  const auto s = ColumnValueExp("t.s");
  DataChunk input(schema);
  input.Append(Row({Value()}));
  for (const auto* text :
       {" +42 ", "-0", "0x7f", "-9223372036854775808", "9223372036854775808",
        "", "1.25e-3", "+Inf", "-1e900", "oops", "-0x8000000000000000"})
    input.Append(Row({Value(text)}));
  input.Append(Row({Value(std::string("2\0x", 3))}));
  const std::vector<uint32_t> all{12, 11, 10, 1, 0, 2, 5, 3, 7, 9, 6, 4, 8, 10};
  const auto strict = CastExpressionExp(s, "INT64");
  const auto safe = CastExpressionExp(s, "INT64", true);
  const auto real = CastExpressionExp(s, "FLOAT64");
  const auto fallback =
      CastExpressionExp(ConstantValueExp(Value(" +17 ")), "INT64");

  CheckBuiltinStage(schema, input, strict, {0, 4, 3, 2, 11, 1, 3},
                    {5, 6, 7, 8, 9, 10, 12});
  CheckBuiltinStage(schema, input, real, {2, 0, 1, 4, 5, 7, 8, 2},
                    {3, 6, 9, 10, 11, 12});
  CheckBuiltinStage(schema, input, safe, all, {});
  CheckBuiltinStage(schema, input, CastExpressionExp(s, "DOUBLE", true), all,
                    {});
  CheckBuiltinStage(schema, input,
                    FunctionCallExp("iferror", {strict, fallback}), all, {});
  CheckBuiltinStage(schema, input, FunctionCallExp("iserror", {real}), all, {});
  CheckBuiltinStage(
      schema, input,
      FunctionCallExp("if", {UnaryExpressionExp(safe, UnaryOperation::kIsNull),
                             fallback, strict}),
      all, {});
  EXPECT_FALSE(
      LambProjectionStage::Match(0, CastExpressionExp(s, "UINT64"), schema));
}

TEST(HighProgramTest, TextCastFilterRebindsLiteralSlicesAcrossInvocations) {
  const Schema schema("t", {Column("i", ValueType::kInt64)});
  const auto predicate = [](const char* text) {
    return BinaryExpressionExp(
        ColumnValueExp("t.i"), BinaryOperation::kLessThan,
        CastExpressionExp(ConstantValueExp(Value(text)), "INT64", true));
  };
  DataChunk input(schema);
  input.Append(Row({Value(-1)}));
  input.Append(Row({Value()}));
  input.Append(Row({Value(42)}));
  LambProjectionStage::Bound bound{};
  const auto stage = LambFilterStage::Match(predicate("0"), schema);
  ASSERT_TRUE(stage);
  ASSERT_TRUE(stage->predicate->program.NeedsArena());
  bound.stage = *stage->predicate;

  for (bool native : {false, true}) {
    if (native) {
      if (!JitInt64Kernels::Available()) break;
      bound.kernel = JitInt64Kernels::CompileStage(bound.stage.program);
      ASSERT_TRUE(bound.kernel);
    }
    for (auto* text : {"0", "9223372036854775807", "invalid", "-1"}) {
      const auto expr = predicate(text);
      ASSERT_EQ(LambFilterStage::Match(expr, schema, &bound.literals), stage);
      bool attempted = false;
      ASSIGN_OR_ASSERT_FAIL(ColumnVector, flags,
                            TestEvalBound(bound, input, schema, &attempted));

      EXPECT_EQ(attempted, native);
      for (size_t i = 0; i < input.Size(); ++i) {
        ASSIGN_OR_ASSERT_FAIL(Value, expected,
                              expr->TryEvaluate(input.RowAt(i), schema));
        EXPECT_EQ(flags.ValueAt(i), expected);
      }
    }
  }
}

TEST(HighProgramTest, NumericCastStageReplaysOnlyUncaughtConversionErrors) {
  const Schema schema("t", {Column("d", ValueType::kDouble)});
  const auto d = ColumnValueExp("t.d");
  const auto strict = CastExpressionExp(d, "INT64");
  const auto safe = CastExpressionExp(d, "int64", true);
  const auto fallback = ConstantValueExp(Value(-3));
  const double inf = std::numeric_limits<double>::infinity();
  DataChunk input(schema);
  input.Append(Row({Value()}));
  for (double v :
       {0.5, -0.5, std::nextafter(0.5, 0.0), -0.0, -0x1p63,
        std::nextafter(0x1p63, 0.0), 0x1p63, std::nextafter(-0x1p63, -inf), inf,
        -inf, std::numeric_limits<double>::quiet_NaN()})
    input.Append(Row({Value(v)}));
  const std::vector<uint32_t> all{11, 2, 4, 0, 8, 9, 1, 7, 3, 5, 10, 6, 7};

  CheckBuiltinStage(schema, input, strict, {2, 0, 5, 6, 1, 3, 4, 2},
                    {7, 8, 9, 10, 11});
  CheckBuiltinStage(schema, input, safe, all, {});
  CheckBuiltinStage(schema, input,
                    FunctionCallExp("iferror", {strict, fallback}), all, {});
  CheckBuiltinStage(schema, input, FunctionCallExp("iferror", {safe, fallback}),
                    all, {});
  CheckBuiltinStage(schema, input,
                    FunctionCallExp("coalesce", {safe, fallback}), all, {});
  const auto valid = UnaryExpressionExp(safe, UnaryOperation::kIsNotNull);
  CheckBuiltinStage(
      schema, input,
      FunctionCallExp("if",
                      {valid, strict,
                       CastExpressionExp(ConstantValueExp(Value()), "INT64")}),
      all, {});
  for (const auto* target :
       {"UINT64", "INT32", "NUMERIC(2,3)", "DECIMAL(39,0)"})
    EXPECT_FALSE(
        LambProjectionStage::Match(0, CastExpressionExp(d, target), schema));
}

TEST(HighProgramTest, SafeCastPropagatesFailuresInItsChild) {
  const Schema schema("t", {Column("i", ValueType::kInt64)});
  const auto i = ColumnValueExp("t.i");
  const auto one = ConstantValueExp(Value(1));
  const auto sum = BinaryExpressionExp(i, BinaryOperation::kAdd, one);
  const auto quotient = BinaryExpressionExp(one, BinaryOperation::kDivide, i);
  DataChunk input(schema);
  for (auto v : {Value(INT64_MAX), Value(INT64_MIN), Value(), Value(0),
                 Value(-2), Value((int64_t{1} << 53) + 1)})
    input.Append(Row({v}));
  const std::vector<uint32_t> all{2, 0, 5, 1, 3, 4, 1};

  CheckBuiltinStage(schema, input, CastExpressionExp(i, "DOUBLE"), all, {});
  const auto cast_sum = CastExpressionExp(sum, "FLOAT64", true);
  CheckBuiltinStage(schema, input, cast_sum, {2, 3, 1, 4, 5}, {0});
  CheckBuiltinStage(schema, input, FunctionCallExp("iferror", {cast_sum, one}),
                    all, {});
  CheckBuiltinStage(schema, input, CastExpressionExp(quotient, "INT64", true),
                    {1, 4, 0, 2}, {3});
  for (const auto* target : {"FLOAT", "FLOAT32", "REAL"})
    EXPECT_FALSE(
        LambProjectionStage::Match(0, CastExpressionExp(i, target), schema));
  CheckBuiltinStage(
      schema, input,
      CastExpressionExp(BinaryExpressionExp(i, BinaryOperation::kEquals, one),
                        "DOUBLE"),
      all, {});
}

TEST(HighProgramTest, DatePartStageMatchesAstAcrossEpochLeapDaysAndNulls) {
  using enum ScalarFunctionId;
  const Schema schema("t", {Column("d", ValueType::kDate)});
  const auto date = ColumnValueExp("t.d");
  DataChunk input(schema);
  ASSIGN_OR_ASSERT_FAIL(Value, leap, Value::TryDate("2000-02-29"));
  for (auto v :
       {Value::DateFromDays(kDateMinDays), Value::DateFromDays(-1), Value(),
        Value::DateFromDays(0), leap, Value::DateFromDays(kDateMaxDays)})
    input.Append(Row({v}));
  std::vector<uint32_t> rows{5, 2, 0, 3, 4, 1, 2, 4};
  // Non-leap centuries, leap centuries, week 0, and ISO weeks spanning
  // either side of a year boundary (including a 53-week year).
  for (auto text : {"0001-01-01", "1900-03-01", "2000-03-01", "2004-12-31",
                    "2005-01-01", "2005-01-03", "2017-01-01", "2018-12-31",
                    "2020-12-31", "2021-01-03", "2021-01-04", "2100-03-01"}) {
    ASSIGN_OR_ASSERT_FAIL(Value, sample, Value::TryDate(text));
    rows.push_back(static_cast<uint32_t>(input.Size()));
    input.Append(Row({sample}));
  }

  for (auto id : {kExtractYear, kExtractMonth, kExtractDay, kExtractQuarter,
                  kExtractDayofweek, kExtractWeekday, kExtractDayofyear,
                  kExtractWeek, kExtractIsoweek, kExtractIsoyear, kExtractHour,
                  kExtractMinute, kExtractSecond, kExtractMillisecond,
                  kExtractMicrosecond, kExtractNanosecond}) {
    const std::string name(ScalarFunctionName(id));
    SCOPED_TRACE(name);
    CheckBuiltinStage(schema, input, FunctionCallExp(name, {date}), rows, {},
                      id, ValueType::kInt64);
  }
  const auto year = FunctionCallExp("extract_year", {date});
  const auto before = BinaryExpressionExp(year, BinaryOperation::kLessThan,
                                          ConstantValueExp(Value(1970)));
  const auto day = FunctionCallExp("extract_day", {date});
  const auto month = FunctionCallExp("extract_month", {date});

  ASSERT_TRUE(LambFilterStage::Match(before, schema));
  CheckBuiltinStage(schema, input, FunctionCallExp("if", {before, month, day}),
                    rows, {});
  EXPECT_FALSE(LambProjectionStage::Match(
      0, year, Schema("t", {Column("d", ValueType::kVarChar)})));
  EXPECT_FALSE(LambProjectionStage::Match(
      0, FunctionCallExp("extract_week(monday)", {date}), schema));
  EXPECT_FALSE(LambProjectionStage::Match(
      0, FunctionCallExp("extract_year", {date, date}), schema));
}

TEST(HighProgramTest, MathLanesKeepIntegerPrecisionAndVariableDigits) {
  using enum ScalarFunctionId;
  const Schema schema(
      "t", {Column("i", ValueType::kInt64), Column("x", ValueType::kDouble),
            Column("n", ValueType::kInt64)});
  const auto i = ColumnValueExp("t.i"), x = ColumnValueExp("t.x"),
             n = ColumnValueExp("t.n");
  DataChunk input(schema);
  input.Append(Row({Value(), Value(2.25), Value(1)}));
  input.Append(Row({Value(int64_t{9007199254740993}), Value(-0.0), Value(0)}));
  input.Append(Row({Value(-155), Value(-155.5), Value(-1)}));
  input.Append(Row({Value(INT64_MAX), Value(), Value(-1)}));
  input.Append(Row({Value(INT64_MIN), Value(1.25), Value(-19)}));
  input.Append(Row({Value(1), Value(std::numeric_limits<double>::quiet_NaN()),
                    Value(INT64_MIN)}));
  input.Append(Row(
      {Value(2), Value(std::numeric_limits<double>::infinity()), Value(2)}));
  input.Append(Row({Value(3), Value(-2.5), Value()}));
  input.Append(Row({Value(4), Value(-1.25), Value(INT64_MAX)}));

  for (auto id : {kRound, kTrunc, kTruncate}) {
    const std::string name(ScalarFunctionName(id));
    for (bool floating : {false, true}) {
      for (bool binary : {false, true}) {
        SCOPED_TRACE(name);
        std::vector<Expression> args{floating ? x : i};
        if (binary) args.push_back(n);
        const auto expr = FunctionCallExp(name, args);
        std::vector<uint32_t> safe{1}, bad;
        for (uint32_t r = 0; r < input.Size(); ++r)
          (expr->TryEvaluate(input.RowAt(r), schema).HasValue() ? safe : bad)
              .push_back(r);

        CheckBuiltinStage(schema, input, expr, safe, bad, id,
                          floating ? ValueType::kDouble : ValueType::kInt64);
      }
    }
    EXPECT_FALSE(
        LambProjectionStage::Match(0, FunctionCallExp(name, {i, x}), schema));
  }
  auto rounded = FunctionCallExp("round", {i, n});
  CheckBuiltinStage(schema, input, FunctionCallExp("iferror", {rounded, n}),
                    {3, 4, 1, 0, 7, 6, 8, 5}, {});
}

TEST(HighProgramTest, ExtremaPreserveFirstTieNanAndStrictArgumentOrder) {
  using enum ScalarFunctionId;
  const Schema schema(
      "t", {Column("i", ValueType::kInt64), Column("x", ValueType::kDouble),
            Column("y", ValueType::kDouble)});
  const auto i = ColumnValueExp("t.i"), x = ColumnValueExp("t.x"),
             y = ColumnValueExp("t.y");
  DataChunk input(schema);
  input.Append(Row({Value(0), Value(-0.0), Value(0.0)}));
  input.Append(Row({Value(0), Value(0.0), Value(-0.0)}));
  input.Append(Row(
      {Value(3), Value(5.0), Value(std::numeric_limits<double>::quiet_NaN())}));
  input.Append(Row({Value(1), Value(), Value(-1.0)}));
  input.Append(Row({Value(INT64_MAX), Value(-4.5), Value(42.0)}));
  input.Append(Row({Value(), Value(2.0), Value(1.0)}));
  const std::vector<uint32_t> all{4, 1, 0, 3, 2, 5, 0};

  for (auto id : {kGreatest, kLeast}) {
    const std::string name(ScalarFunctionName(id));
    CheckBuiltinStage(schema, input, FunctionCallExp(name, {x}), all, {}, id);
    CheckBuiltinStage(schema, input, FunctionCallExp(name, {x, y}), all, {},
                      id);
    CheckBuiltinStage(schema, input, FunctionCallExp(name, {x, y, i, x}), all,
                      {}, id);
    CheckBuiltinStage(
        schema, input,
        FunctionCallExp(name, {i, ConstantValueExp(Value(INT64_MAX - 1)), i}),
        all, {}, id, ValueType::kInt64);
    const auto root = FunctionCallExp("sqrt", {y});
    CheckBuiltinStage(schema, input, FunctionCallExp(name, {x, i, root}),
                      {5, 0, 1, 4}, {3}, id);
  }
}

TEST(HighProgramTest, BuiltinStageSeparatesSameShapeNumericCalls) {
  using enum ScalarFunctionId;
  const Schema schema(
      "t", {Column("i", ValueType::kInt64), Column("d", ValueType::kDouble)});
  DataChunk input(schema);
  input.Append(Row({Value(), Value()}));
  input.Append(Row({Value(1), Value(0.5)}));
  input.Append(Row({Value(0), Value(-0.0)}));
  input.Append(Row({Value(-1), Value(-1.0)}));
  input.Append(Row({Value(2), Value(2.0)}));
  input.Append(
      Row({Value(INT64_MAX), Value(std::numeric_limits<double>::infinity())}));
  input.Append(
      Row({Value(INT64_MIN), Value(std::numeric_limits<double>::quiet_NaN())}));

  for (const auto* col : {"t.i", "t.d"}) {
    for (auto id :
         {kLog,  kLog10, kSqrt, kLn,   kAcos,    kAsin,    kCbrt, kExp,
          kCos,  kSin,   kTan,  kAtan, kRadians, kDegrees, kCosh, kSinh,
          kTanh, kCsc,   kSec,  kCot,  kSech,    kCsch,    kCoth}) {
      const std::string name(ScalarFunctionName(id));
      SCOPED_TRACE(name + "(" + col + ")");
      auto expr = FunctionCallExp(name, {ColumnValueExp(col)});
      std::vector<uint32_t> safe{1}, bad;
      for (uint32_t i = 0; i < input.Size(); ++i) {
        const auto ast = expr->TryEvaluate(input.RowAt(i), schema);
        (ast.HasValue() ? safe : bad).push_back(i);
      }
      CheckBuiltinStage(schema, input, expr, safe, bad, id);
    }
  }
}

TEST(HighProgramTest, BinaryMathHandlesNullableResultsAndArgumentErrors) {
  using enum ScalarFunctionId;
  const Schema schema(
      "t", {Column("x", ValueType::kInt64), Column("y", ValueType::kDouble)});
  DataChunk input(schema);
  input.Append(Row({Value(4), Value(2.0)}));
  input.Append(Row({Value(-2), Value(0.5)}));
  input.Append(Row({Value(1), Value(-0.0)}));
  input.Append(Row({Value(0), Value(-1.0)}));
  input.Append(Row({Value(), Value(-1.0)}));
  input.Append(Row({Value(3), Value()}));
  input.Append(Row({Value(INT64_MAX), Value(1.0)}));
  input.Append(Row({Value(7), Value(1e-309)}));
  auto x = ColumnValueExp("t.x");
  auto y = ColumnValueExp("t.y");

  for (auto id : {kLog, kAtan2, kIeeeDivide, kSafeDivide, kPow, kPower}) {
    const std::string name(ScalarFunctionName(id));
    SCOPED_TRACE(name);
    auto expr = FunctionCallExp(name, {x, y});
    std::vector<uint32_t> safe{0}, bad;
    for (uint32_t i = 0; i < input.Size(); ++i) {
      const auto ast = expr->TryEvaluate(input.RowAt(i), schema);
      (ast.HasValue() ? safe : bad).push_back(i);
    }
    CheckBuiltinStage(schema, input, expr, safe, bad, id);
  }
  auto root = FunctionCallExp("sqrt", {y});
  auto nested = FunctionCallExp("safe_divide", {x, root});
  CheckBuiltinStage(schema, input, nested, {2, 5, 0, 1, 6}, {3, 4},
                    kSafeDivide);
  auto fallback =
      FunctionCallExp("iferror", {nested, ConstantValueExp(Value(42.0))});
  CheckBuiltinStage(schema, input, fallback, {4, 3, 2, 0, 1, 5, 7, 6, 4}, {});
  EXPECT_FALSE(
      LambProjectionStage::Match(0, FunctionCallExp("sqrt", {x, y}), schema));
  EXPECT_FALSE(
      LambProjectionStage::Match(0, FunctionCallExp("pow", {x}), schema));
}

TEST(HighProgramTest, BuiltinStageReplaysOnlyActiveDomainErrorsInLogicalOrder) {
  const Schema schema(
      "t", {Column("flag", ValueType::kInt64), Column("x", ValueType::kInt64),
            Column("y", ValueType::kDouble)});
  auto positive = BinaryExpressionExp(ColumnValueExp("t.flag"),
                                      BinaryOperation::kGreaterThan,
                                      ConstantValueExp(Value(0)));
  auto expr = FunctionCallExp(
      "if", {positive, FunctionCallExp("sqrt", {ColumnValueExp("t.x")}),
             FunctionCallExp("ln", {ColumnValueExp("t.y")})});
  DataChunk input(schema);
  input.Append(Row({Value(0), Value(-1), Value(1.0)}));
  input.Append(Row({Value(1), Value(4), Value(-1.0)}));
  input.Append(Row({Value(), Value(-1), Value()}));
  input.Append(Row({Value(1), Value(-1), Value(1.0)}));
  input.Append(Row({Value(0), Value(4), Value(0.0)}));

  CheckBuiltinStage(schema, input, expr, {1, 2, 0, 1}, {3, 4});
}

TEST(HighProgramTest, BuiltinStageCatchesOnlyErrorsInTheProtectedExpression) {
  TestTileBindPool tile_bind_pool;
  const Schema schema(
      "t", {Column("x", ValueType::kInt64), Column("y", ValueType::kDouble),
            Column("z", ValueType::kInt64)});
  const auto x = ColumnValueExp("t.x"), y = ColumnValueExp("t.y");
  const auto z = ColumnValueExp("t.z");
  const auto root = FunctionCallExp("sqrt", {x});
  const auto recover =
      FunctionCallExp("iferror", {root, FunctionCallExp("ln", {y})});
  const auto failed = FunctionCallExp("iserror", {recover});
  const auto one = ConstantValueExp(Value(1));
  const auto quotient = BinaryExpressionExp(one, BinaryOperation::kDivide, z);
  const auto fallback =
      FunctionCallExp("if", {BinaryExpressionExp(z, BinaryOperation::kEquals,
                                                 ConstantValueExp(Value(0))),
                             quotient, FunctionCallExp("sqrt", {y})});
  DataChunk input(schema);
  input.Append(Row({Value(4), Value(0.0), Value(INT64_MAX)}));
  input.Append(Row({Value(-1), Value(1.0), Value(3)}));
  input.Append(Row({Value(), Value(-1.0), Value()}));
  input.Append(Row({Value(-9), Value(0.0), Value(0)}));
  input.Append(Row({Value(-1), Value(), Value(INT64_MAX)}));
  input.Append(Row({Value(0), Value(2.0), Value(-1)}));
  input.Append(Row({Value(-1), Value(-1.0), Value(2)}));
  const std::vector<uint32_t> all{6, 2, 1, 3, 0, 4, 5, 6};
  const std::vector<uint32_t> safe{0, 4, 2, 1, 5, 1};

  // A NULL first argument suppresses LN(-1). For rows 3 and 6 the
  // handler itself fails and only an enclosing handler can catch it.
  CheckBuiltinStage(schema, input, recover, safe, {3, 6});
  CheckBuiltinStage(schema, input, failed, all, {});
  CheckBuiltinStage(schema, input, FunctionCallExp("nulliferror", {recover}),
                    all, {});
  CheckBuiltinStage(schema, input,
                    FunctionCallExp("iferror", {recover, quotient}),
                    {6, 0, 1, 2, 4, 5, 6}, {3});
  // Reversing the two failing rows switches the first error from division
  // by zero to SQRT(-1), independently of physical row order.
  CheckBuiltinStage(schema, input,
                    FunctionCallExp("iferror", {recover, fallback}), safe,
                    {3, 6});

  const auto filter = LambFilterStage::Match(failed, schema);
  ASSERT_TRUE(filter);
  if (!JitInt64Kernels::Available()) return;
  input.SetSelection(all);
  auto kernel = JitInt64Kernels::CompileSelection(filter->predicate->program);
  ASSERT_TRUE(kernel);
  std::vector<LambScalar::Input> views;
  ASSERT_TRUE(tile_bind_pool.Bind(input, *filter->predicate, views));
  std::vector<uint32_t> rows(all.size());
  const auto count = kernel->RunSelection(views.data(), nullptr, all.data(),
                                          all.size(), rows.data());

  ASSERT_EQ(count, 3U);
  rows.resize(count);
  EXPECT_EQ(rows, (std::vector<uint32_t>{0, 3, 7}));
}

TEST(HighProgramTest, BuiltinStageCatchesCheckedArithmeticWithoutReplay) {
  const Schema schema("t", {Column("i", ValueType::kInt64)});
  const auto i = ColumnValueExp("t.i"), one = ConstantValueExp(Value(1));
  const auto sum = BinaryExpressionExp(i, BinaryOperation::kAdd, one);
  const auto quotient = BinaryExpressionExp(one, BinaryOperation::kDivide, i);
  DataChunk input(schema);
  for (auto value : {Value(INT64_MAX), Value(), Value(-2), Value(0)})
    input.Append(Row({value}));
  const std::vector<uint32_t> all{2, 0, 3, 1, 0, 2};

  for (const auto& expr : {sum, quotient}) {
    CheckBuiltinStage(schema, input, FunctionCallExp("iserror", {expr}), all,
                      {});
    CheckBuiltinStage(schema, input, FunctionCallExp("nulliferror", {expr}),
                      all, {});
  }
  CheckBuiltinStage(schema, input, FunctionCallExp("iferror", {sum, i}), all,
                    {});
  CheckBuiltinStage(
      schema, input,
      FunctionCallExp("iferror", {quotient, ConstantValueExp(Value(-0.0))}),
      all, {});
  const auto half = ConstantValueExp(Value(0.5));
  const auto negative_zero = ConstantValueExp(Value(-0.0));
  const auto positive =
      BinaryExpressionExp(i, BinaryOperation::kGreaterThan, one);
  const auto negative = BinaryExpressionExp(i, BinaryOperation::kLessThan, one);
  const auto mixed = FunctionCallExp("iferror", {sum, half});
  CheckBuiltinStage(schema, input, mixed, all, {});
  CheckBuiltinStage(schema, input, FunctionCallExp("iferror", {quotient, i}),
                    all, {});
  CheckBuiltinStage(schema, input,
                    FunctionCallExp("if", {positive, negative_zero, sum}), all,
                    {});
  CheckBuiltinStage(schema, input, FunctionCallExp("ifnull", {i, half}), all,
                    {});
  CheckBuiltinStage(schema, input, FunctionCallExp("coalesce", {i, mixed, one}),
                    all, {});
  CheckBuiltinStage(schema, input,
                    CaseExpressionExp({{positive, half}, {negative, sum}}, one),
                    all, {});
  CheckBuiltinStage(schema, input, FunctionCallExp("if", {positive, sum, half}),
                    {2, 3, 1}, {0});
  EXPECT_FALSE(LambProjectionStage::Match(
      0, FunctionCallExp("ifnull", {positive, half}), schema));
  Column flag("i", ValueType::kInt64);
  flag.SetBool(true);
  EXPECT_FALSE(LambProjectionStage::Match(
      0, FunctionCallExp("ifnull", {i, half}), Schema("t", {flag})));
}

TEST(HighProgramTest, UnaryFilterSkipsInvalidBoolOnlyOnDecisiveLanes) {
  if (!StageEvalEnabled() || JitDefaultThresholdRows() > 1000000) GTEST_SKIP();
  const ScopedEnvVar sync_jit("TINYLAMB_JIT_SYNC", "1");
  const Schema schema("t", {Column("v", ValueType::kInt64)});
  const auto v = ColumnValueExp("t.v");
  const auto skip = BinaryExpressionExp(v, BinaryOperation::kEquals,
                                        ConstantValueExp(Value(2)));
  const auto predicate = UnaryExpressionExp(
      BinaryExpressionExp(skip, BinaryOperation::kOr,
                          UnaryExpressionExp(v, UnaryOperation::kNot)),
      UnaryOperation::kNot);
  LambProjectionStage::Bound bound{};
  const auto filter =
      LambFilterStage::Match(predicate, schema, &bound.literals);
  ASSERT_TRUE(filter);
  ASSERT_TRUE(filter->predicate->program.HasShortCircuit());
  FilterOp op(predicate, schema, filter, FilterOp::Estimate{{2, 3}, 8, 1});
  DataChunk input(schema);
  for (const auto& value : {Value(), Value(0), Value(1), Value(2), Value(-1)})
    input.Append(Row({value}));
  bound.stage = *filter->predicate;
  input.SetSelection(std::array<uint32_t, 5>{3, 2, 0, 1, 2});
  bool attempted = false;

  ASSIGN_OR_ASSERT_FAIL(ColumnVector, flags,
                        TestEvalBound(bound, input, schema, &attempted));

  EXPECT_FALSE(attempted);
  for (size_t i = 0; i < input.Size(); ++i) {
    ASSIGN_OR_ASSERT_FAIL(Value, expected,
                          predicate->TryEvaluate(input.RowAt(i), schema));
    EXPECT_EQ(flags.ValueAt(i), expected);
  }

  std::vector<uint32_t> selected;
  for (size_t i = 0; i <= JitDefaultThresholdRows() / 5; ++i)
    selected.insert(selected.end(), {3, 2, 0, 1, 2});
  input.SetSelection(selected);
  bool exhausted = false, handled = false;

  ASSERT_SUCCESS(
      ProcessInPlaceSelectionChunk(op, nullptr, &input, &exhausted, &handled));

  ASSERT_TRUE(handled);
  ASSERT_EQ(input.Size(), selected.size() / 5 * 2);
  for (size_t i = 0; i < input.Size(); ++i) EXPECT_EQ(input.MapRowIndex(i), 2U);
  EXPECT_EQ(op.DirectJitBatches(), JitInt64Kernels::Available() ? 1U : 0U);

  input.SetSelection(std::array<uint32_t, 3>{2, 4, 3});
  const auto ast = predicate->TryEvaluate(input.RowAt(1), schema);
  ASSERT_FALSE(ast.HasValue());
  const auto status =
      ProcessInPlaceSelectionChunk(op, nullptr, &input, &exhausted, &handled);

  EXPECT_EQ(status, ast.GetStatus());
  EXPECT_FALSE(handled);
  ASSERT_EQ(input.Size(), 3U);
  EXPECT_EQ(input.MapRowIndex(1), 4U);
}

TEST(HighProgramTest, NumericBranchesEvaluateOnlySelectedArms) {
  using enum BinaryOperation;
  const Schema schema(
      "t", {Column("x", ValueType::kInt64), Column("n", ValueType::kInt64),
            Column("d", ValueType::kInt64)});
  const auto x = ColumnValueExp("t.x"), n = ColumnValueExp("t.n");
  auto zero = ConstantValueExp(Value(0));
  auto positive = BinaryExpressionExp(x, kGreaterThan, zero);
  auto negative = BinaryExpressionExp(x, kLessThan, zero);
  auto increment = BinaryExpressionExp(n, kAdd, ConstantValueExp(Value(1)));
  auto quotient = BinaryExpressionExp(ConstantValueExp(Value(8)), kDivide,
                                      ColumnValueExp("t.d"));
  auto pick =
      CaseExpressionExp({{positive, increment}, {negative, n}}, nullptr);
  DataChunk input(schema);
  input.Append(Row({Value(-1), Value(INT64_MAX), Value(0)}));
  input.Append(Row({Value(1), Value(1), Value(2)}));
  input.Append(Row({Value(), Value(1), Value(0)}));
  input.Append(Row({Value(0), Value(), Value(0)}));
  input.Append(Row({Value(1), Value(INT64_MAX), Value(0)}));
  input.Append(Row({Value(), Value(INT64_MAX), Value(0)}));

  auto check = [&](const Expression& expr, uint32_t error_row) {
    LambProjectionStage::Bound bound{};
    auto item = LambProjectionStage::Match(0, expr, schema, &bound.literals);
    ASSERT_TRUE(item);
    ASSERT_TRUE(item->program.Valid());
    ASSERT_TRUE(item->program.HasShortCircuit());
    bound.stage = *item;
    for (bool jit : {false, true}) {
      if (jit) {
        if (!JitInt64Kernels::Available()) break;
        bound.kernel = JitInt64Kernels::CompileStage(item->program);
        ASSERT_TRUE(bound.kernel);
      }
      SCOPED_TRACE(jit ? "LLVM" : "C++");
      // Reuse a lane's scratch after both true and NULL conditions. Row
      // zero suppresses an overflowing increment and a division by zero.
      input.SetSelection(std::array<uint32_t, 6>{1, 2, 0, 3, 1, 0});
      bool attempted = false;
      ASSIGN_OR_ASSERT_FAIL(ColumnVector, values,
                            TestEvalBound(bound, input, schema, &attempted));

      EXPECT_EQ(attempted, jit);
      for (size_t i = 0; i < input.Size(); ++i) {
        ASSIGN_OR_ASSERT_FAIL(Value, expected,
                              expr->TryEvaluate(input.RowAt(i), schema));
        if (expected.IsNull())
          EXPECT_TRUE(values.ValueAt(i).IsNull()) << i;
        else
          EXPECT_EQ(values.ValueAt(i), expected) << i;
      }

      input.SetSelection(std::array<uint32_t, 3>{0, error_row, 1});
      const auto ast = expr->TryEvaluate(input.RowAt(1), schema);
      ASSERT_FALSE(ast.GetStatus().ok());
      EXPECT_EQ(
          TestEvalBound(bound, input, schema, &attempted).GetStatus().GetCode(),
          ast.GetStatus().GetCode());
      EXPECT_EQ(attempted, jit);
    }
  };
  check(
      FunctionCallExp("if", {positive, quotient, ConstantValueExp(Value(2.0))}),
      4);
  check(pick, 4);
  check(FunctionCallExp("ifnull", {pick, increment}), 5);
  check(FunctionCallExp("coalesce", {pick, x, increment}), 5);
}

TEST(HighProgramTest, SelectionEvaluatesBothScalarOperandsInLogicalOrder) {
  if (!StageEvalEnabled() || JitDefaultThresholdRows() > 1000000) GTEST_SKIP();
  const ScopedEnvVar sync_jit("TINYLAMB_JIT_SYNC", "1");
  const Schema schema(
      "t", {Column("a", ValueType::kInt64), Column("b", ValueType::kInt64)});
  auto make = [](int c) {
    return BinaryExpressionExp(
        BinaryExpressionExp(ColumnValueExp("t.a"), BinaryOperation::kAdd,
                            ConstantValueExp(Value(c))),
        BinaryOperation::kLessThan,
        BinaryExpressionExp(ColumnValueExp("t.b"), BinaryOperation::kMultiply,
                            ConstantValueExp(Value(2))));
  };
  auto stage = LambFilterStage::Match(make(100), schema);
  ASSERT_TRUE(stage);
  ASSERT_EQ(stage->predicate->inputs, (std::vector<size_t>{0, 1}));
  FilterOp op(make(2), schema, stage, FilterOp::Estimate{{7, 3}, 10, 5});
  DataChunk input(schema), output;
  input.Append(Row({Value(INT64_MAX), Value()}));
  input.Append(Row({Value(4), Value(2)}));
  input.Append(Row({Value(1), Value(3)}));
  input.Append(Row({Value(), Value(7)}));
  input.Append(Row({Value(-3), Value(0)}));
  std::vector<uint32_t> rows;
  for (size_t i = 0; i <= JitDefaultThresholdRows() / 5; ++i)
    rows.insert(rows.end(), {2, 3, 1, 4, 2});
  input.SetSelection(rows);
  bool exhausted = false, handled = false;

  ASSERT_SUCCESS(TestProcessChunk(op, nullptr, input, &output, &exhausted));
  ASSERT_SUCCESS(
      ProcessInPlaceSelectionChunk(op, nullptr, &input, &exhausted, &handled));

  ASSERT_TRUE(handled);
  ASSERT_EQ(input.Size(), rows.size() / 5 * 3);
  ASSERT_EQ(output.Size(), input.Size());
  for (size_t i = 0; i < input.Size(); ++i) {
    EXPECT_EQ(input.MapRowIndex(i), i % 3 == 1 ? 4U : 2U);
    EXPECT_EQ(output.RowAt(i)[0], input.RowAt(i)[0]);
  }
  EXPECT_EQ(op.DirectJitBatches(), JitInt64Kernels::Available() ? 2U : 0U);
  const auto prior = op.ObservedRows();
  ASSERT_TRUE(prior);
  input.SetSelection(std::array<uint32_t, 2>{2, 0});
  const auto status =
      ProcessInPlaceSelectionChunk(op, nullptr, &input, &exhausted, &handled);
  EXPECT_FALSE(status.ok());
  EXPECT_FALSE(handled);
  EXPECT_EQ(input.Size(), 2U);
  EXPECT_EQ(input.MapRowIndex(1), 0U);
  EXPECT_EQ(op.ObservedRows()->input, prior->input);
}

TEST(HighProgramTest,
     MixedFilterReplaysTolerantlyBeforeCommittingSelectedRows) {
  using enum BinaryOperation;
  const Schema schema(
      "t", {Column("x", ValueType::kInt64), Column("s", ValueType::kVarChar)});
  const auto positive =
      BinaryExpressionExp(BinaryExpressionExp(ConstantValueExp(Value(12)),
                                              kDivide, ColumnValueExp("t.x")),
                          kGreaterThan, ConstantValueExp(Value(0)));
  for (auto op : {kLike, kEquals}) {
    for (bool collated : {false, true}) {
      SCOPED_TRACE(static_cast<int>(op));
      SCOPED_TRACE(collated);
      const auto keep = BinaryExpressionExp(
          ColumnValueExp("t.s"), op,
          ConstantValueExp(Value("keep").WithCollation(collated ? 2 : 0)));
      const auto predicate = BinaryExpressionExp(positive, kAnd, keep);
      auto stage = LambFilterStage::Match(predicate, schema);
      ASSERT_EQ(stage.has_value(), !collated);
      FilterOp root(predicate, schema, std::move(stage),
                    FilterOp::Estimate{{1, 7}, 100, 50});
      auto worker = root.CloneForWorker();
      DataChunk input(schema), output;
      input.Append(Row({Value(0), Value("drop")}));
      input.Append(Row({Value(-1), Value("keep")}));
      input.Append(Row({Value(2), Value("keep")}), RowPosition(8, 2));
      input.Append(Row({Value(0), Value()}));
      input.Append(Row({Value(0), Value("keep")}));
      input.Append(Row({Value(4), Value("keep")}), RowPosition(8, 5));
      // A rejecting sibling suppresses division by zero on rows 0 and 3.
      input.SetSelection(std::array<uint32_t, 7>{5, 1, 2, 0, 5, 3, 2});
      bool handled = false, exhausted = false;

      ASSERT_SUCCESS(
          TestProcessChunk(root, nullptr, input, &output, &exhausted));
      ASSERT_SUCCESS(ProcessInPlaceSelectionChunk(*worker, nullptr, &input,
                                                  &exhausted, &handled));

      ASSERT_TRUE(handled);
      ASSERT_EQ(input.Size(), 4U);
      ASSERT_EQ(output.Size(), input.Size());
      for (size_t i = 0; i < input.Size(); ++i) {
        EXPECT_EQ(input.MapRowIndex(i), i % 2 ? 2U : 5U);
        EXPECT_EQ(output.RowAt(i), input.RowAt(i));
        EXPECT_EQ(output.PositionAt(i), input.PositionAt(i));
      }
      input.SetSelection(std::array<uint32_t, 3>{2, 4, 0});
      const auto error = positive->TryEvaluate(input.RowAt(1), schema);
      ASSERT_FALSE(error.HasValue());
      EXPECT_EQ(ProcessInPlaceSelectionChunk(*worker, nullptr, &input,
                                             &exhausted, &handled),
                error.GetStatus());
      EXPECT_FALSE(handled);
      ASSERT_EQ(input.Size(), 3U);
      EXPECT_EQ(input.MapRowIndex(1), 4U);
      EXPECT_EQ(TestProcessChunk(root, nullptr, input, &output, &exhausted),
                error.GetStatus());
      EXPECT_TRUE(output.Empty());
      const auto observed = root.ObservedRows();
      ASSERT_TRUE(observed);
      EXPECT_EQ(observed->input, 14U);
      EXPECT_EQ(observed->output, 8U);
      std::ostringstream explain;
      root.DumpExplain(explain, 0);
      EXPECT_NE(explain.str().find(
                    "SelectionStats rows_evaluated=14 rows_selected=8"),
                std::string::npos);
    }
  }
}

TEST(HighProgramTest, SelectedFilterTracksLogicalRowsAndKeepsPhysicalIds) {
  if (!StageEvalEnabled()) GTEST_SKIP();
  const ScopedEnvVar sync_jit("TINYLAMB_JIT_SYNC", "1");
  const Schema schema("t", {Column("k", ValueType::kInt64)});
  const auto predicate =
      BinaryExpressionExp(ColumnValueExp("t.k"), BinaryOperation::kLessThan,
                          ConstantValueExp(Value(42)));
  FilterOp filter(predicate, schema, LambFilterStage::Match(predicate, schema),
                  FilterOp::Estimate{{2, 7}, 100, 0});
  PipelineContext ctx(nullptr, QueryMemoryGrant{});
  if (JitDefaultThresholdRows() > 1000000) GTEST_SKIP();
  const size_t repeats = JitDefaultThresholdRows() / 5 + 1;
  DataChunk input(schema);
  input.Append(Row({Value(9)}));
  input.Append(Row({Value()}));
  input.Append(Row({Value(3)}));
  input.Append(Row({Value(77)}));
  std::vector<uint32_t> rows;
  for (size_t i = 0; i < repeats; ++i) rows.insert(rows.end(), {2, 1, 0, 3, 2});
  input.SetSelection(rows);
  bool exhausted = false, handled = false;

  ASSERT_SUCCESS(
      ProcessInPlaceSelectionChunk(filter, &ctx, &input, &exhausted, &handled));

  ASSERT_TRUE(handled);
  ASSERT_EQ(input.Size(), 3 * repeats);
  for (size_t i = 0; i < input.Size(); ++i)
    EXPECT_EQ(input.MapRowIndex(i), i % 3 == 1 ? 0U : 2U);
  EXPECT_EQ(ctx.lamb_select_jit_batches.load(),
            JitInt64Kernels::Available() ? 1U : 0U);
  const auto observed = filter.ObservedRows();
  ASSERT_TRUE(observed);
  EXPECT_EQ(observed->input, rows.size());
  EXPECT_EQ(observed->output, input.Size());
}

TEST(HighProgramTest, FilterObservationDistinguishesZeroOutputFromMissingData) {
  const Schema schema("t", {Column("k", ValueType::kInt64)});
  FilterOp op(ConstantValueExp(Value(false)), schema, std::nullopt,
              FilterOp::Estimate{{1, 3}, std::nullopt, 0});
  PipelineContext ctx(nullptr, QueryMemoryGrant{});
  DataChunk input(schema), output;
  bool exhausted = false;
  ASSERT_SUCCESS(TestProcessChunk(op, &ctx, input, &output, &exhausted));
  EXPECT_FALSE(op.ObservedRows());

  input.Append(Row({Value(42)}));
  ASSERT_SUCCESS(TestProcessChunk(op, &ctx, input, &output, &exhausted));
  ASSERT_TRUE(output.Empty());
  const auto facts = op.ObservedRows();
  ASSERT_TRUE(facts);
  EXPECT_EQ(facts->input, 1U);
  EXPECT_EQ(facts->output, 0U);
  EXPECT_FALSE(facts->estimate.input);
  std::ostringstream dump;
  op.DumpExplain(dump, 0);
  EXPECT_EQ(dump.str().find("estimated_input_rows="), std::string::npos);
  EXPECT_NE(dump.str().find("estimated_output_rows=0"), std::string::npos);
  op.OnInputDrained();
  std::ostringstream complete;
  op.DumpExplain(complete, 0);
  EXPECT_EQ(complete.str().find("input_rows_delta="), std::string::npos);
  EXPECT_NE(complete.str().find("output_rows_delta=0"), std::string::npos);
}

TEST(HighProgramTest, FilterObservationRequiresActualEofAfterWorkersFinish) {
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create("observed_" + RandomString()));
  const ScopeExit cleanup([&] { db->DeleteAll(); });
  auto tx = db->BeginReadOnlyContext();
  const Schema schema("t", {Column("k", ValueType::kInt64)});
  auto input = std::make_shared<ValuesPlan>(
      schema,
      std::vector<Row>{Row({Value(3)}), Row({Value(1)}), Row({Value(2)})});
  Plan selected = std::make_shared<SelectionPlan>(
      input,
      BinaryExpressionExp(ColumnValueExp("t.k"), BinaryOperation::kGreaterThan,
                          ConstantValueExp(Value(0))),
      input->GetStats());
  Plan sorted = std::make_shared<SortPlan>(
      selected, std::vector<SortKey>{{.expression = ColumnValueExp("t.k"),
                                      .ascending = true,
                                      .nulls_first = false}});

  for (bool blocking : {false, true}) {
    PipelineLoweringOptions opts;
    opts.capture_explain = true;
    if (!blocking) opts.post_limit = 1;
    ASSIGN_OR_ASSERT_FAIL(
        PipelineGraph, graph,
        PipelineLowering::Lower(blocking ? sorted : selected, tx, opts));
    ASSERT_FALSE(graph.stages.empty());
    ASSERT_FALSE(graph.stages.front().operators.empty());
    const auto filter = std::dynamic_pointer_cast<FilterOp>(
        graph.stages.front().operators.front());
    ASSERT_TRUE(filter);
    PipelineExecutor exec(&tx, std::move(graph));
    DataChunk batch;
    size_t total = 0;
    while (exec.NextBatch(&batch, 1)) total += batch.Size();
    ASSERT_SUCCESS(exec.GetStatus());
    EXPECT_EQ(total, blocking ? 3U : 1U);
    const auto facts = filter->ObservedRows();
    ASSERT_TRUE(facts);
    EXPECT_EQ(facts->complete, blocking);
    std::ostringstream dump;
    exec.Dump(dump, 0);
    EXPECT_NE(dump.str().find(blocking ? "observation=complete"
                                       : "observation=partial"),
              std::string::npos);
  }
}

TEST(HighProgramTest, ProjectionBindsPhysicalSlotsWithoutAnAttachedStage) {
  const ScopedEnvVar sync_jit("TINYLAMB_JIT_SYNC", "1");
  const ScopedEnvVar eager_jit("TINYLAMB_JIT_THRESHOLD_ROWS", "1");
  const Schema schema("t", {Column("k", ValueType::kInt64)});
  const auto expr = BinaryExpressionExp(
      ColumnValueExp("t.k"), BinaryOperation::kAdd, ConstantValueExp(Value(1)));
  ProjectOp op({{"n", expr}}, schema);
  PipelineContext ctx(nullptr, QueryMemoryGrant{});
  DataChunk input(schema), output;
  bool exhausted = false;
  input.Append(Row({Value(INT64_MAX)}));
  input.Append(Row({Value(9)}));
  input.Append(Row({Value()}));
  input.SetSelection(std::array<uint32_t, 3>{1, 2, 1});

  ASSERT_SUCCESS(TestProcessChunk(op, &ctx, input, &output, &exhausted));

  ASSERT_EQ(output.Size(), 3U);
  EXPECT_EQ(output.RowAt(0)[0], Value(10));
  EXPECT_TRUE(output.RowAt(1)[0].IsNull());
  EXPECT_EQ(output.RowAt(2)[0], Value(10));
  EXPECT_EQ(ctx.lamb_project_jit_batches.load(),
            StageEvalEnabled() && JitInt64Kernels::Available() ? 1U : 0U);
}

TEST(HighProgramTest, ProjectionRebindsSelectionAndBuffersAfterGuardFailure) {
  const ScopedEnvVar sync_jit("TINYLAMB_JIT_SYNC", "1");
  const ScopedEnvVar eager_jit("TINYLAMB_JIT_THRESHOLD_ROWS", "1");
  const Schema schema("t", {Column("k", ValueType::kInt64)});
  const auto expr = BinaryExpressionExp(
      ColumnValueExp("t.k"), BinaryOperation::kAdd, ConstantValueExp(Value(1)));
  auto stage = std::make_shared<LambProjectionStage>();
  auto item = LambProjectionStage::Match(0, expr, schema);
  ASSERT_TRUE(item);
  stage->items.push_back(*item);
  ProjectOp op({{"n", expr}}, schema, stage);
  PipelineContext ctx(nullptr, QueryMemoryGrant{});
  DataChunk in(schema), out;
  bool exhausted = false;
  const bool jit = StageEvalEnabled() && JitInt64Kernels::Available();
  in.Append(Row({Value(4)}));
  in.Append(Row({Value(9)}));
  in.SetSelection(std::array<uint32_t, 3>{1, 0, 1});

  ASSERT_SUCCESS(TestProcessChunk(op, &ctx, in, &out, &exhausted));
  ASSERT_EQ(out.Size(), 3U);
  EXPECT_EQ(out.RowAt(0)[0], Value(10));
  EXPECT_EQ(out.RowAt(1)[0], Value(5));
  EXPECT_EQ(out.RowAt(2)[0], Value(10));

  in.SetSelection(std::array<uint32_t, 1>{0});
  ASSERT_SUCCESS(TestProcessChunk(op, &ctx, in, &out, &exhausted));
  ASSERT_EQ(out.Size(), 1U);
  EXPECT_EQ(out.RowAt(0)[0], Value(5));
  EXPECT_EQ(ctx.lamb_project_jit_batches.load(), jit ? 2U : 0U);

  // C3 encoded-domain LambLoop now compiles kConst inputs directly.
  in.ColumnAt(0).SetConstant(Value(21), 2);
  ASSERT_SUCCESS(TestProcessChunk(op, &ctx, in, &out, &exhausted));
  ASSERT_EQ(out.Size(), 1U);
  EXPECT_EQ(out.RowAt(0)[0], Value(22));
  EXPECT_EQ(ctx.lamb_project_jit_batches.load(), jit ? 3U : 0U);
  EXPECT_EQ(ctx.lamb_encoded_jit_batches.load(), jit ? 1U : 0U);

  // Oversized batch (> kDefaultVectorSize) trips the JIT vector-width guard
  // and falls back cleanly without advancing lamb_project_jit_batches.
  DataChunk big(schema);
  for (size_t i = 0; i < kDefaultVectorSize + 1U; ++i) {
    big.Append(Row({Value(static_cast<int64_t>(i))}));
  }
  ASSERT_SUCCESS(TestProcessChunk(op, &ctx, big, &out, &exhausted));
  ASSERT_EQ(out.Size(), kDefaultVectorSize + 1U);
  EXPECT_EQ(out.RowAt(0)[0], Value(1));
  EXPECT_EQ(out.RowAt(kDefaultVectorSize)[0],
            Value(static_cast<int64_t>(kDefaultVectorSize + 1U)));
  EXPECT_EQ(ctx.lamb_project_jit_batches.load(), jit ? 3U : 0U);

  in = DataChunk(schema);
  in.Append(Row({Value()}));
  in.Append(Row({Value(-7)}));
  in.SetSelection(std::array<uint32_t, 2>{0, 1});
  ASSERT_SUCCESS(TestProcessChunk(op, &ctx, in, &out, &exhausted));
  ASSERT_EQ(out.Size(), 2U);
  EXPECT_TRUE(out.RowAt(0)[0].IsNull());
  EXPECT_EQ(out.RowAt(1)[0], Value(-6));
  EXPECT_EQ(ctx.lamb_project_jit_batches.load(), jit ? 4U : 0U);
}

TEST(HighProgramTest, DirectProjectionFromLambChecksOverflowBeforeCommit) {
  const ScopedEnvVar sync_jit("TINYLAMB_JIT_SYNC", "1");
  const ScopedEnvVar eager_jit("TINYLAMB_JIT_THRESHOLD_ROWS", "1");
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create("project_" + RandomString()));
  const ScopeExit cleanup([&] { db->DeleteAll(); });
  auto tx = db->BeginReadOnlyContext();
  const Schema schema("t", {Column("k", ValueType::kInt64)});
  const std::vector<NamedExpression> columns{
      {"sum", BinaryExpressionExp(ColumnValueExp("t.k"), BinaryOperation::kAdd,
                                  ConstantValueExp(Value(5)))},
      {"product",
       BinaryExpressionExp(ColumnValueExp("t.k"), BinaryOperation::kMultiply,
                           ConstantValueExp(Value(-2)))}};
  Plan plan = std::make_shared<ProjectionPlan>(
      std::make_shared<ValuesPlan>(
          schema, std::vector<Row>{Row({Value(3)}), Row({Value(-1)})}),
      columns);
  std::optional<HighQuery> retained;
  ASSIGN_OR_ASSERT_FAIL(PipelineGraph, graph,
                        PipelineLowering::Lower(plan, tx, {}, &retained));
  ASSERT_TRUE(retained);
  const auto view = retained->program.Instructions();
  const auto stage = view.back().ProjectionStage();
  ASSERT_TRUE(stage);
  ASSERT_EQ(stage->OutputCount(), 2U);
  EXPECT_EQ(view.back().ResultType(1), LambType::kVec);
  EXPECT_EQ(view.back().ResultType(2), LambType::kVec);
  EXPECT_FALSE(view.back().ResultType(3));
  HighProgram::Tail broken(view.begin(), view.end());
  // A self-consistent set of masks can still drop a kernel operand.
  auto& edge = broken.back().inputs.front();
  ASSERT_EQ(edge.required[0], 1U);
  edge.required[0] = broken[edge.producer].live[0] = 0;
  EXPECT_FALSE(VerifyLamb(broken, retained->program.Output()).ok());
  edge.required[0] = broken[edge.producer].live[0] = 1;
  ASSERT_SUCCESS(VerifyLamb(broken, retained->program.Output()));
  auto invalid = std::make_shared<LambProjectionStage>(*stage);
  EXPECT_NE(retained->program.Explain().find("guard=flat_i64"),
            std::string::npos);
  invalid->items.back().guard.format = VectorFormat::kConstant;
  broken.back().Stage()->attrs = invalid;
  EXPECT_FALSE(VerifyLamb(broken, retained->program.Output()).ok());
  invalid->items.back().guard = {};
  ASSERT_EQ(invalid->result_slots, (std::vector<size_t>{0, 1}));
  invalid->result_slots[1] = 0;
  ASSERT_TRUE(broken.back().Stage());
  broken.back().Stage()->attrs = LambStage::Project{};
  EXPECT_FALSE(VerifyLamb(broken, retained->program.Output()).ok());
  broken.back().Stage()->attrs = LambFilterStage{};
  EXPECT_FALSE(VerifyLamb(broken, retained->program.Output()).ok());
  broken.back().Stage()->attrs = invalid;
  EXPECT_FALSE(VerifyLamb(broken, retained->program.Output()).ok());
  plan.reset();
  retained.reset();

  PipelineExecutor exec(&tx, std::move(graph));
  DataChunk batch;
  ASSERT_TRUE(exec.NextBatch(&batch));
  ASSERT_EQ(batch.Size(), 2U);
  EXPECT_EQ(batch.RowAt(0)[0], Value(8));
  EXPECT_EQ(batch.RowAt(0)[1], Value(-6));
  EXPECT_EQ(batch.RowAt(1)[0], Value(4));
  EXPECT_EQ(batch.RowAt(1)[1], Value(2));
  EXPECT_FALSE(exec.NextBatch(&batch));
  ASSERT_SUCCESS(exec.GetStatus());
  const bool jit = JitInt64Kernels::Available() && StageEvalEnabled();
  // Dense 2-row ValuesPlan executes in Tier C0 (<64-row SIMD cutoff).
  EXPECT_EQ(exec.Metrics().lamb_project_jit_batches, 0U);

  ProjectOp op(columns, schema, stage);
  PipelineContext ctx(nullptr, QueryMemoryGrant{}, 1);
  bool exhausted = false;
  DataChunk input(schema);
  input.Append(Row({Value(1)}));
  input.Append(Row({Value()}));
  input.SetSelection(std::array<uint32_t, 2>{0, 1});
  ASSERT_SUCCESS(TestProcessChunk(op, &ctx, input, &batch, &exhausted));
  EXPECT_TRUE(batch.RowAt(1)[0].IsNull());
  EXPECT_TRUE(batch.RowAt(1)[1].IsNull());
  DataChunk selected(schema);
  selected.Append(Row({Value(INT64_MAX)}));
  selected.Append(Row({Value(7)}));
  selected.SetSelection(std::array<uint32_t, 1>{1});
  ASSERT_SUCCESS(TestProcessChunk(op, &ctx, selected, &batch, &exhausted));
  ASSERT_EQ(batch.Size(), 1U);
  EXPECT_EQ(batch.RowAt(0)[0], Value(12));
  EXPECT_EQ(batch.RowAt(0)[1], Value(-14));
  EXPECT_EQ(ctx.lamb_project_jit_batches.load(), jit ? 2U : 0U);
  input.SetSelection(std::array<uint32_t, 4>{1, 0, 0, 1});
  bool handled = false;
  ASSERT_SUCCESS(
      ProcessInPlaceSelectionChunk(op, &ctx, &input, &exhausted, &handled));
  if (StageEvalEnabled()) {
    ASSERT_TRUE(handled);
    ASSERT_EQ(input.Size(), 4U);
    EXPECT_TRUE(input.RowAt(0)[0].IsNull());
    EXPECT_EQ(input.RowAt(1)[0], Value(6));
    EXPECT_EQ(input.RowAt(2)[1], Value(-2));
    EXPECT_TRUE(input.RowAt(3)[1].IsNull());
  }
  EXPECT_EQ(ctx.lamb_project_jit_batches.load(), jit ? 3U : 0U);
  for (int64_t value : {INT64_MAX, INT64_MIN}) {
    DataChunk overflow(schema);
    overflow.Append(Row({Value(1)}));
    overflow.Append(Row({Value(value)}));
    overflow.SetSelection(std::array<uint32_t, 2>{0, 1});
    EXPECT_NE(TestProcessChunk(op, &ctx, overflow, &batch, &exhausted),
              Status::kSuccess);
    EXPECT_TRUE(batch.Empty());
  }
  // Both rejected batches count once each, including the checked failure.
  // Replaying the outputs in C++ must not launch any further kernels.
  EXPECT_EQ(ctx.lamb_project_jit_batches.load(), jit ? 5U : 0U);
}

TEST(HighProgramTest,
     StandaloneProjectionSharesOneAttemptAndReplaysInColumnOrder) {
  const ScopedEnvVar sync_jit("TINYLAMB_JIT_SYNC", "1");
  const ScopedEnvVar eager_jit("TINYLAMB_JIT_THRESHOLD_ROWS", "1");
  const Schema schema(
      "t", {Column("n", ValueType::kInt64), Column("d", ValueType::kInt64),
            Column("s", ValueType::kVarChar)});
  const auto inc = BinaryExpressionExp(
      ColumnValueExp("t.n"), BinaryOperation::kAdd, ConstantValueExp(Value(1)));
  const auto ratio =
      BinaryExpressionExp(ConstantValueExp(Value(9)), BinaryOperation::kDivide,
                          ColumnValueExp("t.d"));
  const std::vector<NamedExpression> columns{
      {"name", ColumnValueExp("t.s")},
      {"inc", inc},
      {"original", ColumnValueExp("t.n")},
      {"ratio", ratio},
      {"copy", ColumnValueExp("t.s")}};
  auto high = ImportHigh(std::make_shared<ProjectionPlan>(
      std::make_shared<ValuesPlan>(
          schema, std::vector<Row>{Row({Value(3), Value(2), Value("a")})}),
      columns));
  ASSERT_SUCCESS(high.GetStatus());
  const auto stage = high.Instructions().back().ProjectionStage();
  ASSERT_TRUE(stage && !stage->HasFusedFilter());
  ASSERT_EQ(stage->OutputCount(), 2U);
  DataChunk input(schema), out;
  const Value text("a long string beyond inline storage");
  input.Append(Row({Value(INT64_MAX), Value(1), Value("overflow")}));
  input.Append(Row({Value(3), Value(2), text}));
  input.Append(Row({Value(), Value(3), Value()}));
  input.Append(Row({Value(7), Value(), Value("xyz")}));
  input.Append(Row({Value(5), Value(0), Value("zero")}));
  input.SetPositionAt(1, RowPosition{14, 8});
  input.SetPositionAt(2, RowPosition{23, 6});
  input.SetPositionAt(3, RowPosition{32, 4});
  QueryMemoryCoordinator coord(nullptr);
  bool exhausted = false;
  for (size_t budget : {1U, 1U << 20}) {
    SCOPED_TRACE(budget);
    ProjectOp op(columns, schema, stage);
    ASSIGN_OR_ASSERT_FAIL(QueryMemoryGrant, grant, coord.AcquireGrant(budget));
    PipelineContext ctx(nullptr, std::move(grant), 1);
    OocQueryMetrics metrics;
    OocQueryScope scope(&metrics, &ctx.grant);
    const bool jit =
        budget > 1 && StageEvalEnabled() && JitInt64Kernels::Available();
    input.SetSelection(std::array<uint32_t, 6>{3, 1, 2, 1, 3, 2});

    ASSERT_SUCCESS(TestProcessChunk(op, &ctx, input, &out, &exhausted));

    EXPECT_EQ(ctx.lamb_project_jit_batches.load(), jit ? 1U : 0U);
    EXPECT_EQ(ctx.grant.UsedBytes(), 0U);
    if (jit) EXPECT_GT(metrics.op_peak_bytes.load(), 0U);
    ASSERT_EQ(out.Size(), input.Size());
    for (size_t i = 0; i < input.Size(); ++i) {
      EXPECT_EQ(out.PositionAt(i), input.PositionAt(i));
      const auto row = input.RowAt(i);
      ASSIGN_OR_ASSERT_FAIL(Value, n, inc->TryEvaluate(row, schema));
      ASSIGN_OR_ASSERT_FAIL(Value, d, ratio->TryEvaluate(row, schema));
      EXPECT_EQ(out.RowAt(i), Row({row[2], n, row[0], d, row[2]}));
    }

    // The second expression fails on the first logical row. Column-wise
    // replay must still report the earlier expression's overflow. With
    // stage evaluation disabled the existing AST evaluator works row by row.
    input.SetSelection(std::array<uint32_t, 3>{4, 1, 0});
    const auto expected = StageEvalEnabled()
                              ? inc->TryEvaluate(input.RowAt(2), schema)
                              : ratio->TryEvaluate(input.RowAt(0), schema);
    ASSERT_FALSE(expected.HasValue());
    const auto status = TestProcessChunk(op, &ctx, input, &out, &exhausted);

    EXPECT_EQ(status.GetCode(), expected.GetStatus().GetCode());
    EXPECT_EQ(status.GetMessage(), expected.GetStatus().GetMessage());
    EXPECT_TRUE(out.Empty());
    EXPECT_EQ(ctx.lamb_project_jit_batches.load(), jit ? 2U : 0U);
    EXPECT_EQ(ctx.grant.UsedBytes(), 0U);
  }
}

TEST(HighProgramTest, ScalarStageKeepsOperandOrderAndReplaysLiveErrors) {
  const Schema schema(
      "t", {Column("x", ValueType::kInt64), Column("y", ValueType::kInt64)});
  const auto expr = BinaryExpressionExp(
      BinaryExpressionExp(ColumnValueExp("t.x"), BinaryOperation::kAdd,
                          ConstantValueExp(Value(1))),
      BinaryOperation::kSubtract, ColumnValueExp("t.y"));
  auto high = ImportHigh(std::make_shared<ProjectionPlan>(
      std::make_shared<ValuesPlan>(schema,
                                   std::vector<Row>{Row({Value(1), Value(2)})}),
      std::vector<NamedExpression>{{"v", expr}}));
  ASSERT_SUCCESS(high.GetStatus());
  const auto view = high.Instructions();
  auto stage = view.back().ProjectionStage();
  ASSERT_TRUE(stage);
  ASSERT_EQ(stage->items.size(), 1U);
  EXPECT_EQ(stage->items.front().inputs, (std::vector<size_t>{0, 1}));
  HighProgram::Tail broken(view.begin(), view.end());
  auto invalid = std::make_shared<LambProjectionStage>(*stage);
  broken.back().Stage()->attrs = invalid;
  auto& item = invalid->items.front();
  item.program.code.back().rhs = 4;
  EXPECT_FALSE(VerifyLamb(broken, high.Output()).ok());
  item = stage->items.front();
  std::swap(item.inputs[0], item.inputs[1]);
  EXPECT_FALSE(VerifyLamb(broken, high.Output()).ok());

  ProjectOp op({{"v", expr}}, schema, stage);
  DataChunk input(schema), out;
  input.Append(Row({Value(INT64_MAX), Value()}));
  input.Append(Row({Value(2), Value(7)}));
  input.Append(Row({Value(3), Value()}));
  input.SetSelection(std::array<uint32_t, 3>{1, 2, 1});
  bool exhausted = false;
  ASSERT_SUCCESS(TestProcessChunk(op, nullptr, input, &out, &exhausted));
  ASSERT_EQ(out.Size(), 3U);
  EXPECT_EQ(out.RowAt(0)[0], Value(-4));
  EXPECT_TRUE(out.RowAt(1)[0].IsNull());
  EXPECT_EQ(out.RowAt(2)[0], Value(-4));

  input.SetSelection(std::array<uint32_t, 2>{1, 0});
  const auto expected = expr->TryEvaluate(input.RowAt(1), schema);
  ASSERT_FALSE(expected.HasValue());
  EXPECT_EQ(TestProcessChunk(op, nullptr, input, &out, &exhausted).GetCode(),
            expected.GetStatus().GetCode());
  EXPECT_TRUE(out.Empty());
}

TEST(HighProgramTest, CheckedMultiplyAddPreservesIntermediateOverflow) {
  const ScopedEnvVar sync_jit("TINYLAMB_JIT_SYNC", "1");
  const ScopedEnvVar eager_jit("TINYLAMB_JIT_THRESHOLD_ROWS", "1");
  const Schema schema("t", {Column("k", ValueType::kInt64)});
  auto with_literal = [](Expression input, BinaryOperation op, int64_t n) {
    return BinaryExpressionExp(std::move(input), op,
                               ConstantValueExp(Value(n)));
  };
  auto formula = [&](int64_t factor, int64_t offset) {
    return with_literal(
        with_literal(ColumnValueExp("t.k"), BinaryOperation::kMultiply, factor),
        BinaryOperation::kAdd, offset);
  };
  auto high = ImportHigh(std::make_shared<ProjectionPlan>(
      std::make_shared<ValuesPlan>(schema, std::vector<Row>{Row({Value(3)})}),
      std::vector<NamedExpression>{{"v", formula(-7, 9)}}));
  ASSERT_SUCCESS(high.GetStatus());
  auto stage = high.Instructions().back().ProjectionStage();
  ASSERT_TRUE(stage);
  ASSERT_EQ(stage->items.size(), 1U);
  const auto& code = stage->items.front().program.code;
  ASSERT_EQ(code.size(), 5U);
  EXPECT_EQ(code[2].op, BinaryOperation::kMultiply);
  EXPECT_EQ(code[4].op, BinaryOperation::kAdd);
  EXPECT_TRUE(LambProjectionStage::Match(
      0,
      with_literal(
          with_literal(ColumnValueExp("t.k"), BinaryOperation::kAdd, 3),
          BinaryOperation::kMultiply, 2),
      schema));

  // Reuse only the verified shape. Both literal slots change at binding.
  const std::vector<NamedExpression> columns{{"v", formula(2, 3)}};
  ProjectOp op(columns, schema, stage);

  PipelineContext ctx(nullptr, QueryMemoryGrant{}, 1);
  bool exhausted = false;
  DataChunk input(schema), out;
  input.Append(Row({Value(INT64_MAX)}));
  input.Append(Row({Value()}));
  input.Append(Row({Value(-4)}));
  input.SetSelection(std::array<uint32_t, 3>{2, 1, 2});

  ASSERT_SUCCESS(TestProcessChunk(op, &ctx, input, &out, &exhausted));
  ASSERT_EQ(out.Size(), 3U);
  EXPECT_EQ(out.RowAt(0)[0], Value(-5));
  EXPECT_TRUE(out.RowAt(1)[0].IsNull());
  EXPECT_EQ(out.RowAt(2)[0], Value(-5));
  for (int64_t n : {INT64_MIN / 2 - 1, INT64_MAX / 2}) {
    DataChunk failing(schema);
    failing.Append(Row({Value(2)}));
    failing.Append(Row({Value(n)}));
    failing.SetSelection(std::array<uint32_t, 2>{0, 1});
    const auto expected =
        columns.front().expression->TryEvaluate(failing.RowAt(1), schema);
    ASSERT_FALSE(expected.HasValue());
    const auto actual = TestProcessChunk(op, &ctx, failing, &out, &exhausted);
    EXPECT_EQ(actual.GetCode(), expected.GetStatus().GetCode());
    EXPECT_TRUE(out.Empty());
  }
  const bool jit = JitInt64Kernels::Available() && StageEvalEnabled();
  EXPECT_EQ(ctx.lamb_project_jit_batches.load(), jit ? 3U : 0U);
}

TEST(HighProgramTest, DirectSelectionRunsFromLambThroughPipelineExecutor) {
  const ScopedEnvVar sync_jit("TINYLAMB_JIT_SYNC", "1");
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create("direct_" + RandomString()));
  const ScopeExit cleanup([&] { db->DeleteAll(); });
  auto tx = db->BeginReadOnlyContext();
  const Schema schema("t", {Column("k", ValueType::kInt64)});
  constexpr int n = 70003;
  std::vector<Row> rows;
  rows.reserve(n);
  for (int i = 0; i < n; ++i)
    rows.emplace_back(Row({i % 11 ? Value(i) : Value()}));
  auto input = std::make_shared<ValuesPlan>(schema, std::move(rows));
  Plan plan = std::make_shared<SelectionPlan>(
      input,
      BinaryExpressionExp(ColumnValueExp("t.k"), BinaryOperation::kGreaterThan,
                          ConstantValueExp(Value(7))),
      input->GetStats());
  std::optional<HighQuery> retained;
  ASSIGN_OR_ASSERT_FAIL(PipelineGraph, graph,
                        PipelineLowering::Lower(plan, tx, {}, &retained));
  ASSERT_TRUE(retained);
  const auto view = retained->program.Instructions();
  const auto origin = view.back().origin;
  const auto estimate = retained->program.Cardinality(view.size() - 1).rows;
  ASSERT_EQ(view.back().ResultType(1), LambType::kSel);
  HighProgram::Tail broken(view.begin(), view.end());
  // A self-consistent set of masks can still drop a kernel operand.
  auto& edge = broken.back().inputs.front();
  ASSERT_EQ(edge.required[0], 1U);
  edge.required[0] = broken[edge.producer].live[0] = 0;
  EXPECT_FALSE(VerifyLamb(broken, retained->program.Output()).ok());
  edge.required[0] = broken[edge.producer].live[0] = 1;
  ASSERT_SUCCESS(VerifyLamb(broken, retained->program.Output()));
  auto& filter_stage = std::get<LambFilterStage>(broken.back().Stage()->attrs);
  auto invalid =
      std::make_shared<LambProjectionStage::Item>(*filter_stage.predicate);
  filter_stage.predicate = invalid;
  invalid->guard.is_unsigned = true;
  EXPECT_FALSE(VerifyLamb(broken, retained->program.Output()).ok());
  invalid->guard = {};
  invalid->inputs.front() = 1;
  EXPECT_FALSE(VerifyLamb(broken, retained->program.Output()).ok());
  ASSERT_FALSE(graph.stages.empty());
  ASSERT_FALSE(graph.stages.back().operators.empty());
  auto filter = std::dynamic_pointer_cast<FilterOp>(
      graph.stages.back().operators.front());
  ASSERT_TRUE(filter);
  plan.reset();
  input.reset();
  retained.reset();

  PipelineExecutor exec(&tx, std::move(graph));
  DataChunk batch;
  int expected = 8;
  while (exec.NextBatch(&batch)) {
    for (size_t j = 0; j < batch.Size(); ++j) {
      if (expected % 11 == 0) ++expected;
      ASSERT_EQ(batch.RowAt(j)[0], Value(expected++));
    }
  }
  ASSERT_SUCCESS(exec.GetStatus());
  const auto facts = filter->ObservedRows();
  ASSERT_TRUE(facts);
  EXPECT_EQ(facts->estimate.origin, origin);
  EXPECT_EQ(facts->estimate.output, estimate);
  EXPECT_TRUE(facts->complete);
  EXPECT_EQ(facts->input, n);
  EXPECT_EQ(facts->output, n - 8 - (n - 1) / 11);
  std::ostringstream dump;
  filter->DumpExplain(dump, 0);
  EXPECT_NE(dump.str().find("observation=complete input_rows=70003"),
            std::string::npos);
  EXPECT_EQ(expected, n);
  EXPECT_EQ(exec.Metrics().lamb_select_jit_batches, filter->DirectJitBatches());
  if (JitInt64Kernels::Available() && StageEvalEnabled() &&
      JitDefaultThresholdRows() <= n)
    EXPECT_GT(filter->DirectJitBatches(), 0U);
  else
    EXPECT_EQ(filter->DirectJitBatches(), 0U);
  ASSERT_SUCCESS(tx.PreCommit());
}

TEST(HighProgramTest, PublishedCteRechecksOnlyAutomaticDop) {
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create("cte_workers_" + RandomString()));
  const ScopeExit cleanup([&] { db->DeleteAll(); });
  auto tx = db->BeginReadOnlyContext();
  auto state = std::make_shared<OocSharedCteState>(
      Schema("t", {Column("k", ValueType::kInt64)}));
  constexpr size_t rows = 8192;
  for (size_t base = 0; base < rows; base += kDefaultVectorSize) {
    DataChunk batch;
    const size_t end = std::min(rows, base + kDefaultVectorSize);
    for (size_t i = base; i < end; ++i) {
      batch.Append(Row({Value(static_cast<int64_t>(i))}));
    }
    TileArena arena(nullptr, TileArenaBilling::kExternallyAccounted);
    TileView tile;
    ASSERT_SUCCESS(TileViewFromDataChunk(batch, arena, &tile));
    ASSIGN_OR_ASSERT_FAIL(BufferPin, pin, arena.FreezeToPin());
    if (pin) tile.AddPin(std::move(pin));
    state->tiles.push_back(std::move(tile));
  }
  state->total_rows = rows;
  OocSharedCteSource reader(state);
  EXPECT_FALSE(reader.EstimatedRowCount());
  state->published.store(true, std::memory_order_release);
  ASSIGN_OR_ASSERT_FAIL(LambOp, leaf, MakePublishedInput("cte", state));
  auto plan = BindHighInput({}, {std::move(leaf)});
  LambCardinality actual;
  actual.rows = rows;

  enum class Mode { kPinned, kAuto, kLimit };
  for (Mode mode : {Mode::kPinned, Mode::kAuto, Mode::kLimit}) {
    const bool automatic = mode != Mode::kPinned;
    PipelineLoweringOptions options;
    if (mode == Mode::kLimit) options.post_limit = 1;
    options.requested_dop = automatic ? PipelineLoweringOptions::kAutoDop : 1;
    ASSIGN_OR_ASSERT_FAIL(PipelineGraph, graph,
                          PipelineLowering::Lower(plan, tx, options));
    ASSERT_EQ(graph.auto_dop_minimum.has_value(), automatic);
    // Model the ceiling chosen before a materializing sink sealed its output.
    if (automatic) {
      HighMemory before;
      before.input.rows = 1;
      graph.SetAutoDop(before);
    }
    ASSERT_EQ(graph.requested_dop, 1U);
    PipelineExecutor exec(&tx, std::move(graph));
    size_t count = 0;
    DataChunk chunk;
    while (auto n = exec.NextBatch(&chunk, kDefaultVectorSize)) count += n;

    ASSERT_SUCCESS(exec.GetStatus());
    EXPECT_EQ(count, mode == Mode::kLimit ? 1U : rows);
    EXPECT_EQ(exec.Metrics().effective_dop,
              mode == Mode::kAuto ? actual.RequestedDop() : 1U);
    EXPECT_LE(exec.Metrics().effective_dop, exec.Metrics().permitted_dop);
  }
  ASSERT_SUCCESS(tx.PreCommit());
}

TEST(HighProgramTest, PublishedInputRequiresSealAndReplaysIndependentCursors) {
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create("published_" + RandomString()));
  const ScopeExit cleanup([&] { db->DeleteAll(); });
  auto tx = db->BeginReadOnlyContext();
  auto state = std::make_shared<OocSharedCteState>(
      Schema("t", {Column("k", ValueType::kInt64)}));
  DataChunk batch;
  batch.Append(Row({Value(42)}));
  {
    TileArena arena(nullptr, TileArenaBilling::kExternallyAccounted);
    TileView tile;
    ASSERT_SUCCESS(TileViewFromDataChunk(batch, arena, &tile));
    ASSIGN_OR_ASSERT_FAIL(BufferPin, pin, arena.FreezeToPin());
    if (pin) tile.AddPin(std::move(pin));
    state->tiles.push_back(std::move(tile));
  }
  state->total_rows = 1;
  LambOp leaf;
  leaf.op = HighOp::kPublishedInput;
  leaf.schema = state->schema;
  leaf.attrs = state;
  leaf.input_rows = state->total_rows;
  auto invalid = BindHighInput({}, {std::move(leaf)});

  EXPECT_FALSE(MakePublishedInput("cte", nullptr).HasValue());
  EXPECT_FALSE(MakePublishedInput("cte", state).HasValue());
  EXPECT_FALSE(PipelineLowering::LowerToExecutor(invalid, tx).HasValue());

  state->published.store(true, std::memory_order_release);
  ASSIGN_OR_ASSERT_FAIL(LambOp, ready, MakePublishedInput("cte", state));
  EXPECT_EQ(ready.label, "cte");
  EXPECT_EQ(ready.Published(), state);
  auto plan = BindHighInput({}, {std::move(ready)});
  const auto program = ImportHigh(plan);
  ASSERT_SUCCESS(program.GetStatus());
  const auto code = program.Instructions();
  ASSERT_EQ(code.size(), 1U);
  EXPECT_EQ(code[0].ResultType(1), LambType::kReady);
  EXPECT_EQ(program.Cardinality(0).basis, LambCardinality::Basis::kExact);
  EXPECT_EQ(program.Cardinality(0).rows, 1U);
  HighProgram::Tail broken(code.begin(), code.end());
  broken[0].input_rows = 0;
  EXPECT_FALSE(VerifyLamb(broken, program.Output()).ok());
  broken[0].input_rows = 1;
  broken[0].schema = Schema("t", {Column("k", ValueType::kDouble)});
  EXPECT_FALSE(VerifyLamb(broken, program.Output()).ok());

  Column unsigned_key("k", ValueType::kInt64);
  unsigned_key.SetUnsigned(true);
  broken[0].schema = Schema("t", {unsigned_key});
  EXPECT_FALSE(VerifyLamb(broken, program.Output()).ok());

  auto empty = std::make_shared<OocSharedCteState>(state->schema);
  empty->published.store(true, std::memory_order_release);
  ASSIGN_OR_ASSERT_FAIL(LambOp, zero, MakePublishedInput("empty", empty));
  LambOp alias;
  alias.op = HighOp::kAlias;
  alias.attrs = std::make_shared<HighSource>();
  alias.schema = state->schema;
  auto aliased = BindHighInput({}, {std::move(zero), std::move(alias)});
  EXPECT_EQ(aliased->EmitRowCount(), 0U);
  EXPECT_EQ(aliased->AccessRowCount(), 0U);
  const auto known_empty = ImportHigh(aliased);
  ASSERT_SUCCESS(known_empty.GetStatus());
  EXPECT_TRUE(known_empty.Cardinality(0).KnownEmpty());

  ASSIGN_OR_ASSERT_FAIL(Executor, first,
                        PipelineLowering::LowerToExecutor(plan, tx));
  ASSIGN_OR_ASSERT_FAIL(Executor, second,
                        PipelineLowering::LowerToExecutor(plan, tx));

  for (auto& exec : {first, second}) {
    DataChunk out;
    ASSERT_EQ(exec->NextBatch(&out, 1), 1U);
    EXPECT_EQ(out.RowAt(0)[0].AsInt64(), 42);
    EXPECT_EQ(exec->NextBatch(&out, 1), 0U);
    ASSERT_SUCCESS(exec->GetStatus());
  }
  ASSERT_SUCCESS(tx.PreCommit());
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
  EXPECT_EQ(reduce->Reduction()->input_rows, 3U);
  EXPECT_EQ(reduce->ReduceSpec()->group_domain, 2U);
  // A measured small group count still needs local buffers and merge space.
  EXPECT_GE(reduce->working_set_bytes, size_t{4} << 20);
}

TEST(HighProgramTest,
     WeightedReductionOwnsTransitionsAndPreservesJoinDuplicates) {
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create("weighted_" + RandomString()));
  const ScopeExit cleanup([&] { db->DeleteAll(); });
  auto ctx = db->BeginReadOnlyContext();
  const ScopeExit restore(
      [] { ProcessMemoryBudget::Global().SetTestAlwaysSpill(false); });
  auto join = std::make_shared<ProductPlan>(
      Input("a"), std::vector<ColumnName>{ColumnName("a.k")}, Input("b"),
      std::vector<ColumnName>{ColumnName("b.k")}, JoinKind::kInner);
  const auto sum =
      AggregateExpressionExp(AggregationType::kSum, ColumnValueExp("a.s"));
  Plan plan = std::make_shared<HashAggregatePlan>(
      join,
      AggregatePayload{
          .group_keys = {NamedExpression("k", ColumnValueExp("a.k"))},
          .aggregates = {NamedExpression("s1", sum), NamedExpression("s2", sum),
                         NamedExpression("n", AggregateExpressionExp(
                                                  AggregationType::kCount,
                                                  ColumnValueExp("*")))}});

  const auto high = ImportHigh(plan);
  const auto& reduce = high.Instructions().back();
  const auto* pairs = FindInstruction(high, join.get());
  ASSERT_NE(pairs, nullptr);
  const auto repeat = pairs->Repeat();
  ASSERT_TRUE(repeat) << high.Explain();
  EXPECT_EQ(repeat->rows, pairs->inputs[0].Rows());
  EXPECT_EQ(repeat->matches.producer, pairs->inputs[1].producer);
  EXPECT_EQ(repeat->matches.use, HighMultiplicity::Use::kRuns);

  auto copy = *pairs;
  copy.inputs[1].producer = copy.inputs[0].producer;
  std::ranges::fill(copy.live, 0);
  EXPECT_FALSE(copy.Repeat());
  copy.live.back() = 1;
  ASSERT_TRUE(copy.Repeat());
  EXPECT_EQ(copy.Repeat()->axis, 1U);
  EXPECT_EQ(copy.Repeat()->matches.producer, copy.inputs[0].producer);
  copy.live.front() = 1;
  EXPECT_FALSE(copy.Repeat());

  ASSERT_EQ(reduce.Reduction()->transitions.size(), 3U);
  EXPECT_EQ(reduce.Reduction()->transitions[0].state,
            reduce.Reduction()->transitions[1].state);
  EXPECT_NE(reduce.Reduction()->transitions[0].state,
            reduce.Reduction()->transitions[2].state);
  EXPECT_EQ(reduce.inputs[0].Rows().producer,
            reduce.inputs[0].Multiplicity().producer);
  ASSERT_NE(reduce.Reduction()->bindings, nullptr);
  EXPECT_EQ(reduce.Reduction()->bindings->updates.size(), 2U);
  EXPECT_EQ(reduce.Reduction()->bindings->use, HighMultiplicity::Use::kRuns);
  for (bool spill : {false, true}) {
    ProcessMemoryBudget::Global().SetTestAlwaysSpill(spill);
    PipelineLoweringOptions opts;
    opts.capture_explain = true;
    opts.requested_dop = 1;
    ASSIGN_OR_ASSERT_FAIL(Executor, exec,
                          PipelineLowering::LowerToExecutor(plan, ctx, opts));
    DataChunk out;
    ASSERT_EQ(exec->NextBatch(&out), 1U);
    const auto row = out.RowAt(0);
    EXPECT_EQ(row[0], Value(1));
    EXPECT_EQ(row[1], Value(8));
    EXPECT_EQ(row[2], Value(8));
    EXPECT_EQ(row[3], Value(4));
    EXPECT_EQ(exec->NextBatch(&out), 0U);
    ASSERT_SUCCESS(exec->GetStatus());
    std::ostringstream dump;
    exec->Dump(dump, 0);
    if (!spill) {
      EXPECT_NE(dump.str().find("representatives=2 represented_rows=4"),
                std::string::npos)
          << dump.str();
    }
  }
}

TEST(HighProgramTest,
     MultiplicityCrossesBatchBoundariesWithoutEnumeratingPairs) {
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create("many_matches_" + RandomString()));
  const ScopeExit cleanup([&] { db->DeleteAll(); });
  auto ctx = db->BeginReadOnlyContext();
  std::vector<Row> probes(1024, Row({Value(1), Value(-2)}));
  probes.emplace_back(Row({Value(1), Value()}));
  probes.emplace_back(Row({Value(2), Value(3)}));
  // Keep the duplicate keys on the build side under byte-based costing.
  // Unmatched probes leave both the logical and representative counts intact.
  probes.insert(probes.end(), 1024, Row({Value(3), Value(5)}));
  probes.emplace_back(Row({Value(), Value(7)}));
  std::vector<Row> builds(2049, Row({Value(1)}));
  builds.emplace_back(Row({Value(2)}));
  builds.emplace_back(Row({Value()}));
  auto join = std::make_shared<ProductPlan>(
      std::make_shared<ValuesPlan>(
          Schema("a", {Column("k", ValueType::kInt64),
                       Column("x", ValueType::kInt64)}),
          std::move(probes)),
      std::vector<ColumnName>{ColumnName("a.k")},
      std::make_shared<ValuesPlan>(
          Schema("b", {Column("k", ValueType::kInt64)}), std::move(builds)),
      std::vector<ColumnName>{ColumnName("b.k")}, JoinKind::kInner);
  ASSERT_FALSE(join->BuildLeft());
  using A = AggregationType;
  const int64_t logical = 1025 * 2049 + 1;
  for (bool count_only : {false, true}) {
    AggregatePayload payload;
    payload.aggregates.emplace_back(
        "n", AggregateExpressionExp(A::kCount, ColumnValueExp("*")));
    if (!count_only) {
      payload.aggregates.emplace_back(
          "valid", AggregateExpressionExp(A::kCount, ColumnValueExp("a.x")));
      payload.aggregates.emplace_back(
          "s", AggregateExpressionExp(A::kSum, ColumnValueExp("a.x")));
    }
    auto plan = std::make_shared<HashAggregatePlan>(join, std::move(payload));
    PipelineLoweringOptions opts;
    opts.capture_explain = true;
    opts.requested_dop = 1;

    ASSIGN_OR_ASSERT_FAIL(Executor, exec,
                          PipelineLowering::LowerToExecutor(plan, ctx, opts));
    DataChunk out;
    ASSERT_EQ(exec->NextBatch(&out), 1U);
    const auto row = out.RowAt(0);

    EXPECT_EQ(row[0], Value(logical));
    if (!count_only) {
      EXPECT_EQ(row[1], Value(logical - 2049));
      EXPECT_EQ(row[2], Value(-2 * 1024 * 2049 + 3));
    }
    EXPECT_EQ(exec->NextBatch(&out), 0U);
    ASSERT_SUCCESS(exec->GetStatus());
    std::ostringstream dump;
    exec->Dump(dump, 0);
    EXPECT_NE(dump.str().find("representatives=1026 represented_rows=" +
                              std::to_string(logical)),
              std::string::npos)
        << dump.str();
  }
}

TEST(HighProgramTest, WeightedCountChecksFullRunBeforeMutation) {
  ASSERT_SUCCESS(CheckAggregateCount(INT64_MAX - UINT32_MAX, UINT32_MAX));
  EXPECT_EQ(CheckAggregateCount(INT64_MAX - 1, 2).GetMessage(),
            "aggregate count overflow");
}

TEST(HighProgramTest, TopKValidatesWideSumsBeforeDiscardingGroups) {
  const Schema schema(
      "t", {Column("k", ValueType::kInt64), Column("x", ValueType::kInt64)});
  const std::vector<Expression> keys{ColumnValueExp("t.k")};
  const std::vector<Expression> aggs{
      AggregateExpressionExp(AggregationType::kSum, ColumnValueExp("t.x"))};
  for (bool cancel : {false, true}) {
    PipelineContext ctx(nullptr, QueryMemoryGrant{});
    OocGroupAggSink sink(schema, keys, aggs, schema);
    sink.SetTopKHint({.keys = {{.agg_output_slot = 0}}, .keep_count = 1});
    ASSERT_SUCCESS(sink.Init(&ctx, 1));
    DataChunk rows(schema);
    rows.Append(Row({Value(1), Value(0)}));
    rows.Append(Row({Value(2), Value(INT64_MAX)}));
    rows.Append(Row({Value(2), Value(1)}));
    if (cancel) rows.Append(Row({Value(2), Value(-1)}));

    ASSERT_SUCCESS(TestConsumeChunk(sink, &ctx, 0, rows));
    ASSERT_SUCCESS(sink.Combine(&ctx));
    auto source = sink.Finalize(&ctx);

    if (cancel) {
      ASSERT_SUCCESS(source.GetStatus());
    } else {
      EXPECT_EQ(source.GetStatus().GetCode(), StatusCode::kIsInfinity);
    }
  }
}

TEST(HighProgramTest, ComputedGroupKeyFeedsOnlyIdenticalBoundTransitions) {
  if (!StageEvalEnabled()) GTEST_SKIP();
  const Schema schema("t", {Column("x", ValueType::kInt64)});
  const Schema output(
      "o",
      {Column("k", ValueType::kInt64), Column("s", ValueType::kInt64),
       Column("n", ValueType::kInt64), Column("other", ValueType::kInt64)});
  auto add = [](int n) {
    return BinaryExpressionExp(ColumnValueExp("t.x"), BinaryOperation::kAdd,
                               ConstantValueExp(Value(n)));
  };
  auto sum = [&](int n) {
    return AggregateExpressionExp(AggregationType::kSum, add(n));
  };
  const std::vector<Expression> keys{add(1)};
  const std::vector<Expression> aggs{
      sum(1), AggregateExpressionExp(AggregationType::kCount, add(1)), sum(2)};
  const auto plan = std::make_shared<HashAggregatePlan>(
      std::make_shared<ValuesPlan>(schema, std::vector<Row>{}),
      AggregatePayload{.group_keys = {NamedExpression("k", keys[0])},
                       .aggregates = {NamedExpression("s", aggs[0]),
                                      NamedExpression("n", aggs[1]),
                                      NamedExpression("other", aggs[2])}});
  const auto high = ImportHigh(plan);
  ASSERT_SUCCESS(high.GetStatus());
  const auto& op = high.Instructions().back();
  const auto reduce = op.Reduction();
  ASSERT_TRUE(reduce);
  ASSERT_EQ(reduce->key_stages.size(), 1U);
  ASSERT_EQ(reduce->child_stages.size(), 3U);
  EXPECT_NE(high.Explain().find("lamb_agg_key_candidates=1"),
            std::string::npos);
  HighProgram::Tail broken(high.Instructions().begin(),
                           high.Instructions().end());
  auto invalid = std::make_shared<LambReduction>(*reduce);
  invalid->key_stages.front().output = 1;
  broken.back().Stage()->attrs = invalid;
  EXPECT_FALSE(VerifyLamb(broken, high.Output()).ok());
  const auto& edge = op.inputs.front();
  for (bool spill : {false, true}) {
    for (bool rebound : {false, true}) {
      auto actual = aggs;
      if (rebound) actual[0] = sum(3);
      PipelineContext ctx(nullptr, QueryMemoryGrant{});
      OocGroupAggSink sink(schema, keys, actual, output);
      sink.BindReduction(edge.Rows(), edge.Multiplicity(reduce->bindings->use),
                         reduce->bindings, reduce->child_stages, {},
                         reduce->key_stages);
      ASSERT_SUCCESS(sink.Init(&ctx, 1));
      DataChunk input(schema);
      input.Append(Row({Value(4)}));
      input.Append(Row({Value()}));
      input.Append(Row({Value(4)}));

      ASSERT_SUCCESS(TestConsumeChunk(sink, &ctx, 0, input));
      if (spill) {
        ASSERT_SUCCESS(sink.OnSpillRequested(&ctx));
      }
      ASSERT_SUCCESS(sink.Combine(&ctx));
      ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<PipelineSource>, source,
                            sink.Finalize(&ctx));
      ASSERT_SUCCESS(source->Open(&ctx));
      DataChunk rows;
      size_t count = 0, nulls = 0;
      for (;;) {
        ASSIGN_OR_ASSERT_FAIL(
            bool, got, TestNextChunk(*source, &ctx, &rows, kDefaultVectorSize));
        if (!got) break;
        for (size_t i = 0; i < rows.Size(); ++i) {
          const auto row = rows.RowAt(i);
          EXPECT_EQ(row, row[0].IsNull()
                             ? Row({Value(), Value(), Value(0), Value()})
                             : Row({Value(5), Value(rebound ? 14 : 10),
                                    Value(2), Value(12)}));
          ++count;
          nulls += row[0].IsNull();
        }
      }
      EXPECT_EQ(count, 2U);
      EXPECT_EQ(nulls, 1U);
      std::ostringstream profile;
      sink.DumpExplain(profile, 0);
      EXPECT_NE(profile.str().find(rebound ? "lamb_agg_key_reads=1]"
                                           : "lamb_agg_key_reads=2]"),
                std::string::npos)
          << profile.str();
    }
  }

  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create("reduce_key_" + RandomString()));
  const ScopeExit cleanup([&] { db->DeleteAll(); });
  auto ctx = db->BeginReadOnlyContext();
  const auto input = std::make_shared<ValuesPlan>(
      Schema("t", {Column("unused", ValueType::kInt64),
                   Column("x", ValueType::kInt64)}),
      std::vector<Row>{Row({Value(99), Value(4)}), Row({Value(37), Value(4)})});
  const auto grouped = std::make_shared<HashAggregatePlan>(
      input, AggregatePayload{.group_keys = {NamedExpression("k", keys[0])},
                              .aggregates = {NamedExpression("s", aggs[0])}});
  PipelineLoweringOptions opts;
  opts.capture_explain = false;
  opts.requested_dop = 1;
  ASSIGN_OR_ASSERT_FAIL(Executor, exec,
                        PipelineLowering::LowerToExecutor(grouped, ctx, opts));
  DataChunk out;
  ASSERT_EQ(exec->NextBatch(&out), 1U);
  EXPECT_EQ(out.RowAt(0), Row({Value(5), Value(10)}));
  EXPECT_EQ(exec->NextBatch(&out), 0U);
  ASSERT_SUCCESS(exec->GetStatus());
  std::ostringstream dump;
  exec->Dump(dump, 0);
  EXPECT_NE(dump.str().find(" lamb_agg_batches=0 "), std::string::npos)
      << dump.str();
}

TEST(HighProgramTest, DecimalReductionSurvivesPlanImportAndBinding) {
  const ScopedEnvVar eager_jit("TINYLAMB_JIT_THRESHOLD_ROWS", "1");
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create("decimal_roots_" + RandomString()));
  const ScopeExit cleanup([&] { db->DeleteAll(); });
  auto ctx = db->BeginReadOnlyContext();
  ASSIGN_OR_ASSERT_FAIL(Numeric128, amount,
                        Numeric128::Parse("9007199254740993.1250", 38, 4));
  ASSIGN_OR_ASSERT_FAIL(Numeric128, expected,
                        Numeric128::Parse("18014398509481986.2500", 38, 4));
  const auto input = std::make_shared<ValuesPlan>(
      Schema("t", {Column("n", ValueType::kNumeric)}),
      std::vector<Row>{Row({Value::Numeric(amount)}), Row({Value()})});
  const auto n = ColumnValueExp("t.n");
  const auto sum = BinaryExpressionExp(n, BinaryOperation::kAdd, n);
  const auto plan = std::make_shared<HashAggregatePlan>(
      input,
      AggregatePayload{
          .aggregates = {
              NamedExpression(
                  "s", AggregateExpressionExp(AggregationType::kSum, sum)),
              NamedExpression("c", AggregateExpressionExp(
                                       AggregationType::kCount,
                                       CastExpressionExp(sum, "INT64")))}});
  const auto high = ImportHigh(plan);
  ASSERT_SUCCESS(high.GetStatus());
  const auto reduce = high.Instructions().back().Reduction();
  ASSERT_TRUE(reduce);
  ASSERT_EQ(reduce->child_stages.size(), 2U);
  ASSERT_EQ(reduce->child_stages.front().program.code.back().type,
            ValueType::kNumeric);

  PipelineLoweringOptions opts;
  opts.requested_dop = 1;
  ASSIGN_OR_ASSERT_FAIL(Executor, exec,
                        PipelineLowering::LowerToExecutor(plan, ctx, opts));
  DataChunk out;
  ASSERT_EQ(exec->NextBatch(&out), 1U);
  const auto result = out.RowAt(0);
  ASSERT_EQ(result, Row({Value::Numeric(expected), Value(1)}));
  EXPECT_EQ(result[0].AsNumeric().Scale(), 4);
  EXPECT_EQ(exec->NextBatch(&out), 0U);
  ASSERT_SUCCESS(exec->GetStatus());
  if (StageEvalEnabled()) {
    std::ostringstream dump;
    exec->Dump(dump, 0);
    const bool jit = JitInt64Kernels::Available() &&
                     !platform::EnvTruthy("TINYLAMB_DISABLE_STAGE_JIT");
    const auto counters =
        std::string(" lamb_agg_batches=2 lamb_agg_jit_attempts=") +
        (jit ? "2" : "0") + " lamb_agg_fused_batches=1 ";
    EXPECT_NE(dump.str().find(counters), std::string::npos) << dump.str();
  }
}

TEST(HighProgramTest, ReductionBindsSparseTypedOperandsThroughLowering) {
  const ScopedEnvVar eager_jit("TINYLAMB_JIT_THRESHOLD_ROWS", "1");
  const ScopedEnvVar sync_jit("TINYLAMB_JIT_SYNC", "1");
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create("reduce_ssa_" + RandomString()));
  const ScopeExit cleanup([&] { db->DeleteAll(); });
  auto ctx = db->BeginReadOnlyContext();
  const auto input = std::make_shared<ValuesPlan>(
      Schema("t", {Column("v", ValueType::kDouble),
                   Column("x", ValueType::kDouble)}),
      std::vector<Row>{Row({Value(4.0), Value(0.25)}),
                       Row({Value(2.0), Value(0.5)}),
                       Row({Value(), Value(0.25)})});
  const auto expr = BinaryExpressionExp(
      ColumnValueExp("t.v"), BinaryOperation::kMultiply,
      BinaryExpressionExp(ConstantValueExp(Value(1.0)),
                          BinaryOperation::kSubtract, ColumnValueExp("t.x")));
  const auto plan = std::make_shared<HashAggregatePlan>(
      input, AggregatePayload{
                 .aggregates = {
                     NamedExpression(
                         "n", AggregateExpressionExp(AggregationType::kCount,
                                                     ColumnValueExp("*"))),
                     NamedExpression("s", AggregateExpressionExp(
                                              AggregationType::kSum, expr))}});
  const auto high = ImportHigh(plan);
  ASSERT_SUCCESS(high.GetStatus());
  const auto code = high.Instructions();
  auto reduce = code.back().Reduction();
  ASSERT_TRUE(reduce);
  ASSERT_EQ(reduce->child_stages.size(), 1U);
  const auto& child = reduce->child_stages.front();
  EXPECT_EQ(child.output, 1U);
  EXPECT_EQ(child.inputs, (std::vector<size_t>{0, 1}));
  ASSERT_EQ(child.program.code.size(), 5U);
  EXPECT_EQ(child.program.code.back().type, ValueType::kDouble);
  HighProgram::Tail broken(code.begin(), code.end());
  auto changed = std::make_shared<LambReduction>(*reduce);
  changed->child_stages.front().output = 0;
  broken.back().Stage()->attrs = changed;
  EXPECT_FALSE(VerifyLamb(broken, high.Output()).ok());

  PipelineLoweringOptions opts;
  opts.capture_explain = false;
  opts.requested_dop = 1;
  ASSIGN_OR_ASSERT_FAIL(Executor, exec,
                        PipelineLowering::LowerToExecutor(plan, ctx, opts));
  DataChunk out;
  ASSERT_EQ(exec->NextBatch(&out), 1U);
  EXPECT_EQ(out.RowAt(0), Row({Value(3), Value(4.0)}));
  EXPECT_EQ(exec->NextBatch(&out), 0U);
  ASSERT_SUCCESS(exec->GetStatus());
  std::ostringstream dump;
  exec->Dump(dump, 0);
  const bool jit = StageEvalEnabled() && JitInt64Kernels::Available() &&
                   !platform::EnvTruthy("TINYLAMB_DISABLE_STAGE_JIT");
  const auto expected = std::string(" lamb_agg_batches=") +
                        (StageEvalEnabled() ? "1" : "0") +
                        " lamb_agg_jit_attempts=" + (jit ? "1 " : "0 ");
  EXPECT_NE(dump.str().find(expected), std::string::npos) << dump.str();
}

TEST(HighProgramTest, SelectedReductionMixesPhysicalAndComputedOperands) {
  const ScopedEnvVar eager_jit("TINYLAMB_JIT_THRESHOLD_ROWS", "1");
  const Schema schema(
      "t", {Column("k", ValueType::kInt64), Column("x", ValueType::kInt64),
            Column("v", ValueType::kInt64)});
  const Schema output(
      "o", {Column("k", ValueType::kInt64), Column("s", ValueType::kInt64),
            Column("v", ValueType::kInt64), Column("n", ValueType::kInt64)});
  const auto computed = BinaryExpressionExp(
      ColumnValueExp("t.x"), BinaryOperation::kAdd, ConstantValueExp(Value(1)));
  const std::vector<Expression> keys{ColumnValueExp("t.k")};
  const std::vector<Expression> aggs{
      AggregateExpressionExp(AggregationType::kSum, computed),
      AggregateExpressionExp(AggregationType::kSum, ColumnValueExp("t.v")),
      AggregateExpressionExp(AggregationType::kCount, computed)};
  DataChunk input(schema);
  input.Append(Row({Value(9), Value(INT64_MAX), Value(99)}));
  input.Append(Row({Value(9), Value(3), Value()}));
  input.Append(Row({Value(9), Value(5), Value(2)}));
  input.Append(Row({Value(9), Value(), Value(3)}));
  input.Append(Row({Value(9), Value(7), Value(2)}));
  // The first window folds into one run. Later logical positions have no
  // corresponding physical index. Row zero would overflow if evaluated.
  std::vector<uint32_t> selected(256, 2);
  selected.insert(selected.end(), {4, 1, 3, 2});
  input.SetSelection(selected);

  const auto plan = std::make_shared<HashAggregatePlan>(
      std::make_shared<ValuesPlan>(schema, std::vector<Row>{}),
      AggregatePayload{.group_keys = {NamedExpression("k", keys[0])},
                       .aggregates = {NamedExpression("s", aggs[0]),
                                      NamedExpression("v", aggs[1]),
                                      NamedExpression("n", aggs[2])}});
  const auto high = ImportHigh(plan);
  ASSERT_SUCCESS(high.GetStatus());
  const auto& op = high.Instructions().back();
  auto reduce = op.Reduction();
  ASSERT_TRUE(reduce);
  ASSERT_EQ(reduce->child_stages.size(), 2U);
  auto bind = [&](OocGroupAggSink& sink) {
    const auto& edge = op.inputs.front();
    sink.BindReduction(edge.Rows(), edge.Multiplicity(reduce->bindings->use),
                       reduce->bindings, reduce->child_stages);
  };
  if (StageEvalEnabled()) {
    PipelineContext ctx(nullptr, QueryMemoryGrant{}, 3);
    OocGroupAggSink sink(schema, keys, aggs, output);
    bind(sink);
    ASSERT_SUCCESS(sink.Init(&ctx, 3));

    ASSERT_SUCCESS(TestConsumeChunk(sink, &ctx, 0, input));
    ASSERT_SUCCESS(TestConsumeChunk(sink, &ctx, 2, input));
    ASSERT_SUCCESS(sink.Combine(&ctx));
    ASSERT_SUCCESS(sink.Combine(&ctx));
    ASSERT_SUCCESS(sink.Finalize(&ctx).GetStatus());

    const auto metrics = ctx.Snapshot();
    EXPECT_EQ(metrics.lamb_agg_batches, 4U);
    if (JitInt64Kernels::Available() &&
        !platform::EnvTruthy("TINYLAMB_DISABLE_STAGE_JIT")) {
      // P1-2(b) may execute the computed-operand aggregation directly inside
      // the fused Map -> GroupAgg JIT kernel (suppressing redundant standalone
      // child-stage JIT compilation for the 32-row seed sub-chunk).
      EXPECT_TRUE(metrics.lamb_agg_jit_attempts == 4U ||
                  metrics.fused_map_group_agg_batches == 2U)
          << "lamb_agg_jit_attempts=" << metrics.lamb_agg_jit_attempts
          << " fused_map_group_agg_batches="
          << metrics.fused_map_group_agg_batches;
    } else {
      EXPECT_EQ(metrics.lamb_agg_jit_attempts, 0U);
      EXPECT_EQ(metrics.fused_map_group_agg_batches, 0U);
    }
  }
  for (bool stage : {false, true}) {
    for (bool spill : {false, true}) {
      PipelineContext ctx(nullptr, QueryMemoryGrant{});
      OocGroupAggSink sink(schema, keys, aggs, output);
      if (stage) bind(sink);
      ASSERT_SUCCESS(sink.Init(&ctx, 1));

      ASSERT_SUCCESS(TestConsumeChunk(sink, &ctx, 0, input));
      if (spill) {
        ASSERT_SUCCESS(sink.OnSpillRequested(&ctx));
      }
      ASSERT_SUCCESS(sink.Combine(&ctx));
      ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<PipelineSource>, source,
                            sink.Finalize(&ctx));
      ASSERT_SUCCESS(source->Open(&ctx));
      DataChunk result;
      ASSIGN_OR_ASSERT_FAIL(
          bool, got, TestNextChunk(*source, &ctx, &result, kDefaultVectorSize));

      ASSERT_TRUE(got);
      ASSERT_EQ(result.Size(), 1U);
      EXPECT_EQ(result.RowAt(0),
                Row({Value(9), Value(1554), Value(519), Value(259)}));
      std::ostringstream explain;
      sink.DumpExplain(explain, 0);
      EXPECT_EQ(explain.str().find("lamb_agg_batches=") != std::string::npos,
                stage && StageEvalEnabled());
      if (StageEvalEnabled() && JitInt64Kernels::Available() &&
          !platform::EnvTruthy("TINYLAMB_DISABLE_STAGE_JIT")) {
        EXPECT_NE(explain.str().find("jit_group_agg="), std::string::npos);
      }
    }

    // SUM can still cancel. The scalar expression fails during consumption.
    DataChunk failing(schema);
    failing.Append(Row({Value(9), Value(INT64_MAX), Value(1)}));
    failing.Append(Row({Value(9), Value(1), Value(INT64_MAX)}));
    failing.Append(Row({Value(9), Value(2), Value(1)}));
    failing.SetSelection(std::array<uint32_t, 3>{1, 2, 0});
    PipelineContext ctx(nullptr, QueryMemoryGrant{});
    OocGroupAggSink sink(schema, keys, aggs, output);
    if (stage) bind(sink);
    ASSERT_SUCCESS(sink.Init(&ctx, 1));

    const auto status = TestConsumeChunk(sink, &ctx, 0, failing);

    EXPECT_EQ(status.GetCode(), StatusCode::kIsInfinity);
    EXPECT_NE(status.GetMessage(), "integer overflow in SUM");
  }
}

TEST(HighProgramTest, ScalarStateMergesWeightedAndPlainInputsAcrossWorkers) {
  const Schema schema("t", {Column("x", ValueType::kInt64)});
  const Schema output(
      "o", {Column("s", ValueType::kInt64), Column("n", ValueType::kInt64)});
  const auto sum =
      AggregateExpressionExp(AggregationType::kSum, ColumnValueExp("t.x"));
  const auto count =
      AggregateExpressionExp(AggregationType::kCount, ColumnValueExp("*"));
  auto plan = std::make_shared<HashAggregatePlan>(
      std::make_shared<ValuesPlan>(schema, std::vector<Row>{}),
      AggregatePayload{.aggregates = {NamedExpression("s", sum),
                                      NamedExpression("n", count)}});
  const auto high = ImportHigh(plan);
  const auto& reduce = high.Instructions().back();
  ASSERT_TRUE(reduce.Reduction()->bindings);
  const auto& edge = reduce.inputs.front();
  DataChunk input(schema);
  input.Append(Row({Value(5)}));
  input.Append(Row({Value()}));
  input.Append(Row({Value(-3)}));
  input.SetSelection(std::array<uint32_t, 3>{2, 1, 0});

  for (bool empty : {true, false}) {
    PipelineContext ctx(nullptr, QueryMemoryGrant{}, 3);
    OocGroupAggSink sink(schema, {}, std::vector<Expression>{sum, count},
                         output);
    sink.BindReduction(edge.Rows(),
                       edge.Multiplicity(reduce.Reduction()->bindings->use),
                       reduce.Reduction()->bindings);
    ASSERT_SUCCESS(sink.Init(&ctx, 3));
    if (!empty) {
      const std::array<uint32_t, 3> weights{3, 5, 7};
      ASSIGN_OR_ASSERT_FAIL(
          bool, accepted,
          TestTryConsumeWeightedChunk(sink, &ctx, 0, input, weights));
      ASSERT_TRUE(accepted);
      ASSERT_SUCCESS(TestConsumeChunk(sink, &ctx, 2, input));
      ASSERT_SUCCESS(sink.OnSpillRequested(&ctx));
    }
    ASSERT_SUCCESS(sink.Combine(&ctx));
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<PipelineSource>, source,
                          sink.Finalize(&ctx));
    ASSERT_SUCCESS(source->Open(&ctx));
    DataChunk result;
    ASSIGN_OR_ASSERT_FAIL(
        bool, got, TestNextChunk(*source, &ctx, &result, kDefaultVectorSize));

    ASSERT_TRUE(got);
    ASSERT_EQ(result.Size(), 1U);
    EXPECT_EQ(result.RowAt(0),
              empty ? Row({Value(), Value(0)}) : Row({Value(28), Value(18)}));
  }
}

TEST(HighProgramTest, CompositeMultiplicityChecksEveryKeyComponent) {
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create("tuple_runs_" + RandomString()));
  const ScopeExit cleanup([&] { db->DeleteAll(); });
  auto ctx = db->BeginReadOnlyContext();
  auto input = [](std::string_view name, std::vector<Row> rows) {
    return std::make_shared<ValuesPlan>(
        Schema(name, {Column("k", ValueType::kInt64),
                      Column("s", ValueType::kVarChar)}),
        std::move(rows));
  };
  Row first({Value(1), Value("long-key-first-1")}),
      second({Value(1), Value("long-key-first-2")});
  std::vector<Row> builds(2051, first);
  builds.emplace_back(Row({Value(), Value("long-key-first-2")}));
  std::vector<Row> probes(2052, second);
  probes.front() = probes.back() = first;
  auto join = std::make_shared<ProductPlan>(
      input("a", std::move(probes)),
      std::vector<ColumnName>{ColumnName("a.k"), ColumnName("a.s")},
      input("b", std::move(builds)),
      std::vector<ColumnName>{ColumnName("b.k"), ColumnName("b.s")},
      JoinKind::kInner);
  auto plan = std::make_shared<HashAggregatePlan>(
      join, AggregatePayload{
                .group_keys = {NamedExpression("k", ColumnValueExp("a.k"))},
                .aggregates = {NamedExpression(
                    "n", AggregateExpressionExp(AggregationType::kCount,
                                                ColumnValueExp("*")))}});

  PipelineLoweringOptions opts;
  opts.capture_explain = true;
  opts.requested_dop = 1;
  ASSIGN_OR_ASSERT_FAIL(Executor, exec,
                        PipelineLowering::LowerToExecutor(plan, ctx, opts));
  DataChunk out;

  ASSERT_EQ(exec->NextBatch(&out), 1U);
  EXPECT_EQ(out.RowAt(0), Row({Value(1), Value(4102)}));
  EXPECT_EQ(exec->NextBatch(&out), 0U);
  ASSERT_SUCCESS(exec->GetStatus());
  std::ostringstream dump;
  exec->Dump(dump, 0);
  EXPECT_NE(dump.str().find("representatives=2 represented_rows=4102"),
            std::string::npos)
      << dump.str();
}

TEST(HighProgramTest, RepresentativeBatchDemotionReplaysLogicalRowsOnce) {
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create("demote_" + RandomString()));
  const ScopeExit cleanup([&] { db->DeleteAll(); });
  auto ctx = db->BeginReadOnlyContext();
  auto left = std::make_shared<ValuesPlan>(
      Schema("a", {Column("k", ValueType::kInt64),
                   Column("s", ValueType::kVarChar)}),
      std::vector<Row>{Row({Value(1), Value("z")}), Row({Value(1), Value("a")}),
                       Row({Value(1), Value()})});
  auto right = std::make_shared<ValuesPlan>(
      Schema("b", {Column("k", ValueType::kInt64)}),
      std::vector<Row>(2049, Row({Value(1)})));
  auto join = std::make_shared<ProductPlan>(
      left, std::vector<ColumnName>{ColumnName("a.k")}, right,
      std::vector<ColumnName>{ColumnName("b.k")}, JoinKind::kInner);
  join->PreferDynamicFilter(/*build_left=*/false);
  using A = AggregationType;
  const auto plan = std::make_shared<HashAggregatePlan>(
      join,
      AggregatePayload{
          .group_keys = {NamedExpression("k", ColumnValueExp("a.k"))},
          .aggregates = {
              NamedExpression(
                  "n", AggregateExpressionExp(A::kCount, ColumnValueExp("*"))),
              NamedExpression("valid", AggregateExpressionExp(
                                           A::kCount, ColumnValueExp("a.s"))),
              NamedExpression("m", AggregateExpressionExp(
                                       A::kMin, ColumnValueExp("a.s")))}});

  PipelineLoweringOptions opts;
  opts.requested_dop = 1;
  ASSIGN_OR_ASSERT_FAIL(Executor, exec,
                        PipelineLowering::LowerToExecutor(plan, ctx, opts));
  DataChunk out;

  ASSERT_EQ(exec->NextBatch(&out), 1U);
  EXPECT_EQ(out.RowAt(0),
            Row({Value(1), Value(6147), Value(4098), Value("a")}));
  EXPECT_EQ(exec->NextBatch(&out), 0U);
  ASSERT_SUCCESS(exec->GetStatus());
}

TEST(HighProgramTest, CompoundResultsReadSharedStatesAcrossBatchBoundaries) {
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create("state_values_" + RandomString()));
  const ScopeExit cleanup([&] { db->DeleteAll(); });
  auto ctx = db->BeginReadOnlyContext();
  std::vector<Row> rows(1100, Row({Value(4), Value(5)}));
  rows.emplace_back(Row({Value(4), Value()}));
  rows.emplace_back(Row({Value(4), Value(-1)}));
  auto source = std::make_shared<ValuesPlan>(
      Schema("t",
             {Column("g", ValueType::kInt64), Column("x", ValueType::kInt64)}),
      std::move(rows));
  auto agg = [](AggregationType type) {
    return AggregateExpressionExp(type, ColumnValueExp("t.x"));
  };
  using A = AggregationType;
  auto diff =
      BinaryExpressionExp(agg(A::kSum), BinaryOperation::kAdd, agg(A::kCount));
  Plan plan = std::make_shared<HashAggregatePlan>(
      source, AggregatePayload{
                  .group_keys = {NamedExpression("g", ColumnValueExp("t.g"))},
                  .aggregates = {NamedExpression("score", diff),
                                 NamedExpression("s", agg(A::kSum)),
                                 NamedExpression("lo", agg(A::kMin)),
                                 NamedExpression("hi", agg(A::kMax))}});
  auto high = ImportHigh(plan);
  const auto& reduction = high.Instructions().back();

  ASSERT_EQ(reduction.Reduction()->finalizers.size(), 4U);
  ASSERT_EQ(reduction.Reduction()->transitions.size(), 5U);
  EXPECT_EQ(reduction.Reduction()->transitions[0].state,
            reduction.Reduction()->transitions[2].state);
  EXPECT_NE(reduction.Reduction()->transitions[0].state,
            reduction.Reduction()->transitions[1].state);
  ASSIGN_OR_ASSERT_FAIL(Executor, exec,
                        PipelineLowering::LowerToExecutor(plan, ctx, {}));
  DataChunk output;
  ASSERT_EQ(exec->NextBatch(&output), 1U);
  const auto row = output.RowAt(0);
  EXPECT_EQ(row[0], Value(4));
  EXPECT_EQ(row[1], Value(6600));
  EXPECT_EQ(row[2], Value(5499));
  EXPECT_EQ(row[3], Value(-1));
  EXPECT_EQ(row[4], Value(5));
  EXPECT_EQ(exec->NextBatch(&output), 0U);
  ASSERT_SUCCESS(exec->GetStatus());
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

TEST(HighProgramTest, FilterFactsRequireStableTypedIdentity) {
  const auto source = Input("t");
  auto redundant = [&](Expression lhs, Expression rhs) {
    HighProgram::Tail tail(2);
    for (auto& node : tail) {
      node.op = HighOp::kFilter;
      node.schema = source->GetSchema();
    }
    tail[0].predicate = BinaryExpressionExp(ColumnValueExp("t.x"),
                                            BinaryOperation::kEquals, lhs);
    tail[1].predicate = BinaryExpressionExp(ColumnValueExp("t.x"),
                                            BinaryOperation::kEquals, rhs);
    const auto high = ImportHigh(source, std::move(tail));
    const bool removed = high.Instructions().back().predicate_enforced;
    EXPECT_NE(high.Explain().find(removed ? "redundant_filter(rewritten=1)"
                                          : "redundant_filter(rewritten=0)"),
              std::string::npos);
    return removed;
  };
  auto first = std::make_shared<ParameterSlot>(0, Value(5));
  auto second = std::make_shared<ParameterSlot>(1, Value(5));

  const bool dropped = redundant(first, second);
  second->Bind(Value(7));

  EXPECT_FALSE(dropped);
  EXPECT_TRUE(
      redundant(ConstantValueExp(Value(5)), ConstantValueExp(Value(5))));
}

TEST(HighProgramTest,
     EvaluationScopeSeparatesUnknownVolatileAndThrowingInputs) {
  const auto source = Input("t");
  const auto& schema = source->GetSchema();
  const auto rand = FunctionCallExp("rand", {});
  const auto checked = BinaryExpressionExp(
      ColumnValueExp("t.x"), BinaryOperation::kDivide, ColumnValueExp("t.k"));
  using Scope = LambEvaluation::Scope;
  const auto unstable = LambEvaluation::Scalar(rand, schema);
  const auto division = LambEvaluation::Scalar(checked, schema);
  const auto unknown = LambOp{}.Evaluation(schema);

  EXPECT_TRUE(unknown.unknown);
  EXPECT_FALSE(unknown.CanDiscard(Scope::kWholeGroup));
  EXPECT_TRUE(unstable.volatile_call);
  EXPECT_FALSE(unstable.CanDiscard(Scope::kRow));
  EXPECT_TRUE(division.may_raise);
  EXPECT_FALSE(division.CanDiscard(Scope::kRow));
}

TEST(HighProgramTest, CountRequiresProvenBoundAndWholeGroupElimination) {
  const auto source = Input("t");
  auto agg = std::make_shared<HashAggregatePlan>(
      source, AggregatePayload{
                  .group_keys = {{"key", ColumnValueExp("t.k")}},
                  .aggregates = {
                      {"n", AggregateExpressionExp(AggregationType::kCount,
                                                   ColumnValueExp("t.s"))}}});
  const auto high = ImportHigh(agg);
  ASSERT_SUCCESS(high.GetStatus());
  const auto& reduce = high.Instructions().back();
  const auto& bound = high.Cardinality(reduce.inputs[0].producer).upper_bound;
  using Scope = LambEvaluation::Scope;

  const auto effects = high.Effects(high.Instructions().size() - 1);

  ASSERT_TRUE(effects.needs_count_bound);
  EXPECT_TRUE(effects.CanDiscard(Scope::kWholeGroup, bound));
  EXPECT_FALSE(effects.CanDiscard(Scope::kRow, bound));
  EXPECT_FALSE(effects.CanDiscard(Scope::kWholeGroup));
  EXPECT_TRUE(effects.CanDiscard(Scope::kWholeGroup, INT64_MAX));
  EXPECT_FALSE(effects.CanDiscard(Scope::kWholeGroup, uint64_t{INT64_MAX} + 1));
}

TEST(HighProgramTest, BoundEffectsStayLocalToProgramAndActivation) {
  const auto input = Input("t");
  const auto safe =
      BinaryExpressionExp(ColumnValueExp("t.x"), BinaryOperation::kEquals,
                          ConstantValueExp(Value(5)));
  const auto high = ImportHigh(
      std::make_shared<SelectionPlan>(input, safe, input->GetStats()));
  ASSERT_SUCCESS(high.GetStatus());
  const auto code = high.Instructions();
  const auto id = code.size() - 1;
  ASSERT_EQ(code[id].op, HighOp::kFilter);
  const auto& schema = code[code[id].inputs.front().producer].schema;
  using Scope = LambEvaluation::Scope;

  LambOp rebound = code[id];
  rebound.predicate = FunctionCallExp("rand", {});
  auto edited = HighProgram::Tail(code.begin(), code.end());
  edited.back().predicate = BinaryExpressionExp(
      ColumnValueExp("t.x"), BinaryOperation::kDivide, ColumnValueExp("t.k"));
  const HighProgram changed(std::move(edited));

  ASSERT_SUCCESS(changed.GetStatus());
  EXPECT_TRUE(high.Effects(id).CanDiscard(Scope::kRow));
  EXPECT_TRUE(high.Effects(id, rebound, schema).volatile_call);
  EXPECT_TRUE(changed.Effects(id).may_raise);
  EXPECT_FALSE(changed.Effects(id).CanDiscard(Scope::kRow));
  EXPECT_TRUE(high.Effects(id, code[id], schema).CanDiscard(Scope::kRow));
}

TEST(HighProgramTest, FilterFactsRetainPotentiallyThrowingEvaluations) {
  const auto input = Input("t");
  const auto quotient = BinaryExpressionExp(
      ColumnValueExp("t.s"), BinaryOperation::kDivide, ColumnValueExp("t.k"));
  const auto checked = BinaryExpressionExp(quotient, BinaryOperation::kEquals,
                                           ConstantValueExp(Value(2)));
  const auto safe =
      BinaryExpressionExp(ColumnValueExp("t.x"), BinaryOperation::kEquals,
                          ConstantValueExp(Value(5)));
  const auto both = BinaryExpressionExp(safe, BinaryOperation::kAnd, checked);
  const auto first =
      std::make_shared<SelectionPlan>(input, both, input->GetStats());
  const auto second =
      std::make_shared<SelectionPlan>(first, both, first->GetStats());

  const auto high = ImportHigh(second);

  ASSERT_SUCCESS(high.GetStatus());
  const auto& residual = high.Instructions().back();
  EXPECT_TRUE(residual.reduced_filter);
  EXPECT_NE(high.Explain().find("R3=unproven"), std::string::npos);
  EXPECT_FALSE(residual.predicate_enforced);
  ASSERT_TRUE(residual.predicate);
  EXPECT_EQ(residual.predicate->ToString(), checked->ToString());
}

TEST(HighProgramTest, WorkerFilterCannotProveResidualByPrintedText) {
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create("filter_identity_" + RandomString()));
  const Schema schema(
      "t", {Column("x", ValueType::kInt64), Column("5", ValueType::kInt64)});
  {
    auto w = db->BeginContext();
    ASSERT_TRUE(db->CreateTable(w, schema).HasValue());
    ASSIGN_OR_ASSERT_FAIL(Table, t, db->GetTable(w, "t"));
    for (int v : {4, 5})
      ASSERT_TRUE(t.Insert(w.txn_, Row({Value(5), Value(v)})).HasValue());
    ASSERT_SUCCESS(w.PreCommit());
  }
  auto ctx = db->BeginReadOnlyContext();
  ASSIGN_OR_ASSERT_FAIL(Table, t, db->GetTable(ctx, "t"));
  auto scan = std::make_shared<FullScanPlan>(
      t, TableStatistics(schema).ScaleToRows(10000));
  auto equals = [](Expression rhs) {
    return BinaryExpressionExp(ColumnValueExp("t.x"), BinaryOperation::kEquals,
                               std::move(rhs));
  };
  const auto literal = equals(ConstantValueExp(Value(5)));
  const auto column = equals(ColumnValueExp("5"));
  ASSERT_EQ(literal->ToString(), column->ToString());
  auto first = std::make_shared<SelectionPlan>(scan, literal, scan->GetStats());
  auto second =
      std::make_shared<SelectionPlan>(first, column, first->GetStats());

  auto query = PipelineLowering::Bind(second, ctx);
  PipelineGraph graph;
  graph.requested_dop = 2;
  ASSERT_SUCCESS(PipelineLowering::LowerHigh(query, ctx, &graph));
  PipelineExecutor exec(&ctx, std::move(graph));
  DataChunk batch;

  ASSERT_EQ(exec.NextBatch(&batch), 1U);
  EXPECT_EQ(batch.ColumnAt(1).ValueAt(0), Value(5));
  EXPECT_EQ(exec.NextBatch(&batch), 0U);
  ASSERT_SUCCESS(exec.GetStatus());
}

TEST(HighProgramTest, SharedCteReplaysPartialBatchesAndIndependentWorkers) {
  const Schema schema("t", {Column("x", ValueType::kInt64)});
  for (bool spill : {false, true}) {
    PipelineContext ctx(nullptr, QueryMemoryGrant{}, 2);
    auto state = std::make_shared<OocSharedCteState>(schema);
    OocSharedCteSink sink(state);
    ASSERT_SUCCESS(sink.Init(&ctx, 2));
    for (size_t w = 0; w < 2; ++w) {
      DataChunk batch(schema);
      for (int x : {1, 2, 3})
        batch.Append(Row({Value(x + 3 * static_cast<int>(w))}));
      ASSERT_SUCCESS(TestConsumeChunk(sink, &ctx, w, batch));
    }
    if (spill) {
      ASSERT_SUCCESS(sink.OnSpillRequested(&ctx));
    }
    ASSERT_SUCCESS(sink.Combine(&ctx));
    OocSharedCteSource source(state);
    ASSERT_SUCCESS(source.Open(&ctx));

    for (int pass = 0; pass < 2; ++pass) {
      std::vector<int64_t> rows;
      DataChunk out;
      for (;;) {
        ASSIGN_OR_ASSERT_FAIL(bool, got, TestNextChunk(source, &ctx, &out, 2));
        if (!got) break;
        ASSERT_LE(out.Size(), 2U);
        for (size_t i = 0; i < out.Size(); ++i)
          rows.push_back(out.RowAt(i)[0].AsInt64());
      }
      EXPECT_EQ(rows, (std::vector<int64_t>{1, 2, 3, 4, 5, 6}));
      ASSERT_SUCCESS(source.Reset(&ctx));
    }
    ASSERT_TRUE(source.SupportsParallelPull());
    for (int pass = 0; pass < 2; ++pass) {
      ASSERT_SUCCESS(source.OpenParallel(&ctx, 2));
      for (size_t w : {1U, 0U}) {
        DataChunk out;
        ASSIGN_OR_ASSERT_FAIL(bool, got,
                              TestNextChunkParallel(source, &ctx, w, &out, 1));
        ASSERT_TRUE(got);
        EXPECT_EQ(out.RowAt(0)[0].AsInt64(), 1 + 3 * static_cast<int>(w));
      }
    }
  }
}

TEST(HighProgramTest, BoundInstructionsParticipateInBackwardDataFlow) {
  const Plan source = Input("t");
  HighProgram::Tail tail(3);
  auto& group = tail[0];
  group.op = HighOp::kReduce;
  group.schema = Schema("g", {Column("k", ValueType::kInt64),
                              Column("total", ValueType::kInt64)});
  auto spec = std::make_shared<LambReduceSpec>();
  group.attrs = spec;
  spec->groups.emplace_back("k", ColumnValueExp("t.k"));
  spec->outputs.emplace_back(
      "total",
      AggregateExpressionExp(AggregationType::kSum, ColumnValueExp("t.x")));
  tail[1].op = HighOp::kOrder;
  tail[1].schema = group.schema;
  tail[1].attrs.emplace<LambOrdering>().keys.push_back(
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

TEST(HighProgramTest, DerivedInputRejectsMissingReductionSpec) {
  LambOp group;
  group.op = HighOp::kReduce;
  auto derived = BindHighInput(Input("t"), {group});

  auto high = ImportHigh(derived);

  EXPECT_FALSE(high.GetStatus().ok());
}

TEST(HighProgramTest, DerivedInputCardinalityFollowsLiveRows) {
  const Schema schema("t", {Column("k", ValueType::kInt64)});
  const Table table(schema, 1);
  const auto column = [](size_t n) {
    return ColumnStats::FromRawParts(ValueType::kInt64, n, 0, n, {}, {}, {}, {},
                                     0.0);
  };
  LambOp slice;
  slice.op = HighOp::kSlice;
  slice.attrs = LambSlice{10, 0};
  slice.schema = schema;
  LambOp top;
  top.op = HighOp::kTopN;
  top.attrs = LambSlice{10, 0};
  top.schema = schema;
  LambOp order;
  order.op = HighOp::kOrder;
  order.schema = schema;
  order.attrs.emplace<LambOrdering>().keys.push_back(
      {{}, true, false, Collation::kBinary, 0});
  LambOp reduce;
  reduce.op = HighOp::kReduce;
  auto spec = std::make_shared<LambReduceSpec>();
  spec->groups = {{"k", ColumnValueExp("t.k")}};
  reduce.attrs = std::move(spec);
  reduce.schema = schema;
  LambOp widen;
  widen.op = HighOp::kWindow;
  widen.schema = Schema(
      "", {Column("k", ValueType::kInt64), Column("rn", ValueType::kInt64)});
  LambOp alias;
  alias.op = HighOp::kAlias;
  alias.attrs = std::make_shared<HighSource>();
  alias.schema = schema;
  // {analyzed rows, mutations, deletions}.
  for (const auto& [analyzed, mods, deleted] :
       std::vector<std::array<size_t, 3>>{
           {0, 16, 0}, {400, 380, 380}, {20, 380, 0}, {20, 0, 0}, {0, 0, 0}}) {
    SCOPED_TRACE(testing::Message()
                 << "analyzed=" << analyzed << " mods=" << mods);
    TableStatistics stats(schema);
    stats.Assign(analyzed, {column(analyzed)}, 0, true);
    stats.SetModificationCount(mods);
    stats.SetDeletedModificationCount(deleted);
    const size_t live = stats.LiveRows();
    const Plan scan = std::make_shared<FullScanPlan>(table, stats);
    const auto rows = [&](const LambOp& op) {
      return BindHighInput(scan, {op})->EmitRowCount();
    };

    EXPECT_EQ(scan->EmitRowCount(), live);
    EXPECT_EQ(rows(alias), live);
    EXPECT_EQ(rows(order), live);
    EXPECT_EQ(rows(widen), live);
    EXPECT_EQ(rows(reduce), live);
    EXPECT_EQ(rows(slice), std::min<size_t>(10, live));
    EXPECT_EQ(rows(top), std::min<size_t>(10, live));
    EXPECT_EQ(BindHighInput(scan, {order, slice})->EmitRowCount(),
              std::min<size_t>(10, live));
  }
}

TEST(HighProgramTest, DerivedInputReleasesPlanAndRebasesNestedOperands) {
  Plan producer = Input("t");
  std::weak_ptr<PlanBase> prior = producer;
  LambOp project;
  project.op = HighOp::kMap;
  project.columns.emplace_back("v", ColumnValueExp("t.x"));
  project.schema = Schema("", {Column("v", ValueType::kInt64)});
  LambOp take;
  take.op = HighOp::kSlice;
  take.attrs = LambSlice{1, 0};
  take.schema = project.schema;
  auto input = BindHighInput(producer, {project, take});
  const auto shared_id = input->ResourceId();
  producer.reset();
  ASSERT_TRUE(prior.expired());
  EXPECT_EQ(input->AccessRowCount(), 3U);
  EXPECT_EQ(input->EmitRowCount(), 1U);
  LambOp alias;
  alias.op = HighOp::kAlias;
  alias.attrs = std::make_shared<HighSource>();
  alias.schema = project.schema;
  auto left = BindHighInput(input, {alias});
  auto right = BindHighInput(input, {alias});
  prior = input;
  input.reset();
  ASSERT_TRUE(prior.expired());

  const auto program = ImportHigh(std::make_shared<SetOperationPlan>(
      std::vector<Plan>{left, right}, SetOperationKind::kUnionAll));

  ASSERT_SUCCESS(program.GetStatus());
  const auto code = program.Instructions();
  ASSERT_EQ(code.size(), 6U);
  EXPECT_EQ(code[0].op, HighOp::kValues);
  EXPECT_EQ(code[1].op, HighOp::kMap);
  EXPECT_EQ(code[2].op, HighOp::kSlice);
  EXPECT_EQ(code[2].resource_id, shared_id);
  EXPECT_EQ(code[3].inputs.at(0).producer, 2U);
  EXPECT_EQ(code[4].inputs.at(0).producer, 2U);
  EXPECT_EQ(code[5].op, HighOp::kSet);
}

TEST(HighProgramTest, SetInputsShareOneNumberingAndColumnLifetime) {
  const auto high = [] {
    auto input = Input("t");
    auto branch = [&](const char* column) {
      LambOp project;
      project.op = HighOp::kMap;
      project.columns.emplace_back("v", ColumnValueExp(column));
      project.schema = Schema("", {Column("v", ValueType::kInt64)});
      return BindHighInput(input, {std::move(project)});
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
  EXPECT_EQ(code[3].op, HighOp::kSet);
  EXPECT_EQ(code[3].inputs.at(0).producer, 1U);
  EXPECT_EQ(code[3].inputs.at(1).producer, 2U);
}

TEST(HighProgramTest, SetOperationOwnsItsOrderAndRejectsSortPayload) {
  const auto source = Input("t");
  LambOp node;
  node.op = HighOp::kSet;
  node.schema = source->GetSchema();
  auto& set = node.attrs.emplace<LambSet>();
  set.operation = SetOperationKind::kExceptAll;
  set.keys.push_back({ColumnValueExp("t.k"), true, false, Collation::kNone});

  const auto high = ImportHigh(source, {node});

  ASSERT_SUCCESS(high.GetStatus());
  const auto& result = high.Instructions().back();
  ASSERT_NE(result.Set(), nullptr);
  EXPECT_EQ(result.Set()->operation, SetOperationKind::kExceptAll);
  EXPECT_EQ(result.OrderKeys().front().column_slot, 0U);
  set.operation = static_cast<SetOperationKind>(255);
  EXPECT_FALSE(ImportHigh(source, {node}).Valid());
  node.attrs.emplace<LambOrdering>();
  EXPECT_FALSE(ImportHigh(source, {node}).Valid());
}

TEST(HighProgramTest, RejectsInconsistentSetInputWidthBeforeLowering) {
  LambOp node;
  node.op = HighOp::kSet;
  node.attrs.emplace<LambSet>();
  node.schema = Schema("", {Column("v", ValueType::kInt64)});

  auto high = ImportHigh(Input("t"), {node});

  EXPECT_EQ(high.GetStatus().GetCode(), StatusCode::kInvalidArgument);
}

TEST(HighProgramTest, IndependentCallsReuseOneCteProducerPerExecution) {
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create("siblings_" + RandomString()));
  const ScopeExit cleanup([&] { db->DeleteAll(); });
  auto ctx = db->BeginReadOnlyContext();
  auto values = std::make_shared<ValuesPlan>(
      Schema("inner", {Column("v", ValueType::kInt64)}),
      std::vector<Row>{Row({Value(42)})});
  auto alias = std::make_shared<RelationRenamePlan>(values, "c", "inner");
  alias->SetSharedCte(true);
  PipelineContext::SubqueryExecuteFn scope;
  scope.bind = [&](TransactionContext&, const SelectStatement&, HighRegion&,
                   const Schema&,
                   HighRegionScope&) -> StatusOr<std::shared_ptr<HighProgram>> {
    LambOp select;
    select.op = HighOp::kFilter;
    select.schema = alias->GetSchema();
    select.predicate =
        BinaryExpressionExp(ColumnValueExp("v"), BinaryOperation::kGreaterThan,
                            ConstantValueExp(Value(0)));
    return std::make_shared<HighProgram>(ImportHigh(alias, {select}));
  };
  LambOp first, second;
  first.op = second.op = HighOp::kMap;
  first.schema = second.schema = Schema("", {Column("v", ValueType::kInt64)});
  first.columns.emplace_back(
      "v", QueryExpressionExp(std::make_shared<SelectStatement>()));
  second.columns.emplace_back(
      "v", BinaryExpressionExp(
               ColumnValueExp("v"), BinaryOperation::kAdd,
               QueryExpressionExp(std::make_shared<SelectStatement>())));
  auto query =
      PipelineLowering::Bind(Input("t"), ctx, {}, {first, second}, scope);

  ASSERT_SUCCESS(query.program.GetStatus());
  const auto code = query.program.Instructions();
  HighProgram::Tail broken(code.begin(), code.end());
  std::vector<size_t> selections;
  for (size_t i = 0; i < code.size(); ++i) {
    if (!code[i].FilterStage()) continue;
    EXPECT_EQ(code[i].Stage()->domain, code[i].inputs.front().Rows());
    selections.push_back(i);
  }
  ASSERT_EQ(selections.size(), 2U);
  // Both CTE consumers produce a single row of the same schema. Each
  // selection must still refer to the input of its own region.
  broken[selections.back()].Stage()->domain =
      code[selections.front()].Stage()->domain;
  EXPECT_FALSE(VerifyLamb(broken, query.program.Output()).ok());

  PipelineGraph graph;
  ASSERT_SUCCESS(PipelineLowering::LowerHigh(query, ctx, &graph));
  ASSERT_NE(graph.subquery_executor.calls, nullptr);
  const auto& calls = graph.subquery_executor.calls->entries;
  ASSERT_EQ(calls.size(), 2U);
  size_t producers = 0;
  for (const auto& entry : calls) {
    ASSERT_NE(entry.target, nullptr);
    ASSERT_EQ(entry.target->shared_cte_states.size(), 1U);
    auto id = entry.target->shared_cte_states.begin()->first;
    entry.target->state_plan->initialize.push_back(
        {id, [&](PipelineSlots&) { ++producers; }});
  }

  PipelineExecutor exec(&ctx, std::move(graph));
  Row row;
  for (size_t i = 0; i < 3; ++i) {
    ASSERT_TRUE(exec.Next(&row, nullptr));
    EXPECT_EQ(row, Row({Value(84)}));
  }
  EXPECT_FALSE(exec.Next(&row, nullptr));
  ASSERT_SUCCESS(exec.GetStatus());
  EXPECT_EQ(producers, 1U);
  ASSERT_SUCCESS(ctx.Abort());
}

TEST(HighProgramTest, IndependentRegionKeepsItsOwnWorkerRequest) {
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create("independent_" + RandomString()));
  const ScopeExit cleanup([&] { db->DeleteAll(); });
  auto ctx = db->BeginReadOnlyContext();
  LambOp caller;
  caller.op = HighOp::kMap;
  caller.schema = Schema("", {Column("v", ValueType::kInt64)});
  caller.columns.emplace_back(
      "v", QueryExpressionExp(std::make_shared<SelectStatement>()));
  PipelineContext::SubqueryExecuteFn scope;
  scope.bind = [](TransactionContext&, const SelectStatement&,
                  HighRegion& region, const Schema&,
                  HighRegionScope&) -> StatusOr<std::shared_ptr<HighProgram>> {
    region.requested_dop = 3;
    auto scalar = std::make_shared<ValuesPlan>(
        Schema("inner", {Column("v", ValueType::kInt64)}),
        std::vector<Row>{Row({Value(42)})});
    return std::make_shared<HighProgram>(ImportHigh(scalar));
  };
  auto query = PipelineLowering::Bind(Input("t"), ctx, {}, {caller}, scope);

  const auto code = query.program.Instructions();
  ASSERT_EQ(code.size(), 3U);
  EXPECT_EQ(code[0].origin, (LambOrigin{0, 0}));
  EXPECT_EQ(code[2].origin, (LambOrigin{1, 0}));
  EXPECT_EQ(query.program.Cardinality(2).rows, 1U);
  EXPECT_EQ(query.program.Cardinality(1).rows, 3U);
  EXPECT_NE(query.program.Explain().find("origin=1.0 rows_est=1"),
            std::string::npos);

  PipelineGraph graph;
  ASSERT_SUCCESS(PipelineLowering::LowerHigh(query, ctx, &graph));

  EXPECT_EQ(graph.requested_dop, 1U);
  ASSERT_NE(graph.subquery_executor.calls, nullptr);
  const auto& calls = graph.subquery_executor.calls->entries;
  ASSERT_EQ(calls.size(), 1U);
  ASSERT_NE(calls.front().target, nullptr);
  EXPECT_EQ(calls.front().target->requested_dop, 3U);
  PipelineExecutor exec(&ctx, std::move(graph));
  Row row;
  for (size_t i = 0; i < 3; ++i) {
    ASSERT_TRUE(exec.Next(&row, nullptr));
    EXPECT_EQ(row, Row({Value(42)}));
  }
  EXPECT_FALSE(exec.Next(&row, nullptr));
  ASSERT_SUCCESS(exec.GetStatus());
  ASSERT_SUCCESS(ctx.Abort());
}

TEST(HighProgramTest, MaskedCallUsesBoundRegionOnlyForLiveRows) {
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create("masked_" + RandomString()));
  const ScopeExit cleanup([&] { db->DeleteAll(); });
  auto ctx = db->BeginReadOnlyContext();
  using B = BinaryOperation;
  for (const auto op : {B::kAnd, B::kOr}) {
    LambOp caller;
    caller.op = HighOp::kMap;
    caller.schema = Schema("", {Column("v", ValueType::kInt64)});
    const auto guard = BinaryExpressionExp(
        ColumnValueExp("t.k"), op == B::kOr ? B::kEquals : B::kNotEquals,
        ConstantValueExp(Value(1)));
    caller.columns.emplace_back(
        "v", BinaryExpressionExp(
                 guard, op,
                 QueryExpressionExp(std::make_shared<SelectStatement>())));
    PipelineContext::SubqueryExecuteFn scope;
    scope.bind =
        [&](TransactionContext&, const SelectStatement&, HighRegion& region,
            const Schema&,
            HighRegionScope&) -> StatusOr<std::shared_ptr<HighProgram>> {
      region.captures.push_back(2);
      HighProgram::Tail body(2);
      body[0].op = HighOp::kDummyScan;
      body[1].op = HighOp::kMap;
      body[1].schema = caller.schema;
      body[1].inputs = {{0, {}, {}}};
      // Inactive rows would return -3 and -1, neither a legal BOOL.
      body[1].columns.emplace_back(
          "v", BinaryExpressionExp(
                   std::make_shared<ParameterSlot>(region.capture_base,
                                                   ValueType::kInt64, nullptr),
                   B::kSubtract, ConstantValueExp(Value(8))));
      return std::make_shared<HighProgram>(std::move(body));
    };

    auto query = PipelineLowering::Bind(Input("t"), ctx, {}, {caller}, scope);
    ASSERT_SUCCESS(query.program.GetStatus());
    auto code = query.program.Instructions();
    ASSERT_TRUE(code[1].ProjectionStage());
    EXPECT_EQ(code[1].ProjectionStage()->masked_call, op);
    EXPECT_EQ(query.program.Explain().find("guard=flat_i64"),
              std::string::npos);
    EXPECT_EQ(code[1].ResultType(1), LambType::kVec);
    HighProgram::Tail broken(code.begin(), code.end());
    broken[1].regions.front().captures.clear();
    EXPECT_FALSE(VerifyLamb(broken, query.program.Output()).ok());
    PipelineGraph graph;
    ASSERT_SUCCESS(PipelineLowering::LowerHigh(query, ctx, &graph));
    PipelineExecutor exec(&ctx, std::move(graph));
    Row row;
    for (int i = 0; i < 3; ++i) {
      ASSERT_TRUE(exec.Next(&row, nullptr));
      if (i == 2 && op == B::kAnd)
        EXPECT_TRUE(row[0].IsNull());
      else
        EXPECT_EQ(row[0], Value(op == B::kOr));
    }
    EXPECT_FALSE(exec.Next(&row, nullptr));
    ASSERT_SUCCESS(exec.GetStatus());
  }
  ASSERT_SUCCESS(ctx.Abort());
}

TEST(HighProgramTest, MaskedCallPreservesSelectionAndFirstError) {
  const ScopedEnvVar sync_jit("TINYLAMB_JIT_SYNC", "1");
  const ScopedEnvVar eager_jit("TINYLAMB_JIT_THRESHOLD_ROWS", "1");
  struct Calls : EvaluationContext {
    std::vector<int64_t> seen;
    StatusOr<std::vector<Value>> RunSubquery(const SelectStatement&,
                                             const Row* row) override {
      auto key = (*row)[1].AsInt64();
      seen.push_back(key);
      if (key == 3) return std::vector<Value>{Value(0), Value(1)};
      return std::vector<Value>{Value(key)};
    }
    const AggregateResultMap* CurrentAggregates() const override {
      return nullptr;
    }
    Status GetOrAddFunction(std::string_view, int) override {
      return Status::kSuccess;
    }
  } calls;
  ScopedThreadEvaluationContext scoped(&calls);
  const Schema schema(
      "t", {Column("k", ValueType::kInt64), Column("v", ValueType::kInt64)});
  const auto guard =
      BinaryExpressionExp(ColumnValueExp("t.k"), BinaryOperation::kEquals,
                          ConstantValueExp(Value(1)));
  const auto expr = BinaryExpressionExp(
      guard, BinaryOperation::kOr,
      QueryExpressionExp(std::make_shared<SelectStatement>()));
  auto stage = std::make_shared<LambProjectionStage>();
  stage->masked_call = BinaryOperation::kOr;
  ProjectOp op({{"x", expr}}, schema, stage);
  DataChunk input(schema), output;
  input.Append(Row({Value(1), Value(3)}));
  input.Append(Row({Value(), Value(0)}));
  input.Append(Row({Value(0), Value(1)}));
  input.Append(Row({Value(0), Value(2)}));
  input.Append(Row({Value(0), Value(3)}));
  input.SetPositionAt(1, RowPosition{4, 2});
  input.SetSelection(std::array<uint32_t, 4>{1, 0, 2, 1});
  bool exhausted = false;
  PipelineContext ctx(nullptr, QueryMemoryGrant{});

  ASSERT_SUCCESS(TestProcessChunk(op, &ctx, input, &output, &exhausted));

  EXPECT_EQ(calls.seen, (std::vector<int64_t>{0, 1, 0}));
  ASSERT_EQ(output.Size(), 4U);
  EXPECT_TRUE(output.RowAt(0)[0].IsNull());
  EXPECT_EQ(output.RowAt(1)[0], Value(1));
  EXPECT_EQ(output.RowAt(2)[0], Value(1));
  EXPECT_TRUE(output.RowAt(3)[0].IsNull());
  EXPECT_EQ(output.PositionAt(3), RowPosition(4, 2));
  EXPECT_EQ(ctx.lamb_project_jit_batches.load(),
            StageEvalEnabled() && JitInt64Kernels::Available() ? 1U : 0U);
  std::ostringstream explain;
  op.DumpExplain(explain, 0);
  if (StageEvalEnabled())
    EXPECT_NE(explain.str().find("lamb_masked_call_batches=1"),
              std::string::npos);
  calls.seen.clear();
  input.SetSelection(std::array<uint32_t, 2>{3, 4});
  const auto error = TestProcessChunk(op, &ctx, input, &output, &exhausted);
  EXPECT_EQ(error.GetCode(), StatusCode::kInvalidArgument);
  EXPECT_TRUE(output.Empty());
  EXPECT_EQ(calls.seen, (std::vector<int64_t>{2}));
  calls.seen.clear();
  input.SetSelection(std::array<uint32_t, 1>{4});
  ProjectOp next({{"x", expr}}, schema, stage);
  const auto multiple =
      TestProcessChunk(next, &ctx, input, &output, &exhausted);
  EXPECT_EQ(multiple.GetCode(), StatusCode::kInvalidArgument);
  EXPECT_NE(std::string(ToString(multiple)).find("more than one row"),
            std::string::npos);
  EXPECT_TRUE(output.Empty());
  EXPECT_EQ(calls.seen, (std::vector<int64_t>{3}));
}

TEST(HighProgramTest, CorrelatedRegionRetainsOnlyCapturedColumnsAfterBinding) {
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create("region_" + RandomString()));
  const ScopeExit cleanup([&] { db->DeleteAll(); });
  auto ctx = db->BeginReadOnlyContext();
  size_t binds = 0;
  auto query = [&] {
    LambOp caller;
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
    auto mixed = std::make_shared<ProjectionPlan>(
        Input("t"),
        std::vector<NamedExpression>{{"unused", ConstantValueExp(Value(42))},
                                     {"s", ColumnName("t.s")},
                                     {"x", ColumnName("t.x")}});
    return PipelineLowering::Bind(mixed, ctx, {}, {caller}, scope);
  }();

  ASSERT_SUCCESS(query.program.GetStatus());
  const auto code = query.program.Instructions();
  ASSERT_EQ(code.size(), 5U);
  EXPECT_EQ(query.program.Output().producer, 2U);
  EXPECT_EQ(code[0].live, HighProgram::Mask({0, 0, 1}));
  EXPECT_EQ(code[1].live, HighProgram::Mask({0, 0, 1}));
  EXPECT_FALSE(code[1].ProjectionStage());
  EXPECT_EQ(code[2].regions.at(0).root, 4U);
  EXPECT_EQ(code[4].inputs.at(0).producer, 3U);
  for (int run = 0; run < 2; ++run) {
    PipelineGraph graph;
    ASSERT_SUCCESS(PipelineLowering::LowerHigh(query, ctx, &graph));
    ASSERT_NE(graph.subquery_executor.calls, nullptr);
    ASSERT_EQ(graph.subquery_executor.calls->entries.size(), 1u);
    const auto& call = graph.subquery_executor.calls->entries.front();
    ASSERT_NE(call.target, nullptr);
    const auto body = call.target;
    EXPECT_EQ(body->requested_dop, 1U);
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
    LambOp input;
    input.schema = schema;
    if (call.kind == HighRegion::Kind::kAnchor) {
      input.op = HighOp::kValues;
      input.attrs = std::make_shared<const std::vector<Row>>(
          std::vector<Row>{Row({Value(1)})});
      return std::make_shared<HighProgram>(HighProgram::Tail{input});
    }
    input.op = HighOp::kDelta;
    input.label = call.work_table;
    LambOp sort;
    sort.op = HighOp::kOrder;
    sort.schema = schema;
    sort.attrs.emplace<LambOrdering>().keys.push_back(
        {ColumnValueExp("r.n"), true, true, Collation::kNone});
    sort.inputs = {{0, {}, {}}};
    return std::make_shared<HighProgram>(HighProgram::Tail{input, sort});
  };
  PipelineGraph graph;
  {
    auto high = PipelineLowering::Bind(plan, ctx, {}, {}, scope);
    ASSERT_SUCCESS(high.program.GetStatus());
    const auto view = high.program.Instructions();
    HighProgram::Tail code(view.begin(), view.end());
    auto delta = std::ranges::find(code, HighOp::kDelta, &LambOp::op);
    ASSERT_NE(delta, code.end());
    ASSERT_TRUE(delta->Feedback());
    EXPECT_EQ(delta->Feedback()->loop, high.program.Output().producer);
    ASSERT_SUCCESS(VerifyLamb(code, high.program.Output()));

    delta->schema = Schema("r", {Column("n", ValueType::kDouble)});
    EXPECT_FALSE(VerifyLamb(code, high.program.Output()).ok());
    delta->schema = schema;
    delta->attrs = std::monostate{};
    EXPECT_FALSE(VerifyLamb(code, high.program.Output()).ok());

    ASSERT_SUCCESS(PipelineLowering::LowerHigh(high, ctx, &graph));
  }
  ASSERT_EQ(graph.loops.size(), 1u);
  ASSERT_EQ(graph.loops.front()->steps.size(), 1u);
  const auto& step = graph.loops.front()->steps.front().call;
  ASSERT_NE(step.target, nullptr);
  ASSERT_EQ(step.target->stages.size(), 2u);
  ASSERT_EQ(step.target->batches.size(), 2u);
  const auto* batches = step.target->batches.data();
  const auto completion = step.target->stages.front().completion;
  ASSERT_TRUE(completion);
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
    EXPECT_EQ(step.target->batches.data(), batches);
    EXPECT_EQ(writer->RequiredReady(), LambValue::ReadyAfter(completion));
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
  tail[0].attrs.emplace<LambOrdering>().keys.push_back(
      {{}, false, std::nullopt, Collation::kNone, 2});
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

TEST(HighProgramTest, OuterJoinSizingFollowsRefreshedPreservedInputs) {
  for (auto kind : {JoinKind::kLeftOuter, JoinKind::kRightOuter,
                    JoinKind::kFullOuter, JoinKind::kInner}) {
    auto right = std::make_shared<ValuesPlan>(
        Schema("b", {Column("k", ValueType::kInt64)}),
        std::vector<Row>{Row({Value(1)}), Row({Value(2)})});
    const auto high = ImportHigh(std::make_shared<ProductPlan>(
        Input("a"), std::vector<ColumnName>{ColumnName("a.k")}, right,
        std::vector<ColumnName>{ColumnName("b.k")}, kind));
    ASSERT_SUCCESS(high.GetStatus());
    HighProgram::Tail code(high.Instructions().begin(),
                           high.Instructions().end());
    code.back().planned_rows = 1;

    LambEditor edit(std::move(code));
    ASSERT_SUCCESS(edit.GetStatus());
    const auto& output = edit.Cardinalities().back();

    EXPECT_EQ(output.rows, kind == JoinKind::kInner        ? 1U
                           : kind == JoinKind::kRightOuter ? 2U
                                                           : 3U);
    EXPECT_EQ(output.upper_bound, 6U);
    EXPECT_EQ(output.basis, kind == JoinKind::kInner
                                ? LambCardinality::Basis::kStatistics
                                : LambCardinality::Basis::kDerived);
  }
}

TEST(HighProgramTest, CardinalityInvalidatesAfterEditAndRebindsAggregate) {
  const auto original = ImportHigh(Input("t"));
  HighProgram::Tail nodes(4);
  nodes[0] = original.Instructions()[0];
  nodes[1] = nodes[0];
  nodes[1].attrs = std::make_shared<const std::vector<Row>>();
  nodes[2].op = HighOp::kSlice;
  nodes[2].schema = nodes[0].schema;
  nodes[2].attrs = LambSlice{std::nullopt, 1};
  nodes[2].inputs = {{0, {}, {}}};
  nodes[3].op = HighOp::kReduce;
  nodes[3].schema = Schema("", {Column("total", ValueType::kInt64)});
  auto spec = std::make_shared<LambReduceSpec>();
  spec->group_domain = 10;
  nodes[3].attrs = spec;
  spec->outputs.emplace_back(
      "total",
      AggregateExpressionExp(AggregationType::kSum, ColumnValueExp("t.x")));
  nodes[3].inputs = {{2, {}, {}}};
  LambEditor editor(std::move(nodes));
  ASSERT_SUCCESS(editor.GetStatus());
  ASSERT_EQ(editor.Cardinalities()[2].rows, 2U);
  ASSERT_FALSE(editor.ReplaceOperand({2, 0}, 3).ok());
  ASSERT_EQ(editor.Cardinalities()[2].rows, 2U);

  ASSERT_SUCCESS(editor.ReplaceOperand({2, 0}, 1));
  ASSERT_TRUE(editor.Cardinalities()[2].KnownEmpty());
  const auto high = std::move(editor).Finish();

  ASSERT_SUCCESS(high.GetStatus());
  EXPECT_EQ(high.Cardinality(0).rows, 3U);
  EXPECT_EQ(high.Cardinality(2).access_rows, 0U);
  EXPECT_EQ(high.Cardinality(3).basis, LambCardinality::Basis::kExact);
  EXPECT_EQ(high.Cardinality(3).rows, 1U);
  EXPECT_EQ(high.Instructions()[3].Reduction()->input_rows, 0U);
  EXPECT_EQ(high.Instructions()[3].ReduceSpec()->group_domain, 0U);
  EXPECT_EQ(spec->group_domain, 10U);
}

TEST(HighProgramTest, DuplicateFiltersPreserveEstimateButKeepResidual) {
  auto build = [](bool residual) {
    HighProgram::Tail nodes(4);
    nodes[0].op = HighOp::kDelta;
    nodes[0].label = "recursive";
    nodes[0].schema = Input("t")->GetSchema();
    nodes[0].access_rows = 10000;
    const auto predicate =
        BinaryExpressionExp(ColumnValueExp("t.x"), BinaryOperation::kEquals,
                            ConstantValueExp(Value(5)));
    for (size_t i = 1; i <= 2; ++i) {
      nodes[i].op = HighOp::kFilter;
      nodes[i].inputs = {{i - 1, {}, {}}};
      nodes[i].schema = nodes[0].schema;
      nodes[i].predicate = predicate;
      nodes[i].planned_rows = i == 1 ? 6000 : 35;
    }
    if (residual)
      nodes[2].predicate = BinaryExpressionExp(
          predicate, BinaryOperation::kAnd,
          BinaryExpressionExp(ColumnValueExp("t.s"), BinaryOperation::kEquals,
                              ConstantValueExp(Value(2))));
    nodes[3].op = HighOp::kReduce;
    nodes[3].inputs = {{2, {}, {}}};
    nodes[3].schema = Schema("", {Column("k", ValueType::kInt64)});
    auto spec = std::make_shared<LambReduceSpec>();
    spec->groups.emplace_back("k", ColumnValueExp("t.k"));
    nodes[3].attrs = std::move(spec);
    LambEditor edit(std::move(nodes));
    EXPECT_EQ(edit.Cardinalities()[2].rows, 35U);
    return std::move(edit).Finish();
  };

  const auto repeated = build(false);
  const auto partial = build(true);

  ASSERT_SUCCESS(repeated.GetStatus());
  EXPECT_EQ(repeated.Cardinality(2).rows, 6000U);
  EXPECT_EQ(repeated.Cardinality(2).access_rows, 10000U);
  EXPECT_EQ(repeated.Instructions()[3].Reduction()->input_rows, 6000U);
  EXPECT_EQ(repeated.Cardinality(2).basis, LambCardinality::Basis::kDerived);
  EXPECT_FALSE(repeated.Cardinality(2).upper_bound.has_value());
  ASSERT_SUCCESS(partial.GetStatus());
  EXPECT_TRUE(partial.Instructions()[2].predicate);
  EXPECT_FALSE(partial.Cardinality(2).rows.has_value());
  EXPECT_FALSE(partial.Cardinality(2).KnownEmpty());
  EXPECT_EQ(partial.Instructions()[3].Reduction()->input_rows, 0U);
}

TEST(HighProgramTest, ResidualUsesOnlyIndependentSelectivity) {
  const Schema schema(
      "t", {Column("k", ValueType::kInt64), Column("s", ValueType::kInt64)});
  std::vector<Row> rows;
  rows.reserve(10000);
  for (int64_t i = 0; i < 10000; ++i) {
    rows.emplace_back(Row({Value(1), Value((i % 2) + 2)}));
  }
  auto input = std::make_shared<ValuesPlan>(schema, std::move(rows));
  auto key =
      BinaryExpressionExp(ColumnValueExp("t.k"), BinaryOperation::kEquals,
                          ConstantValueExp(Value(1)));
  auto residual =
      BinaryExpressionExp(ColumnValueExp("t.s"), BinaryOperation::kEquals,
                          ConstantValueExp(Value(2)));
  auto first = std::make_shared<SelectionPlan>(input, key, input->GetStats());
  auto both = std::make_shared<SelectionPlan>(
      first, BinaryExpressionExp(key, BinaryOperation::kAnd, residual),
      first->GetStats());
  const auto expected = first->GetStats().Filter(schema, residual).Rows();

  auto program = ImportHigh(both);

  ASSERT_SUCCESS(program.GetStatus());
  ASSERT_GT(expected, 0U);
  ASSERT_LT(expected, first->EmitRowCount());
  EXPECT_TRUE(program.Instructions()[2].reduced_filter);
  EXPECT_EQ(program.Cardinality(2).rows, expected);
  EXPECT_EQ(program.Cardinality(2).basis, LambCardinality::Basis::kDerived);
}

TEST(HighProgramTest, RemovedPredicateRefreshesGroupedDomainsAcrossMaps) {
  const auto schema = Input("t")->GetSchema();
  StreamingStatsCollector collector(schema);
  for (int i = 0; i < 100; ++i)
    collector.AddRow(
        Row({i % 2 ? Value(1) : Value(), Value(5), Value(i % 10)}));
  TableStatistics stats(schema);
  stats.Assign(100, collector.FinishStats());
  const Schema keys(
      "p", {Column("a", ValueType::kInt64), Column("b", ValueType::kInt64)});
  HighProgram::Tail nodes(7);
  nodes[0].op = HighOp::kDelta;
  nodes[0].schema = schema;
  nodes[0].label = "recursive";
  auto condition =
      BinaryExpressionExp(ColumnValueExp("t.s"), BinaryOperation::kEquals,
                          ConstantValueExp(Value(5)));
  for (size_t i : {1U, 2U}) {
    nodes[i].op = HighOp::kFilter;
    nodes[i].schema = schema;
    nodes[i].inputs = {{i - 1, {}, {}}};
    nodes[i].predicate = condition;
    nodes[i].planned_rows = i == 1 ? 100 : 2;
  }
  nodes[3].op = HighOp::kMap;
  nodes[3].schema = keys;
  nodes[3].inputs = {{2, {}, {}}};
  nodes[3].columns.emplace_back("a", ColumnValueExp("t.x"));
  nodes[3].columns.emplace_back("b", ColumnValueExp("t.k"));
  nodes[4].op = HighOp::kAlias;
  nodes[4].schema = keys;
  nodes[4].attrs = std::make_shared<HighSource>();
  nodes[4].inputs = {{3, {}, {}}};
  auto spec = std::make_shared<LambReduceSpec>();
  spec->groups.emplace_back("a", ColumnValueExp("p.a"));
  spec->groups.emplace_back("b", ColumnValueExp("p.b"));
  spec->group_domain = 2;
  nodes[5].op = HighOp::kReduce;
  nodes[5].inputs = {{4, {}, {}}};
  nodes[5].attrs = spec;
  nodes[5].schema = keys;
  nodes[5].planned_rows = 2;
  nodes[6] = nodes[5];
  auto having = std::make_shared<LambReduceSpec>(*spec);
  having->having = ConstantValueExp(Value(true));
  nodes[6].attrs = having;

  auto high = LambEditor(nodes, {{2, stats}}).Finish();

  ASSERT_SUCCESS(high.GetStatus());
  ASSERT_EQ(high.Cardinality(4).rows, 100U);
  // ceil(10 * sqrt(2)), including the NULL group in k.
  EXPECT_EQ(high.Cardinality(5).rows, 15U);
  EXPECT_EQ(high.Cardinality(5).basis, LambCardinality::Basis::kDerived);
  EXPECT_EQ(high.Instructions()[5].Reduction()->input_rows, 100U);
  EXPECT_EQ(high.Instructions()[5].ReduceSpec()->group_domain, 15U);
  EXPECT_EQ(spec->group_domain, 2U);
  EXPECT_EQ(high.Cardinality(6).rows, 2U);

  LambEditor rebound(nodes, {{2, stats}});
  ASSERT_SUCCESS(rebound.ReplaceOperand({3, 0}, 1));
  const auto fresh = std::move(rebound).Finish();
  ASSERT_SUCCESS(fresh.GetStatus());
  EXPECT_FALSE(fresh.Cardinality(5).rows);
  EXPECT_EQ(fresh.Instructions()[5].ReduceSpec()->group_domain, 0U);

  auto unknown =
      LambEditor(nodes, {{2, TableStatistics(schema).ScaleToRows(100)}})
          .Finish();
  ASSERT_SUCCESS(unknown.GetStatus());
  EXPECT_EQ(unknown.Cardinality(5).rows, 2U);

  auto residual =
      BinaryExpressionExp(ColumnValueExp("t.x"), BinaryOperation::kLessThan,
                          ConstantValueExp(Value(4)));
  nodes[2].predicate =
      BinaryExpressionExp(condition, BinaryOperation::kAnd, residual);
  const auto filtered = stats.Filter(schema, residual);
  auto partial = LambEditor(nodes, {{2, stats}}).Finish();
  ASSERT_SUCCESS(partial.GetStatus());
  ASSERT_LT(filtered.Rows(), 100U);
  EXPECT_EQ(partial.Cardinality(4).rows, filtered.Rows());
  EXPECT_EQ(
      partial.Cardinality(5).rows,
      static_cast<size_t>(std::ceil(filtered.EstimateDistinctRows({2, 0}))));

  nodes[2].predicate = residual;
  auto selective = LambEditor(nodes, {{2, stats}}).Finish();
  ASSERT_SUCCESS(selective.GetStatus());
  EXPECT_EQ(selective.Cardinality(4).rows, 2U);
  EXPECT_EQ(selective.Cardinality(5).rows, 2U);
}

TEST(HighProgramTest, SortDemandPreservesBothOffsetsAcrossSpill) {
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create("sort_demand_" + RandomString()));
  const ScopeExit cleanup([&] { db->DeleteAll(); });
  auto tx = db->BeginReadOnlyContext();
  std::vector<Row> input;
  for (int64_t i = 0; i < 2050; ++i) {
    input.emplace_back(Row({i % 2 ? Value(1) : Value(), Value(2), Value(i)}));
  }
  auto source =
      std::make_shared<ValuesPlan>(Input("t")->GetSchema(), std::move(input));
  const auto pred =
      BinaryExpressionExp(ColumnValueExp("t.s"), BinaryOperation::kEquals,
                          ConstantValueExp(Value(2)));
  auto before =
      std::make_shared<SelectionPlan>(source, pred, source->GetStats());
  auto sorted = std::make_shared<TopNPlan>(
      before,
      std::vector<TopNKey>{{.expression = ColumnValueExp("t.k"),
                            .ascending = true,
                            .nulls_first = true},
                           {.expression = ColumnValueExp("t.x"),
                            .ascending = false,
                            .nulls_first = false}},
      1500, 10);
  auto after =
      std::make_shared<SelectionPlan>(sorted, pred, sorted->GetStats());
  Plan plan = std::make_shared<LimitPlan>(after, 3, 5);

  const auto high = ImportHigh(plan);
  ASSERT_SUCCESS(high.GetStatus());
  const auto* filter = FindInstruction(high, after.get());
  ASSERT_TRUE(filter);
  EXPECT_TRUE(filter->predicate_enforced);
  EXPECT_FALSE(filter->predicate);
  const auto* order = FindInstruction(high, sorted.get());
  ASSERT_NE(order, nullptr);
  ASSERT_TRUE(order->TopN());
  EXPECT_EQ(order->TopN()->limit, 8U);
  EXPECT_EQ(order->TopN()->offset, 10U);

  HighProgram::Tail copy(high.Instructions().begin(),
                         high.Instructions().end());
  copy.back().attrs = LambSlice{5, 7};
  const HighProgram rebound(std::move(copy));
  ASSERT_SUCCESS(rebound.GetStatus());
  const auto* changed = FindInstruction(rebound, sorted.get());
  ASSERT_TRUE(changed && changed->TopN());
  EXPECT_EQ(changed->TopN()->limit, 12U);
  EXPECT_EQ(changed->TopN()->offset, 10U);

  auto& budget = ProcessMemoryBudget::Global();
  const ScopeExit restore([&] { budget.SetTestAlwaysSpill(false); });
  for (bool spill : {false, true}) {
    budget.SetTestAlwaysSpill(spill);
    ASSIGN_OR_ASSERT_FAIL(PipelineGraph, graph,
                          PipelineLowering::Lower(plan, tx));
    ASSERT_SUCCESS(graph.Verify());
    PipelineExecutor exec(&tx, std::move(graph));
    std::vector<Row> rows;
    DataChunk batch;
    while (exec.NextBatch(&batch))
      for (size_t i = 0; i < batch.Size(); ++i) rows.push_back(batch.RowAt(i));

    ASSERT_SUCCESS(exec.GetStatus());
    if (spill) {
      EXPECT_GT(exec.Metrics().ooc.spill_bytes, 0U);
    }
    ASSERT_EQ(rows.size(), 3U);
    for (int64_t i = 0; i < 3; ++i)
      EXPECT_EQ(rows[i], Row({Value(), Value(2), Value(2018 - 2 * i)}));
  }
}

TEST(HighProgramTest, IncrementalRowsJoinPendingChangesAtSharedUsers) {
  HighProgram::Tail nodes(7);
  const auto base = ImportHigh(Input("t"));
  nodes[0] = nodes[1] = base.Instructions().front();
  nodes[1].attrs = std::make_shared<const std::vector<Row>>();
  for (size_t i = 2; i < nodes.size(); ++i) {
    nodes[i].schema = nodes[0].schema;
    nodes[i].op = HighOp::kSlice;
    nodes[i].inputs = {{0, {}, {}}};
    nodes[i].attrs = LambSlice{2, 0};
  }
  nodes[5].op = HighOp::kSet;
  nodes[5].attrs = LambSet{};
  nodes[5].inputs = {{2, {}, {}}, {3, {}, {}}, {4, {}, {}}, {2, {}, {}}};
  nodes[6].inputs = {{5, {}, {}}};
  nodes[6].attrs = LambSlice{std::nullopt, 1};
  LambEditor edit(nodes);
  ASSERT_SUCCESS(edit.GetStatus());
  ASSERT_EQ(edit.Cardinalities().back().rows, 7U);

  for (const size_t src : {1U, 0U}) {
    for (const size_t user : {2U, 3U}) {
      ASSERT_SUCCESS(edit.ReplaceOperand({user, 0}, src));
      nodes[user].inputs.front().producer = src;
    }
    ASSERT_FALSE(edit.ReplaceOperand({4, 0}, 6).ok());
    ASSERT_SUCCESS(edit.ReplaceOperand({4, 0}, 0));
    LambEditor fresh(nodes);
    ASSERT_SUCCESS(fresh.GetStatus());
    EXPECT_TRUE(
        std::ranges::equal(edit.Cardinalities(), fresh.Cardinalities()));
    EXPECT_EQ(edit.Cardinalities().back().rows, src ? 1U : 7U);
  }
  EXPECT_EQ(edit.Revision(), 4U);
  const auto high = std::move(edit).Finish();
  ASSERT_SUCCESS(high.GetStatus());
  EXPECT_NE(high.Explain().find("rows_reanalyzed=8"), std::string::npos);
}

TEST(HighProgramTest, ForwardAndBackwardShrinksCommitOneRevision) {
  HighProgram::Tail nodes(5);
  for (size_t i = 0; i < nodes.size(); ++i) {
    nodes[i].schema = Input("t")->GetSchema();
    if (i) nodes[i].inputs = {{i - 1, {}, {}}};
  }
  nodes[0].op = HighOp::kDelta;
  nodes[0].label = "input";
  nodes[1].op = nodes[2].op = HighOp::kFilter;
  nodes[1].predicate = nodes[2].predicate =
      BinaryExpressionExp(ColumnValueExp("t.k"), BinaryOperation::kEquals,
                          ConstantValueExp(Value(1)));
  nodes[3].op = HighOp::kOrder;
  nodes[3].attrs = LambOrdering{{{{}, true, false, Collation::kBinary, 0}}, 0};
  nodes[4].op = HighOp::kSlice;
  nodes[4].attrs = LambSlice{3, 1};

  const HighProgram fresh(nodes);
  LambEditor edit(std::move(nodes));
  ASSERT_EQ(edit.Cardinalities().size(), 5U);
  EXPECT_FALSE(edit.Cardinalities()[3].upper_bound);
  const auto high = std::move(edit).Finish();

  ASSERT_SUCCESS(fresh.GetStatus());
  ASSERT_SUCCESS(high.GetStatus());
  for (size_t i = 0; i < 5; ++i)
    EXPECT_EQ(high.Cardinality(i), fresh.Cardinality(i));
  EXPECT_NE(high.Explain().find("rows_reanalyzed=3"), std::string::npos);
  EXPECT_EQ(high.Cardinality(3).upper_bound, 4U);
  EXPECT_TRUE(high.Instructions()[2].predicate_enforced);
  ASSERT_TRUE(high.Instructions()[3].TopN());
  EXPECT_EQ(high.Instructions()[3].TopN()->limit, 4U);
  EXPECT_NE(high.Explain().find("LambIR revision=1 "), std::string::npos);
  EXPECT_NE(high.Explain().find("bounded_sort(rewritten=1)"),
            std::string::npos);
}

TEST(HighProgramTest, OnlyAcceptedIntegerBoundsCanEliminateLaterFilters) {
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create("range_" + RandomString()));
  const ScopeExit cleanup([&] { db->DeleteAll(); });
  auto ctx = db->BeginReadOnlyContext();
  const auto source = Input("t");
  const auto key = ColumnValueExp("t.k");
  using enum BinaryOperation;
  const auto select = [](Plan input, Expression predicate) -> Plan {
    return std::make_shared<SelectionPlan>(input, predicate, input->GetStats());
  };
  const auto positive = select(
      source, BinaryExpressionExp(ConstantValueExp(Value(0)), kLessThan, key));
  for (bool empty : {false, true}) {
    SCOPED_TRACE(empty);
    const auto test =
        BinaryExpressionExp(key, empty ? kLessThan : kGreaterThanEquals,
                            ConstantValueExp(Value(1)));
    const auto plan = select(positive, test);
    const auto high = ImportHigh(plan);
    ASSERT_SUCCESS(high.GetStatus());
    const auto code = high.Instructions();
    ASSERT_EQ(code.size(), 3U);
    ASSERT_TRUE(code[2].reduced_filter);
    EXPECT_EQ(code[2].predicate_enforced, !empty);
    EXPECT_EQ(code[2].reduced_filter->contradiction, empty);
    if (empty) {
      EXPECT_EQ(high.Cardinality(2).upper_bound, 0U);
      EXPECT_NE(high.Explain().find("R3=contradiction"), std::string::npos);
    }
    LambEditor edit(HighProgram::Tail(code.begin(), code.end()));
    ASSERT_SUCCESS(edit.ReplaceOperand({2, 0}, 0));
    const auto restored = std::move(edit).Finish();
    ASSERT_SUCCESS(restored.GetStatus());
    EXPECT_FALSE(restored.Instructions()[2].reduced_filter);
    EXPECT_EQ(restored.Instructions()[2].predicate, test);
    EXPECT_NE(restored.Cardinality(2).upper_bound, 0U);

    ASSIGN_OR_ASSERT_FAIL(Executor, exec,
                          PipelineLowering::LowerToExecutor(plan, ctx, {}));
    DataChunk batch;
    EXPECT_EQ(exec->NextBatch(&batch), empty ? 0U : 2U);
    EXPECT_EQ(exec->NextBatch(&batch), 0U);
    ASSERT_SUCCESS(exec->GetStatus());
  }
  for (const auto& predicate :
       {BinaryExpressionExp(key, kLessThan, ConstantValueExp(Value(INT64_MIN))),
        BinaryExpressionExp(key, kGreaterThan,
                            ConstantValueExp(Value(INT64_MAX))),
        BinaryExpressionExp(key, kLessThan, ConstantValueExp(Value(1.0))),
        BinaryExpressionExp(ColumnValueExp("t.x"), kLessThan,
                            ConstantValueExp(Value(1))),
        BinaryExpressionExp(key, kGreaterThan, ConstantValueExp(Value(1)))}) {
    const auto high = ImportHigh(select(positive, predicate));
    ASSERT_SUCCESS(high.GetStatus());
    EXPECT_FALSE(high.Instructions().back().reduced_filter);
  }
}

TEST(HighProgramTest, OnlyEnforcedIndexPredicatesEstablishRanges) {
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create("scan_range_" + RandomString()));
  const ScopeExit cleanup([&] { db->DeleteAll(); });
  const Schema schema("t", {Column("k", ValueType::kInt64)});
  {
    auto w = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, t, db->CreateTable(w, schema));
    for (int k : {-1, 0, 1, 2})
      ASSERT_TRUE(t.Insert(w.txn_, Row({Value(k)})).HasValue());
    ASSERT_SUCCESS(w.PreCommit());
  }
  {
    auto w = db->BeginContext();
    ASSERT_SUCCESS(db->CreateIndex(
        w, "t", IndexSchema("idx", {0}, {}, IndexMode::kNonUnique)));
    ASSERT_SUCCESS(w.PreCommit());
  }
  auto ctx = db->BeginReadOnlyContext();
  ASSIGN_OR_ASSERT_FAIL(Table, t, db->GetTable(ctx, "t"));
  const auto stats = TableStatistics(schema).ScaleToRows(4);
  auto bound = [](int limit) {
    return BinaryExpressionExp(ColumnValueExp("t.k"),
                               BinaryOperation::kGreaterThan,
                               ConstantValueExp(Value(limit)));
  };
  for (bool covering : {false, true}) {
    SCOPED_TRACE(covering);
    for (bool enforced : {false, true}) {
      SCOPED_TRACE(enforced);
      Expression where = enforced ? bound(0) : nullptr;
      std::vector<Value> empty;
      Plan scan;
      if (covering)
        scan = std::make_shared<IndexOnlyScanPlan>(t, t.GetIndex(0), stats,
                                                   empty, empty, true, where);
      else
        scan = std::make_shared<IndexScanPlan>(t, t.GetIndex(0), stats, empty,
                                               empty, true, where);
      Plan selected = std::make_shared<SelectionPlan>(scan, bound(-1), stats);
      const auto high = ImportHigh(selected);
      ASSERT_SUCCESS(high.GetStatus());
      EXPECT_EQ(high.Instructions().back().predicate_enforced, enforced);
      ASSIGN_OR_ASSERT_FAIL(
          Executor, exec, PipelineLowering::LowerToExecutor(selected, ctx, {}));
      DataChunk out;
      size_t rows = 0;
      while (exec->NextBatch(&out)) {
        for (size_t i = 0; i < out.Size(); ++i)
          EXPECT_EQ(out.RowAt(i)[0],
                    Value(static_cast<int>(rows++) + (enforced ? 1 : 0)));
      }
      ASSERT_SUCCESS(exec->GetStatus());
      EXPECT_EQ(rows, enforced ? 2U : 3U);
    }
  }
}

TEST(HighProgramTest, SetBoundsRespectAllBranchesAndOperandOrder) {
  const Plan input = Input("t");
  auto greater = [](const Plan& src, int value) -> Plan {
    auto predicate =
        BinaryExpressionExp(ColumnValueExp("x"), BinaryOperation::kGreaterThan,
                            ConstantValueExp(Value(value)));
    return std::make_shared<SelectionPlan>(src, predicate, src->GetStats());
  };
  const Plan a = greater(input, 4), b = greater(input, 6);
  auto check = [&](SetOperationKind op, const Plan& left, const Plan& right,
                   int value, bool implied) {
    SCOPED_TRACE(static_cast<int>(op));
    auto set =
        std::make_shared<SetOperationPlan>(std::vector<Plan>{left, right}, op);
    const auto high = ImportHigh(greater(set, value));
    ASSERT_SUCCESS(high.GetStatus());
    EXPECT_EQ(high.Instructions().back().predicate_enforced, implied);
  };
  using enum SetOperationKind;
  for (auto op : {kUnion, kUnionAll}) {
    check(op, a, b, 3, true);
    check(op, b, a, 5, false);
    check(op, a, input, 3, false);
    check(op, b, b, 5, true);
  }
  for (auto op : {kIntersect, kIntersectAll}) {
    check(op, input, b, 5, true);
    check(op, a, b, 5, true);
    check(op, b, input, 7, false);
  }
  Column narrow("x", ValueType::kInt64);
  narrow.SetIntegerBits(16);
  Plan narrow_input = std::make_shared<ValuesPlan>(
      Schema("s", {Column("k", ValueType::kInt64),
                   Column("s", ValueType::kInt64), narrow}),
      std::vector<Row>{Row({Value(1), Value(2), Value(5)})});
  for (auto op : {kExcept, kExceptAll}) {
    check(op, b, input, 5, true);
    check(op, a, b, 5, false);
    check(op, input, b, 3, false);
    check(op, b, narrow_input, 5, false);
  }
}

TEST(HighProgramTest, BoundFollowsOnlyDirectMapOutputsAndGroupKeys) {
  const Plan source = Input("t");
  const auto key = ColumnValueExp("t.k");
  using enum BinaryOperation;
  const auto one = ConstantValueExp(Value(1));
  const auto select = [](Plan input, Expression predicate) -> Plan {
    return std::make_shared<SelectionPlan>(input, predicate, input->GetStats());
  };
  const Plan positive =
      select(source, BinaryExpressionExp(key, kGreaterThan, one));
  const Plan map = std::make_shared<ProjectionPlan>(
      positive, std::vector<NamedExpression>{
                    {"copy", ColumnValueExp("t.s")},
                    {"direct", key},
                    {"changed", BinaryExpressionExp(key, kSubtract, one)}});
  auto weaker = [&](const char* name) {
    return BinaryExpressionExp(ColumnValueExp(name), kGreaterThanEquals, one);
  };
  for (auto name : {"copy", "direct", "changed"}) {
    const auto high = ImportHigh(select(map, weaker(name)));
    ASSERT_SUCCESS(high.GetStatus());
    EXPECT_EQ(high.Instructions().back().predicate_enforced,
              std::string_view(name) == "direct")
        << name;
  }

  const Plan groups = std::make_shared<HashAggregatePlan>(
      map, AggregatePayload{.group_keys = {{"g", ColumnValueExp("direct")}}});
  const auto high = ImportHigh(select(groups, weaker("g")));
  ASSERT_SUCCESS(high.GetStatus());
  EXPECT_TRUE(high.Instructions().back().predicate_enforced);

  const auto error = BinaryExpressionExp(
      BinaryExpressionExp(key, kDivide, ConstantValueExp(Value(0))), kEquals,
      one);
  const auto impossible = BinaryExpressionExp(key, kLessThan, one);
  const auto guarded = ImportHigh(
      select(positive, BinaryExpressionExp(error, kAnd, impossible)));
  ASSERT_SUCCESS(guarded.GetStatus());
  EXPECT_FALSE(guarded.Instructions().back().reduced_filter);
  const auto siblings = ImportHigh(select(
      source, BinaryExpressionExp(BinaryExpressionExp(key, kGreaterThan, one),
                                  kAnd, impossible)));
  ASSERT_SUCCESS(siblings.GetStatus());
  EXPECT_TRUE(siblings.Instructions().back().reduced_filter);
  const auto throwing_siblings = ImportHigh(select(
      source,
      BinaryExpressionExp(
          BinaryExpressionExp(BinaryExpressionExp(key, kGreaterThan, one), kAnd,
                              impossible),
          kAnd, error)));
  ASSERT_SUCCESS(throwing_siblings.GetStatus());
  EXPECT_FALSE(throwing_siblings.Instructions().back().reduced_filter);
}

TEST(HighProgramTest, RewiringSortInputInvalidatesPredicateAndPrefixProofs) {
  const auto key =
      BinaryExpressionExp(ColumnValueExp("t.k"), BinaryOperation::kEquals,
                          ConstantValueExp(Value(1)));
  const auto extra =
      BinaryExpressionExp(ColumnValueExp("t.x"), BinaryOperation::kGreaterThan,
                          ConstantValueExp(Value(7)));
  for (bool partial : {false, true}) {
    HighProgram::Tail nodes(5);
    for (size_t i = 0; i < nodes.size(); ++i) {
      nodes[i].schema = Input("t")->GetSchema();
      if (i) nodes[i].inputs = {{i - 1, {}, {}}};
    }
    nodes[0].op = HighOp::kDelta;
    nodes[0].label = "input";
    nodes[1].op = nodes[3].op = HighOp::kFilter;
    nodes[1].predicate = key;
    nodes[2].op = HighOp::kOrder;
    nodes[2].attrs =
        LambOrdering{{{{}, true, false, Collation::kBinary, 0}}, 0};
    const auto original =
        partial ? BinaryExpressionExp(key, BinaryOperation::kAnd, extra) : key;
    nodes[3].predicate = original;
    nodes[4].op = HighOp::kSlice;
    nodes[4].attrs = LambSlice{2, 0};
    const HighProgram bound(nodes);
    ASSERT_SUCCESS(bound.GetStatus());
    const auto code = bound.Instructions();
    ASSERT_TRUE(code[3].reduced_filter);
    ASSERT_EQ(bool(code[2].TopN()), !partial);
    EXPECT_NE(bound.Explain().find(partial ? "R3=partial R7b=stop(residual)"
                                           : "R3=removed"),
              std::string::npos);

    LambEditor edit(HighProgram::Tail(code.begin(), code.end()));
    ASSERT_SUCCESS(edit.ReplaceOperand({2, 0}, 0));
    const auto revised = std::move(edit).Finish();

    ASSERT_SUCCESS(revised.GetStatus());
    const auto& filter = revised.Instructions()[3];
    EXPECT_EQ(filter.predicate, original);
    EXPECT_FALSE(filter.predicate_enforced);
    EXPECT_FALSE(filter.reduced_filter);
    EXPECT_TRUE(revised.Instructions()[2].Ordering());
    EXPECT_FALSE(revised.Cardinality(2).upper_bound);
    EXPECT_NE(revised.Explain().find("R3=no_duplicate R7b=stop(residual)"),
              std::string::npos);
    EXPECT_EQ(revised.Explain().find("R7b=bounded"), std::string::npos);
    EXPECT_EQ(revised.Explain().find("R3=removed"), std::string::npos);

    HighProgram::Tail replaced(code.begin(), code.end());
    replaced[3].predicate = extra;
    const HighProgram changed(std::move(replaced));
    ASSERT_SUCCESS(changed.GetStatus());
    EXPECT_EQ(changed.Instructions()[3].predicate, extra);
    EXPECT_FALSE(changed.Instructions()[3].predicate_enforced);
    EXPECT_TRUE(changed.Instructions()[2].Ordering());
  }
}

TEST(HighProgramTest, SortDemandStopsAtResidualAfterDuplicateRemoval) {
  const auto source = Input("t");
  const auto pred =
      BinaryExpressionExp(ColumnValueExp("t.s"), BinaryOperation::kEquals,
                          ConstantValueExp(Value(2)));
  const auto before =
      std::make_shared<SelectionPlan>(source, pred, source->GetStats());
  const auto sorted = std::make_shared<TopNPlan>(
      before,
      std::vector<TopNKey>{{.expression = ColumnValueExp("t.x"),
                            .ascending = true,
                            .nulls_first = false}},
      100, 0);
  const auto residual =
      BinaryExpressionExp(ColumnValueExp("t.x"), BinaryOperation::kGreaterThan,
                          ConstantValueExp(Value(7)));
  const auto after = std::make_shared<SelectionPlan>(
      sorted, BinaryExpressionExp(pred, BinaryOperation::kAnd, residual),
      sorted->GetStats());

  const auto high = ImportHigh(std::make_shared<LimitPlan>(after, 1, 0));

  ASSERT_SUCCESS(high.GetStatus());
  const auto* filter = FindInstruction(high, after.get());
  ASSERT_TRUE(filter);
  EXPECT_TRUE(filter->reduced_filter);
  EXPECT_TRUE(filter->predicate);
  const auto* order = FindInstruction(high, sorted.get());
  ASSERT_TRUE(order && order->TopN());
  EXPECT_EQ(order->TopN()->limit, 100U);
}

TEST(HighProgramTest, SortDemandCrossesPrivateOrdinalMapsAndComposesOffsets) {
  HighProgram::Tail nodes(5);
  for (size_t i = 0; i < nodes.size(); ++i) {
    nodes[i].schema = Input("t")->GetSchema();
    if (i) nodes[i].inputs = {{i - 1, {}, {}}};
  }
  nodes[0].op = HighOp::kDelta;
  nodes[0].label = "input";
  nodes[0].planned_rows = 10000;
  nodes[1].op = HighOp::kOrder;
  nodes[1].attrs = LambOrdering{{{{}, false, true, Collation::kBinary, 2}}, 7};
  nodes[2].op = HighOp::kMap;
  nodes[2].columns = {{"k", ColumnValueExp("t.x")},
                      {"s", ColumnValueExp("t.s")},
                      {"x", ColumnValueExp("t.k")}};
  nodes[3].op = nodes[4].op = HighOp::kSlice;
  nodes[3].attrs = LambSlice{std::nullopt, 3};
  nodes[4].attrs = LambSlice{10, 5};

  const HighProgram bounded(nodes);

  ASSERT_SUCCESS(bounded.GetStatus());
  const auto& sort = bounded.Instructions()[1];
  ASSERT_EQ(sort.op, HighOp::kTopN);
  ASSERT_TRUE(sort.TopN());
  EXPECT_EQ(sort.TopN()->limit, 18U);
  EXPECT_EQ(sort.TopN()->offset, 7U);
  EXPECT_EQ(bounded.Cardinality(1).upper_bound, 18U);
  EXPECT_EQ(bounded.Cardinality(4).upper_bound, 10U);
  ASSERT_EQ(sort.provided_order.size(), 1U);
  EXPECT_FALSE(sort.provided_order.front().ascending);
  EXPECT_EQ(sort.provided_order.front().nulls_first, true);
  EXPECT_NE(bounded.Explain().find("op=topn demand=18"), std::string::npos);

  HighProgram::Tail copy(bounded.Instructions().begin(),
                         bounded.Instructions().end());
  copy[4].attrs = LambSlice{std::nullopt, 5};
  const HighProgram unbounded(copy);
  ASSERT_SUCCESS(unbounded.GetStatus());
  ASSERT_TRUE(unbounded.Instructions()[1].Ordering());
  EXPECT_EQ(unbounded.Instructions()[1].Ordering()->offset, 7U);

  nodes[1].attrs = LambTopN{sort.TopN()->keys, 1000, 7};
  nodes[1].op = HighOp::kTopN;
  nodes[3].attrs = LambSlice{12, 3};
  const HighProgram tighter(nodes);
  ASSERT_SUCCESS(tighter.GetStatus());
  ASSERT_TRUE(tighter.Instructions()[1].TopN());
  EXPECT_EQ(tighter.Instructions()[1].TopN()->limit, 15U);
  copy.assign(tighter.Instructions().begin(), tighter.Instructions().end());
  copy[3].attrs = LambSlice{std::nullopt, 3};
  copy[4].attrs = LambSlice{2000, 5};
  const HighProgram restored(copy);
  ASSERT_SUCCESS(restored.GetStatus());
  ASSERT_TRUE(restored.Instructions()[1].TopN());
  EXPECT_EQ(restored.Instructions()[1].TopN()->limit, 1000U);
}

TEST(HighProgramTest, SortDemandRequiresDiscardableBoundMapExpressions) {
  const auto source = Input("t");
  const auto x = ColumnValueExp("t.x"), k = ColumnValueExp("t.k");
  const auto sorted = std::make_shared<TopNPlan>(
      source,
      std::vector<TopNKey>{
          {.expression = x, .ascending = true, .nulls_first = false}},
      100, 3);
  const auto check = [&](Expression expr, bool bounded) {
    const auto map = std::make_shared<ProjectionPlan>(
        sorted, std::vector<NamedExpression>{{"key", k},
                                             {"computed", std::move(expr)}});

    const auto high = ImportHigh(std::make_shared<LimitPlan>(map, 2, 4));

    ASSERT_SUCCESS(high.GetStatus());
    const auto* sort = FindInstruction(high, sorted.get());
    ASSERT_TRUE(sort && sort->TopN());
    EXPECT_EQ(sort->TopN()->limit, bounded ? 6U : 100U) << high.Explain();
    EXPECT_EQ(sort->TopN()->offset, 3U);
    EXPECT_EQ(high.Explain().find("R7b=stop(unsafe_map)") == std::string::npos,
              bounded);
    const auto* projection = FindInstruction(high, map.get());
    ASSERT_TRUE(projection);
    EXPECT_TRUE(projection->projection.empty());
  };

  check(BinaryExpressionExp(x, BinaryOperation::kGreaterThan, k), true);
  check(UnaryExpressionExp(x, UnaryOperation::kIsNull), true);
  check(BinaryExpressionExp(x, BinaryOperation::kDivide, k), false);
  check(FunctionCallExp("rand", {}), false);
  check(BinaryExpressionExp(x, BinaryOperation::kGreaterThan,
                            std::make_shared<ParameterSlot>(0, Value(5))),
        false);
}

TEST(HighProgramTest, SortDemandStopsAtUnsafeConsumersAndTies) {
  HighProgram::Tail nodes(4);
  for (size_t i = 0; i < nodes.size(); ++i) {
    nodes[i].schema = Input("t")->GetSchema();
    if (i) nodes[i].inputs = {{i - 1, {}, {}}};
  }
  nodes[0].op = HighOp::kDelta;
  nodes[0].label = "input";
  nodes[1].op = HighOp::kTopN;
  nodes[1].attrs = LambTopN{{{{}, true, false, Collation::kBinary, 0}}, 100, 0};
  nodes[2].op = HighOp::kAlias;
  nodes[2].attrs = std::make_shared<HighSource>();
  nodes[3].op = HighOp::kSlice;
  nodes[3].attrs = LambSlice{1, 2};
  auto check = [&](std::string reason) {
    const HighProgram program(nodes);
    ASSERT_SUCCESS(program.GetStatus());
    ASSERT_TRUE(program.Instructions()[1].TopN());
    EXPECT_EQ(program.Instructions()[1].TopN()->limit, 100U);
    EXPECT_NE(program.Explain().find("R7b=stop(" + reason + ")"),
              std::string::npos)
        << program.Explain();
  };

  nodes[2].shared_cte = 42;
  check("shared");
  nodes[2].shared_cte = 0;
  auto& top = std::get<LambTopN>(nodes[1].attrs);
  top.with_ties = true;
  check("ties");
  top.with_ties = false;
  nodes[3].attrs = LambSlice{0, 8};
  check("zero");
  nodes[3].attrs = LambSlice{4, SIZE_MAX - 2};
  check("overflow");
  nodes[3].attrs = LambSlice{1, 2};
  nodes[2].op = HighOp::kMap;
  nodes[2].attrs = std::monostate{};
  nodes[2].columns = {
      {"k", ColumnValueExp("t.k")},
      {"s", ColumnValueExp("t.s")},
      {"x", BinaryExpressionExp(ColumnValueExp("t.x"), BinaryOperation::kAdd,
                                ConstantValueExp(Value(1)))}};
  check("unsafe_map");
  nodes[2].columns[2].expression = ColumnValueExp("t.x");
  LambOp both;
  both.schema = nodes[0].schema;
  both.op = HighOp::kSet;
  both.attrs = LambSet{};
  both.inputs = {{1, {}, {}}, {3, {}, {}}};
  nodes.push_back(std::move(both));
  check("shared");
}

TEST(HighProgramTest, SharedSortNeedsEveryReadersPrefixAndRestoresOnEdit) {
  const auto sorted = ImportHigh(std::make_shared<SortPlan>(
      Input("t"), std::vector<SortKey>{{.expression = ColumnValueExp("t.x"),
                                        .ascending = true,
                                        .nulls_first = false}}));
  ASSERT_SUCCESS(sorted.GetStatus());
  ASSERT_EQ(sorted.Instructions().size(), 2U);
  HighProgram::Tail code(sorted.Instructions().begin(),
                         sorted.Instructions().end());
  for (size_t offset : {0U, 2U}) {
    LambOp slice;
    slice.op = HighOp::kSlice;
    slice.schema = code[1].schema;
    slice.attrs = LambSlice{1, offset};
    slice.inputs = {{1, {}, {}}};
    code.push_back(std::move(slice));
  }
  LambOp both;
  both.op = HighOp::kSet;
  both.schema = code[1].schema;
  both.attrs.emplace<LambSet>().operation = SetOperationKind::kUnionAll;
  both.inputs = {{2, {}, {}}, {3, {}, {}}};
  code.push_back(std::move(both));

  for (bool reverse : {false, true}) {
    if (reverse) std::swap(code[2].attrs, code[3].attrs);
    const HighProgram bounded(code);
    ASSERT_SUCCESS(bounded.GetStatus());
    auto nodes = bounded.Instructions();
    ASSERT_TRUE(nodes[1].TopN()) << bounded.Explain();
    EXPECT_EQ(nodes[1].TopN()->limit, 3U);
    EXPECT_EQ(bounded.Cardinality(4).upper_bound, 2U);
    EXPECT_EQ(bounded.Explain().find("R7b=stop(shared)"), std::string::npos);

    LambEditor edit(HighProgram::Tail(nodes.begin(), nodes.end()));
    ASSERT_SUCCESS(edit.ReplaceOperand({4, 1}, 1));
    const auto restored = std::move(edit).Finish();
    ASSERT_SUCCESS(restored.GetStatus());
    EXPECT_TRUE(restored.Instructions()[1].Ordering());
    EXPECT_NE(restored.Explain().find("R7b=stop(shared)"), std::string::npos);
    EXPECT_EQ(restored.Cardinality(4).upper_bound, 4U);
  }
}

TEST(HighProgramTest, ConcatSortDemandKeepsOffsetsAndRejectsOtherSets) {
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create("concat_prefix_" + RandomString()));
  const ScopeExit cleanup([&] { db->DeleteAll(); });
  auto tx = db->BeginReadOnlyContext();
  auto sorted = [](const char* name, const char* key) {
    return std::make_shared<SortPlan>(
        Input(name), std::vector<SortKey>{{.expression = ColumnValueExp(key),
                                           .ascending = false,
                                           .nulls_first = false}});
  };
  auto first = sorted("a", "a.x"), second = sorted("b", "b.x");
  auto left = std::make_shared<LimitPlan>(first, 1, 1);
  auto plan = [&](SetOperationKind op) {
    auto both =
        std::make_shared<SetOperationPlan>(std::vector<Plan>{left, second}, op);
    return std::make_shared<LimitPlan>(both, 2, 1);
  };
  const auto concat = plan(SetOperationKind::kUnionAll);
  const auto high = ImportHigh(concat);
  ASSERT_SUCCESS(high.GetStatus());
  const auto* a = FindInstruction(high, first.get());
  const auto* b = FindInstruction(high, second.get());
  ASSERT_TRUE(a && a->TopN()) << high.Explain();
  ASSERT_TRUE(b && b->TopN()) << high.Explain();
  EXPECT_EQ(a->TopN()->limit, 2U);
  EXPECT_EQ(b->TopN()->limit, 3U);

  ASSIGN_OR_ASSERT_FAIL(Executor, exec,
                        PipelineLowering::LowerToExecutor(concat, tx));
  DataChunk batch;
  std::vector<int64_t> values;
  while (exec->NextBatch(&batch, 1))
    values.push_back(batch.RowAt(0)[2].value.int_value);
  ASSERT_SUCCESS(exec->GetStatus());
  EXPECT_EQ(values, std::vector<int64_t>({9, 7}));

  auto check = [](const HighProgram& other) {
    ASSERT_SUCCESS(other.GetStatus());
    EXPECT_NE(other.Explain().find("R7b=stop(barrier)"), std::string::npos);
    EXPECT_EQ(other.Cardinality(other.Output().producer).upper_bound, 2U);
  };
  check(ImportHigh(plan(SetOperationKind::kUnion)));
  auto code = high.Instructions();
  HighProgram::Tail changed(code.begin(), code.end());
  auto& set = changed[changed.size() - 2];
  auto& keys = std::get<LambSet>(set.attrs).keys;
  keys.push_back({{}, false, false, Collation::kBinary, 2});
  check(HighProgram(changed));
  keys.clear();
  set.schema = changed.back().schema = Schema(
      "c", {Column("k", ValueType::kInt64), Column("s", ValueType::kInt64),
            Column("x", ValueType::kDouble)});
  check(HighProgram(changed));
}

TEST(HighProgramTest, EstimatedZeroAndTiesDoNotProveCardinality) {
  HighProgram::Tail nodes(3);
  nodes[0].op = HighOp::kDelta;
  nodes[0].label = "recursive";
  nodes[0].schema = Input("t")->GetSchema();
  nodes[1].op = HighOp::kTopN;
  nodes[1].inputs = {{0, {}, {}}};
  nodes[1].schema = nodes[0].schema;
  auto& top = nodes[1].attrs.emplace<LambTopN>();
  top.limit = 3;
  top.with_ties = true;
  top.keys.push_back({{}, true, false, Collation::kBinary, 0});
  nodes[2].op = HighOp::kSlice;
  nodes[2].schema = nodes[0].schema;
  nodes[2].inputs = {{1, {}, {}}};
  nodes[2].attrs = LambSlice{5, 20};

  const HighProgram unknown(nodes);
  nodes[0].planned_rows = 10;
  const HighProgram estimated(nodes);
  top.with_ties = false;
  const HighProgram bounded(nodes);

  ASSERT_SUCCESS(unknown.GetStatus());
  EXPECT_FALSE(unknown.Cardinality(0).rows.has_value());
  EXPECT_FALSE(unknown.Cardinality(1).upper_bound.has_value());
  EXPECT_EQ(unknown.Cardinality(2).upper_bound, 5U);
  EXPECT_FALSE(unknown.Cardinality(2).KnownEmpty());
  ASSERT_SUCCESS(estimated.GetStatus());
  EXPECT_FALSE(estimated.Cardinality(2).KnownEmpty());
  ASSERT_SUCCESS(bounded.GetStatus());
  EXPECT_EQ(bounded.Cardinality(1).upper_bound, 3U);
  EXPECT_TRUE(bounded.Cardinality(2).KnownEmpty());
}

TEST(HighProgramTest, SetBoundsCountEdgesAndKeepEstimatesSeparate) {
  using enum SetOperationKind;
  using Basis = LambCardinality::Basis;
  const auto values = ImportHigh(Input("t"));
  HighProgram::Tail code(4);
  code[0] = values.Instructions().front();
  for (size_t i = 1; i < code.size(); ++i) code[i].schema = code[0].schema;
  code[1].op = HighOp::kDelta;
  code[1].label = "recursive";
  code[1].planned_rows = 1;
  code[2].op = HighOp::kSlice;
  code[2].inputs = {{1, {}, {}}};
  code[2].attrs = LambSlice{2, 0};
  code[3].op = HighOp::kSet;
  auto& set = code[3].attrs.emplace<LambSet>();
  auto check = [&](SetOperationKind kind, std::optional<size_t> upper,
                   bool exact = false) {
    set.operation = kind;
    LambEditor edit(code);
    ASSERT_SUCCESS(edit.GetStatus());
    const auto& fact = edit.Cardinalities().back();
    EXPECT_EQ(fact.upper_bound, upper);
    EXPECT_EQ(fact.basis == Basis::kExact, exact);
    if (exact) {
      EXPECT_EQ(fact.rows, upper);
    }
  };

  code[3].inputs = {{0, {}, {}}, {0, {}, {}}};
  check(kUnionAll, 6, true);
  check(kUnion, 6);
  code[3].inputs.push_back({2, {}, {}});
  check(kUnionAll, 8);
  check(kIntersectAll, 2);
  check(kIntersect, 2);
  check(kExcept, 3);
  check(kExceptAll, 3);
  code[3].inputs.front().producer = 1;
  check(kUnionAll, {});
  check(kIntersectAll, 2);
  check(kExceptAll, {});
  code[2].attrs = LambSlice{0, 0};
  check(kIntersect, 0, true);
  code[3].inputs.front().producer = 0;
  code[2].attrs = LambSlice{SIZE_MAX - 1, 0};
  check(kUnionAll, {});
}

TEST(HighProgramTest, OnlyNonExpandingJoinsInheritLeftRowBound) {
  for (const auto kind :
       {JoinKind::kSemi, JoinKind::kAnti, JoinKind::kNullAwareAnti,
        JoinKind::kMark, JoinKind::kSingle, JoinKind::kInner,
        JoinKind::kLeftOuter, JoinKind::kRightOuter, JoinKind::kFullOuter}) {
    const auto plan = std::make_shared<ProductPlan>(
        Input("a"), std::vector<ColumnName>{ColumnName("a.k")}, Input("b"),
        std::vector<ColumnName>{ColumnName("b.k")}, kind);
    const auto high = ImportHigh(plan);
    ASSERT_SUCCESS(high.GetStatus());
    const auto& join = high.Instructions().back();
    ASSERT_TRUE(join.Join());
    const auto& bound = high.Cardinality(high.Output().producer).upper_bound;
    const bool expanding =
        kind == JoinKind::kInner || kind == JoinKind::kLeftOuter ||
        kind == JoinKind::kRightOuter || kind == JoinKind::kFullOuter;
    EXPECT_EQ(bound, expanding ? 9U : 3U);
  }
}

TEST(HighProgramTest, JoinBoundsPreserveEmptySidesAndUnmatchedRows) {
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create("join_bounds_" + RandomString()));
  const ScopeExit cleanup([&] { db->DeleteAll(); });
  auto ctx = db->BeginReadOnlyContext();
  using enum JoinKind;
  for (auto kind : {kInner, kLeftOuter, kRightOuter, kFullOuter, kSemi}) {
    for (auto l : {0U, 1U}) {
      for (auto r : {0U, 1U}) {
        const auto plan = std::make_shared<ProductPlan>(
            std::make_shared<LimitPlan>(Input("a"), 1, l ? 0 : 3),
            std::vector<ColumnName>{ColumnName("a.k")},
            std::make_shared<LimitPlan>(Input("b"), 1, 3 - r),
            std::vector<ColumnName>{ColumnName("b.k")}, kind);
        const auto high = ImportHigh(plan);
        ASSERT_SUCCESS(high.GetStatus());
        const auto& fact = high.Cardinality(high.Output().producer);
        const size_t expected =
            (kind == kFullOuter || kind == kLeftOuter ? l : 0) +
            (kind == kFullOuter || kind == kRightOuter ? r : 0);

        ASSIGN_OR_ASSERT_FAIL(Executor, exec,
                              PipelineLowering::LowerToExecutor(plan, ctx));
        DataChunk batch;
        size_t rows = 0;
        while (exec->NextBatch(&batch)) rows += batch.Size();

        ASSERT_SUCCESS(exec->GetStatus());
        EXPECT_EQ(rows, expected);
        if (!l || !r) {
          EXPECT_EQ(fact.basis, LambCardinality::Basis::kExact);
          EXPECT_EQ(fact.rows, expected);
        }
        EXPECT_EQ(fact.upper_bound,
                  l && r && kind != kFullOuter ? 1U : expected);
      }
    }
  }
}

TEST(HighProgramTest, JoinBoundsRejectUnknownAndOverflowingCounts) {
  using enum JoinKind;
  for (auto kind : {kInner, kLeftOuter, kRightOuter, kFullOuter}) {
    const auto high = ImportHigh(std::make_shared<ProductPlan>(
        Input("a"), std::vector<ColumnName>{ColumnName("a.k")}, Input("b"),
        std::vector<ColumnName>{ColumnName("b.k")}, kind));
    ASSERT_SUCCESS(high.GetStatus());
    HighProgram::Tail code(5);
    for (size_t side = 0; side < 2; ++side) {
      auto& delta = code[side];
      delta.op = HighOp::kDelta;
      delta.label = "recursive";
      delta.schema = high.Instructions()[side].schema;
      delta.planned_rows = 1;
      auto& slice = code[side + 2];
      slice.op = HighOp::kSlice;
      slice.inputs = {{side, {}, {}}};
      slice.schema = delta.schema;
      slice.attrs = LambSlice{SIZE_MAX, 0};
    }
    code.back() = high.Instructions().back();
    code.back().inputs = {{2, {}, {}}, {3, {}, {}}};
    auto check = [&](std::optional<size_t> r, std::optional<size_t> upper) {
      code[3].attrs = LambSlice{r, 0};
      LambEditor edit(code);
      ASSERT_SUCCESS(edit.GetStatus());
      EXPECT_EQ(edit.Cardinalities().back().upper_bound, upper);
    };

    check({}, {});
    check(2, {});
    check(1,
          kind == kFullOuter ? std::nullopt : std::optional<size_t>{SIZE_MAX});
    check(0, kind == kFullOuter || kind == kLeftOuter ? SIZE_MAX : 0);
  }
}

TEST(HighProgramTest, EditorTracksEachUseAndRejectsCyclesAtomically) {
  auto first = ImportHigh(Input("a"));
  HighProgram::Tail code(3);
  code[0] = first.Instructions().front();
  code[1] = code[0];
  code[2].op = HighOp::kSet;
  code[2].attrs.emplace<LambSet>();
  code[2].schema = code[0].schema;
  code[2].inputs = {{0, {}, {}}, {0, {}, {}}};
  const HighProgram original(code);
  LambEditor edit(std::move(code));
  ASSERT_SUCCESS(edit.GetStatus());
  ASSERT_EQ(edit.Users(0).size(), 2U);

  ASSERT_SUCCESS(edit.ReplaceOperand({2, 1}, 1));
  EXPECT_EQ(edit.Revision(), 1U);
  ASSERT_EQ(edit.Users(0).size(), 1U);
  ASSERT_EQ(edit.Users(1).size(), 1U);
  EXPECT_EQ(edit.Users(0).front().operand, 0U);
  EXPECT_EQ(edit.Users(1).front().operand, 1U);
  EXPECT_FALSE(edit.ReplaceOperand({2, 0}, 2).ok());
  EXPECT_FALSE(edit.ReplaceOperand({2, 2}, 1).ok());
  ASSERT_SUCCESS(edit.ReplaceOperand({2, 1}, 1));
  EXPECT_EQ(edit.Revision(), 1U);
  const auto updated = std::move(edit).Finish();

  ASSERT_SUCCESS(updated.GetStatus());
  EXPECT_NE(updated.Explain().find("LambIR revision=1 uses=2"),
            std::string::npos);
  EXPECT_NE(original.Explain().find("LambIR revision=0 uses=2"),
            std::string::npos);
  EXPECT_EQ(original.Instructions()[2].inputs[1].producer, 0U);
  EXPECT_EQ(updated.Instructions()[2].inputs[0].producer, 0U);
  EXPECT_EQ(updated.Instructions()[2].inputs[1].producer, 1U);
  EXPECT_EQ(updated.Instructions()[1].live, HighProgram::Mask({1, 1, 1}));
  EXPECT_EQ(original.Instructions()[1].live, HighProgram::Mask({0, 0, 0}));
}

TEST(HighProgramTest, RelationAndAggregateStateResultsAreNotInterchangeable) {
  const auto plan = std::make_shared<HashAggregatePlan>(
      Input("t"),
      AggregatePayload{
          .group_keys = {NamedExpression("k", ColumnValueExp("t.k"))},
          .aggregates = {NamedExpression(
              "total", AggregateExpressionExp(AggregationType::kSum,
                                              ColumnValueExp("t.x")))}});
  const auto high = ImportHigh(plan);
  ASSERT_SUCCESS(high.GetStatus());
  const auto view = high.Instructions();
  HighProgram::Tail code(view.begin(), view.end());
  auto output = high.Output();
  auto& reduce = code.back();
  ASSERT_TRUE(reduce.Reduction());
  ASSERT_EQ(reduce.Reduction()->transitions.size(), 1U);
  auto saved = reduce.attrs;
  reduce.attrs = std::monostate{};
  EXPECT_FALSE(VerifyLamb(code, output).ok());
  reduce.attrs = saved;
  reduce.Stage()->domain = HighRows{output.producer};
  EXPECT_FALSE(VerifyLamb(code, output).ok());
  reduce.attrs = saved;
  ASSERT_SUCCESS(VerifyLamb(code, output));

  EXPECT_EQ(reduce.ResultType(0), LambType::kRelation);
  EXPECT_EQ(reduce.ResultType(1), LambType::kState);
  EXPECT_EQ(reduce.ResultType(2), LambType::kDone);
  EXPECT_EQ(reduce.ResultType(3), LambType::kReady);
  EXPECT_FALSE(reduce.ResultType(4));
  output.result = 3;
  EXPECT_FALSE(VerifyLamb(code, output).ok());
  EXPECT_EQ(reduce.Completion(output.producer),
            (LambValue{output.producer, 2}));
  output.result = 2;
  EXPECT_FALSE(VerifyLamb(code, output).ok());
  EXPECT_EQ(reduce.Reduction()->transitions.front().state,
            LambValue::State(output.producer, 0));
  output.result = 1;
  EXPECT_FALSE(VerifyLamb(code, output).ok());
  output.result = 0;
  auto altered = std::make_shared<LambReduction>(*reduce.Reduction());
  reduce.Stage()->attrs = altered;
  altered->transitions.front().state.result = 0;
  EXPECT_FALSE(VerifyLamb(code, output).ok());
  altered->transitions.front().state.result = 1;
  ASSERT_FALSE(reduce.inputs.empty());
  reduce.inputs.front().result = 1;
  EXPECT_FALSE(VerifyLamb(code, output).ok());
  EXPECT_FALSE(HighProgram(std::move(code)).Valid());
}

TEST(HighProgramTest, MergeJoinVerifiesBothKeysAgainstItsPayload) {
  const auto plan = std::make_shared<MergeJoinPlan>(
      Input("a"), std::vector<ColumnName>{ColumnName("a.x")}, Input("b"),
      std::vector<ColumnName>{ColumnName("b.k")}, JoinKind::kInner);
  const auto high = ImportHigh(plan);
  ASSERT_SUCCESS(high.GetStatus());
  const auto view = high.Instructions();
  HighProgram::Tail code(view.begin(), view.end());
  auto& merge = code.back();
  ASSERT_TRUE(merge.Join());
  ASSERT_EQ(merge.inputs.size(), 2U);
  EXPECT_EQ(merge.inputs[0].keys, std::vector<slot_t>{2});
  EXPECT_EQ(merge.inputs[1].keys, std::vector<slot_t>{0});

  auto changed = std::make_shared<HighJoin>(*merge.Join());
  changed->right_keys[0] = ColumnName("b.s");
  merge.attrs = changed;

  EXPECT_FALSE(VerifyLamb(code, high.Output()).ok());
  merge.attrs = std::monostate{};
  EXPECT_FALSE(VerifyLamb(code, high.Output()).ok());
}

TEST(HighProgramTest, ApplyAndJoinRejectIncompatiblePayloads) {
  const auto input = Input("t");
  LambOp op;
  op.op = HighOp::kApply;
  op.schema = input->GetSchema();
  auto apply = std::make_shared<LambApply>();
  apply->has_outer = true;
  apply->query = std::make_shared<SelectStatement>();
  apply->kind = JoinKind::kLeftOuter;
  op.attrs = apply;

  const auto high = ImportHigh(input, {op});

  ASSERT_SUCCESS(high.GetStatus());
  ASSERT_TRUE(high.Instructions().back().Apply());
  EXPECT_EQ(high.Instructions().back().Apply()->kind, JoinKind::kLeftOuter);
  op.attrs = std::make_shared<HighSource>();
  EXPECT_FALSE(ImportHigh(input, {op}).Valid());
  op.attrs = std::make_shared<HighJoin>();
  EXPECT_FALSE(ImportHigh(input, {op}).Valid());
  op.op = HighOp::kJoin;
  op.attrs = apply;
  EXPECT_FALSE(ImportHigh(input, {op}).Valid());
}

TEST(HighProgramTest, ExistenceJoinBindsOnlyBuildKeysAndKeepsProbeLayout) {
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create("semi_columns_" + RandomString()));
  auto tx = db->BeginReadOnlyContext();
  const Schema schema(
      "b", {Column("unused", ValueType::kVarChar),
            Column("s", ValueType::kInt64), Column("x", ValueType::kInt64)});
  const auto right = std::make_shared<ValuesPlan>(
      schema, std::vector<Row>{Row({Value("a"), Value(2), Value(7)}),
                               Row({Value("b"), Value(2), Value(7)}),
                               Row({Value("c"), Value(2), Value()})});
  const auto empty = std::make_shared<ValuesPlan>(schema, std::vector<Row>{});
  auto make = [&](JoinKind kind, Plan build) {
    std::vector<ColumnName> left_keys{ColumnName("a.x")},
        right_keys{ColumnName("b.x")};
    if (kind != JoinKind::kNullAwareAnti) {
      left_keys.emplace_back("a.s");
      right_keys.emplace_back("b.s");
    }
    return std::make_shared<ProductPlan>(Input("a"), left_keys, build,
                                         right_keys, kind);
  };
  for (auto kind :
       {JoinKind::kSemi, JoinKind::kAnti, JoinKind::kNullAwareAnti}) {
    SCOPED_TRACE(static_cast<int>(kind));
    for (bool no_rows : {false, true}) {
      auto join = make(kind, no_rows ? empty : right);
      const auto high = ImportHigh(join);
      ASSERT_SUCCESS(high.GetStatus());
      const auto& root = high.Instructions().back();
      ASSERT_TRUE(root.HasHashBuild());
      EXPECT_FALSE(root.HasProbeFilter());
      EXPECT_EQ(root.inputs[1].required,
                (std::vector<uint8_t>{
                    0,
                    static_cast<uint8_t>(kind == JoinKind::kNullAwareAnti
                                             ? 0
                                             : LambColumnDemand::kValue),
                    LambColumnDemand::kValue}));

      for (bool projected : {false, true}) {
        Plan query = join;
        if (projected)
          query = std::make_shared<ProjectionPlan>(
              join, std::vector<ColumnName>{ColumnName("a.x")});
        ASSIGN_OR_ASSERT_FAIL(PipelineGraph, graph,
                              PipelineLowering::Lower(query, tx));
        ASSERT_SUCCESS(graph.Verify());
        PipelineExecutor exec(&tx, std::move(graph));
        DataChunk batch;
        std::vector<int64_t> actual;
        while (exec.NextBatch(&batch)) {
          ASSERT_EQ(batch.ColumnCount(), projected ? 1U : 3U);
          for (size_t i = 0; i < batch.Size(); ++i)
            actual.push_back(batch.RowAt(i)[projected ? 0 : 2].value.int_value);
        }

        ASSERT_SUCCESS(exec.GetStatus());
        std::ranges::sort(actual);
        std::vector<int64_t> expected;
        if (no_rows && kind != JoinKind::kSemi) expected = {5, 7, 9};
        if (!no_rows && kind == JoinKind::kSemi) expected = {7};
        if (!no_rows && kind == JoinKind::kAnti) expected = {5, 9};
        EXPECT_EQ(actual, expected);
      }
    }
  }

  const auto residual = make(JoinKind::kSemi, right);
  residual->SetJoinNotes({}, BinaryExpressionExp(ColumnValueExp("b.unused"),
                                                 BinaryOperation::kEquals,
                                                 ConstantValueExp(Value("a"))));
  const auto high = ImportHigh(residual);
  ASSERT_SUCCESS(high.GetStatus());
  EXPECT_EQ(
      LambColumnDemand::Count(high.Instructions().back().inputs[1].required),
      3U);
}

TEST(HighProgramTest, LeftBuildExistenceJoinRetainsEveryLeftRowAcrossSpill) {
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create("left_existence_" + RandomString()));
  const ScopeExit cleanup([&] { db->DeleteAll(); });
  auto tx = db->BeginReadOnlyContext();
  const std::vector<Row> rows{Row({Value(1), Value("first"), Value(7)}),
                              Row({Value(2), Value("second"), Value(8)}),
                              Row({Value(3), Value("third"), Value(7)}),
                              Row({Value(4), Value("fourth"), Value()}),
                              Row({Value(5), Value("fifth"), Value(8)})};
  const auto left = std::make_shared<ValuesPlan>(
      Schema("a", {Column("id", ValueType::kInt64),
                   Column("payload", ValueType::kVarChar),
                   Column("k", ValueType::kInt64)}),
      rows);
  const auto right = std::make_shared<ValuesPlan>(
      Schema("b", {Column("unused", ValueType::kInt64),
                   Column("k", ValueType::kInt64)}),
      std::vector<Row>{Row({Value(8), Value(7)}), Row({Value(8), Value()}),
                       Row({Value(9), Value(7)})});
  auto& budget = ProcessMemoryBudget::Global();
  const ScopeExit restore([&] { budget.SetTestAlwaysSpill(false); });
  for (auto kind : {JoinKind::kSemi, JoinKind::kAnti}) {
    SCOPED_TRACE(static_cast<int>(kind));
    auto join = std::make_shared<ProductPlan>(
        left, std::vector<ColumnName>{ColumnName("a.k")}, right,
        std::vector<ColumnName>{ColumnName("b.k")}, kind);
    join->PreferBuildLeft();
    const auto high = ImportHigh(join);
    ASSERT_SUCCESS(high.GetStatus());
    const auto& root = high.Instructions().back();
    ASSERT_TRUE(root.HasHashBuild());
    ASSERT_TRUE(root.Join()->build_left);
    EXPECT_EQ(LambColumnDemand::Count(root.inputs[0].required), 3U);
    EXPECT_EQ(root.inputs[1].required,
              (std::vector<uint8_t>{0, LambColumnDemand::kValue}));
    const auto expected = kind == JoinKind::kSemi
                              ? std::vector<Row>{rows[0], rows[2]}
                              : std::vector<Row>{rows[1], rows[3], rows[4]};
    for (bool spill : {false, true}) {
      SCOPED_TRACE(spill);
      budget.SetTestAlwaysSpill(spill);
      ASSIGN_OR_ASSERT_FAIL(PipelineGraph, graph,
                            PipelineLowering::Lower(join, tx));
      ASSERT_SUCCESS(graph.Verify());
      ASSERT_FALSE(graph.stages.empty());
      auto sink = std::dynamic_pointer_cast<OocHashBuildSink>(
          graph.stages.front().sink);
      ASSERT_TRUE(sink);
      ASSERT_TRUE(sink->State()->spec.build_left);

      PipelineExecutor exec(&tx, std::move(graph));
      std::vector<Row> actual;
      DataChunk batch;
      while (exec.NextBatch(&batch, 1)) {
        ASSERT_EQ(batch.ColumnCount(), 3U);
        for (size_t i = 0; i < batch.Size(); ++i)
          actual.push_back(batch.RowAt(i));
      }

      ASSERT_SUCCESS(exec.GetStatus());
      if (spill) EXPECT_GT(exec.Metrics().ooc.spill_bytes, 0U);
      std::ranges::sort(actual, {},
                        [](const Row& row) { return row[0].value.int_value; });
      EXPECT_EQ(actual, expected);
    }
  }
}

TEST(HighProgramTest, DirectProbeFilterUsesResolvedHashBuild) {
  auto plan = std::make_shared<ProductPlan>(
      Input("a"), std::vector<ColumnName>{ColumnName("a.k")}, Input("b"),
      std::vector<ColumnName>{ColumnName("b.k")}, JoinKind::kInner);
  const auto plain = ImportHigh(plan);
  ASSERT_SUCCESS(plain.GetStatus());
  EXPECT_FALSE(plain.Instructions().back().HasProbeFilter());

  for (bool left : {false, true}) {
    plan->PreferDynamicFilter(left);
    const auto high = ImportHigh(plan);
    ASSERT_SUCCESS(high.GetStatus());
    auto join = high.Instructions().back();

    ASSERT_TRUE(join.HasProbeFilter());
    EXPECT_EQ(join.Join()->build_left, left);
    auto changed = std::make_shared<HighJoin>(*join.Join());
    changed->kind = JoinKind::kLeftOuter;
    join.attrs = changed;
    // Filtering the nullable probe side of LEFT OUTER is valid iff left builds.
    EXPECT_EQ(join.HasProbeFilter(), left);
    auto right_outer = std::make_shared<HighJoin>(*join.Join());
    right_outer->kind = JoinKind::kRightOuter;
    join.attrs = right_outer;
    EXPECT_EQ(join.HasProbeFilter(), !left);
    auto semi = std::make_shared<HighJoin>(*join.Join());
    semi->kind = JoinKind::kSemi;
    join.attrs = semi;
    EXPECT_TRUE(join.HasProbeFilter());
    auto full_outer = std::make_shared<HighJoin>(*join.Join());
    full_outer->kind = JoinKind::kFullOuter;
    join.attrs = full_outer;
    EXPECT_FALSE(join.HasProbeFilter());
    EXPECT_TRUE(high.Instructions().back().HasProbeFilter());
    join.attrs = high.Instructions().back().attrs;
    join.inputs[1].keys.clear();
    EXPECT_FALSE(join.HasProbeFilter());
  }

  plan->SetJoinNotes({true}, nullptr);
  const auto null_safe = ImportHigh(plan);
  ASSERT_SUCCESS(null_safe.GetStatus());
  EXPECT_FALSE(null_safe.Instructions().back().HasProbeFilter());
}

TEST(HighProgramTest, HashProbeRequiresItsOwnPublishedBuild) {
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create("hash_ready_" + RandomString()));
  const ScopeExit cleanup([&] { db->DeleteAll(); });
  auto tx = db->BeginReadOnlyContext();
  Plan plan = std::make_shared<ProductPlan>(
      Input("a"), std::vector<ColumnName>{ColumnName("a.k")}, Input("b"),
      std::vector<ColumnName>{ColumnName("b.k")}, JoinKind::kInner);
  const auto high = ImportHigh(plan);
  ASSERT_SUCCESS(high.GetStatus());
  const auto& join = high.Instructions().back();
  const LambHashBuild binding{high.Output().producer};
  EXPECT_EQ(join.ResultType(1), LambType::kState);
  EXPECT_EQ(join.ResultType(2), LambType::kDone);
  EXPECT_EQ(join.ResultType(3), LambType::kReady);
  EXPECT_FALSE(join.ResultType(4));

  ASSIGN_OR_ASSERT_FAIL(PipelineGraph, graph,
                        PipelineLowering::Lower(plan, tx, {}));
  ASSERT_SUCCESS(graph.Verify());
  ASSERT_EQ(graph.stages.size(), 2U);
  auto& writer = graph.stages.front();
  auto& reader = graph.stages.back();
  auto sink = std::dynamic_pointer_cast<OocHashBuildSink>(writer.sink);
  auto probe =
      std::dynamic_pointer_cast<OocAdaptiveHashProbeSource>(reader.source);
  ASSERT_TRUE(sink);
  ASSERT_TRUE(probe);
  ASSERT_EQ(sink->State(), probe->State());
  ASSERT_EQ(writer.completion, binding.Done());
  ASSERT_EQ(probe->RequiredReady(), binding.Ready());
  PipelineContext ctx(&tx, QueryMemoryGrant{}, 1);
  EXPECT_FALSE(sink->Publish(binding.Done()).ok());
  EXPECT_FALSE(probe->Open(&ctx).ok());
  EXPECT_FALSE(probe->OpenParallel(&ctx, 2).ok());
  EXPECT_FALSE(probe->PrepareMultiplicity(&ctx).HasValue());
  EXPECT_FALSE(sink->State()->published_ready);
  writer.completion = binding.State();
  EXPECT_FALSE(graph.Verify().ok());
  writer.completion = binding.Done();
  const auto dependency = reader.ready_after;
  reader.ready_after = 0;
  EXPECT_FALSE(graph.Verify().ok());
  reader.ready_after = dependency;
  ASSERT_SUCCESS(graph.Verify());

  PipelineExecutor exec(&tx, std::move(graph));
  DataChunk batch;
  size_t rows = 0;
  while (exec.NextBatch(&batch)) rows += batch.Size();
  ASSERT_SUCCESS(exec.GetStatus());
  EXPECT_EQ(rows, 4U);
  EXPECT_EQ(sink->State()->published_ready, binding.Ready());
  EXPECT_FALSE(sink->Publish(binding.Done()).ok());
}

TEST(HighProgramTest, HashFinalizationAloneCannotAuthorizeAProbe) {
  const LambHashBuild a{3}, b{4};
  auto state = std::make_shared<OocHashJoinContext>(OocHashJoinSpec{});
  state->publication = OocHashJoinContext::Publication{a};
  OocHashBuildSink writer(state);
  OocAdaptiveHashProbeSource probe(state, nullptr, {}, "probe", b.Ready());
  PipelineContext ctx(nullptr, QueryMemoryGrant{}, 1);

  state->finalized = true;
  EXPECT_FALSE(writer.Publish(b.Done()).ok());
  EXPECT_FALSE(state->published_ready);
  ASSERT_SUCCESS(writer.Publish(a.Done()));
  EXPECT_FALSE(probe.Open(&ctx).ok());
  EXPECT_FALSE(probe.OpenParallel(&ctx, 2).ok());
  DataChunk batch;
  EXPECT_FALSE(TestNextChunk(probe, &ctx, &batch, 1).HasValue());
  EXPECT_FALSE(TestNextChunkParallel(probe, &ctx, 0, &batch, 1).HasValue());
  EXPECT_FALSE(state->probe_opened);
}

TEST(HighProgramTest, DriverNeverPublishesAfterAStageFailure) {
  struct FailingSink final : PipelineSink {
    explicit FailingSink(int failure) : stop(failure) {}
    int stop;
    int calls{};
    Status Step() {
      return ++calls == stop ? Status::kNoSpace : Status::kSuccess;
    }
    Status Init(PipelineContext*, size_t) override { return Step(); }
    Status ConsumeTile(PipelineContext*, size_t, const TileView&) override {
      return Step();
    }
    Status Combine(PipelineContext*) override { return Step(); }
    StatusOr<std::shared_ptr<PipelineSource>> Finalize(
        PipelineContext*) override {
      ++calls;
      return Status::kNoSpace;
    }
    std::string Describe() const override { return "FailingSink"; }
  };
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create("stage_error_" + RandomString()));
  const ScopeExit cleanup([&] { db->DeleteAll(); });
  auto tx = db->BeginReadOnlyContext();
  Plan plan = std::make_shared<DistinctPlan>(Input("t"));

  for (int stop = 1; stop <= 4; ++stop) {
    ASSIGN_OR_ASSERT_FAIL(PipelineGraph, graph,
                          PipelineLowering::Lower(plan, tx, {}));
    auto sink = std::make_shared<FailingSink>(stop);
    auto binding = graph.stages.front().output_binding;
    ASSERT_TRUE(binding);
    graph.stages.front().sink = sink;
    PipelineExecutor exec(&tx, std::move(graph));
    DataChunk batch;

    EXPECT_FALSE(exec.NextBatch(&batch));
    EXPECT_EQ(exec.GetStatus().GetCode(), StatusCode::kNoSpace);
    EXPECT_EQ(sink->calls, stop);
    EXPECT_FALSE(binding->Bound());
  }
}

TEST(HighProgramTest, SingletonBlockersForwardRowsAndLoseTheirCompletion) {
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create("singleton_" + RandomString()));
  const ScopeExit cleanup([&] { db->DeleteAll(); });
  auto ctx = db->BeginReadOnlyContext();
  const auto source = Input("t");
  const auto key = ColumnValueExp("t.k");
  for (size_t expected : {0U, 1U}) {
    SCOPED_TRACE(expected);
    const auto one = std::make_shared<LimitPlan>(source, 1, 3 - expected);
    auto sorted = std::make_shared<SortPlan>(
        one, std::vector<SortKey>{
                 {.expression = key, .ascending = true, .nulls_first = true}});
    Plan plan = std::make_shared<DistinctPlan>(sorted);
    const auto high = ImportHigh(plan);
    ASSERT_SUCCESS(high.GetStatus());
    auto code = high.Instructions();
    ASSERT_EQ(code.size(), 4U);
    for (size_t i : {2U, 3U}) {
      EXPECT_TRUE(code[i].singleton_identity);
      EXPECT_EQ(code[i].working_set_bytes, 0U);
      EXPECT_FALSE(code[i].Completion(i));
      EXPECT_FALSE(code[i].ResultType(1));
    }
    EXPECT_NE(high.Explain().find("singleton_identity"), std::string::npos);
    HighProgram::Tail stale(code.begin(), code.end());
    stale[2].inputs.front().producer = 0;
    EXPECT_FALSE(VerifyLamb(stale, high.Output()).ok());
    LambEditor edit(HighProgram::Tail(code.begin(), code.end()));
    ASSERT_SUCCESS(edit.ReplaceOperand({2, 0}, 0));
    auto restored = std::move(edit).Finish();
    ASSERT_SUCCESS(restored.GetStatus());
    for (size_t i : {2U, 3U}) {
      EXPECT_FALSE(restored.Instructions()[i].singleton_identity);
      EXPECT_TRUE(restored.Instructions()[i].Completion(i));
    }

    ASSIGN_OR_ASSERT_FAIL(PipelineGraph, graph,
                          PipelineLowering::Lower(plan, ctx));
    ASSERT_SUCCESS(graph.Verify());
    ASSERT_EQ(graph.stages.size(), 1U);
    PipelineExecutor exec(&ctx, std::move(graph));
    DataChunk batch;
    EXPECT_EQ(exec.NextBatch(&batch), expected);
    if (expected) EXPECT_EQ(batch.RowAt(0), Row({Value(), Value(2), Value(9)}));
    EXPECT_EQ(exec.NextBatch(&batch), 0U);
    ASSERT_SUCCESS(exec.GetStatus());
  }
}

TEST(HighProgramTest, SingletonElisionRequiresAnInputProofAndTotalKeys) {
  const auto source = Input("t");
  const auto one = std::make_shared<LimitPlan>(source, 1, 0);
  const auto k = ColumnValueExp("t.k");
  const auto checked = BinaryExpressionExp(k, BinaryOperation::kDivide,
                                           ConstantValueExp(Value(0)));
  const auto check = [&](const Plan& child, Expression key, size_t limit,
                         size_t offset, bool identity) {
    const auto high = ImportHigh(std::make_shared<TopNPlan>(
        child,
        std::vector<TopNKey>{
            {.expression = key, .ascending = true, .nulls_first = true}},
        limit, offset));
    ASSERT_SUCCESS(high.GetStatus());
    const auto& top = high.Instructions().back();
    EXPECT_EQ(top.singleton_identity, identity);
    EXPECT_EQ(top.CompletionIndex().has_value(), !identity);
  };

  check(one, k, 1, 0, true);
  check(source, k, 1, 0, false);
  check(one, k, 0, 0, false);
  check(one, k, 1, 1, false);
  check(one, checked, 1, 0, false);
  auto map = std::make_shared<ProjectionPlan>(
      one, std::vector<NamedExpression>{{"x", checked}});
  check(map, ColumnValueExp("x"), 1, 0, false);
  const auto distinct = ImportHigh(
      std::make_shared<DistinctPlan>(one, std::vector<Expression>{checked}));
  ASSERT_SUCCESS(distinct.GetStatus());
  EXPECT_FALSE(distinct.Instructions().back().singleton_identity);
}

TEST(HighProgramTest, BlockingStagesRejectAnotherWritersCompletion) {
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create("high_writers_" + RandomString()));
  auto tx = db->BeginReadOnlyContext();
  Plan distinct = std::make_shared<DistinctPlan>(Input("t"));
  Plan plan = std::make_shared<TopNPlan>(
      distinct,
      std::vector<TopNKey>{{.expression = ColumnValueExp("t.x"),
                            .ascending = false,
                            .nulls_first = false}},
      2, 0);
  const auto high = ImportHigh(plan);
  ASSERT_SUCCESS(high.GetStatus());
  for (const auto& n : high.Instructions()) {
    if (n.op != HighOp::kDistinct && n.op != HighOp::kTopN) continue;
    EXPECT_EQ(n.ResultType(1), LambType::kDone);
    EXPECT_EQ(n.ResultType(2), LambType::kReady);
    EXPECT_FALSE(n.ResultType(3));
  }

  ASSIGN_OR_ASSERT_FAIL(PipelineGraph, graph,
                        PipelineLowering::Lower(plan, tx, {}));
  ASSERT_SUCCESS(graph.Verify());
  ASSERT_GE(graph.stages.size(), 3U);
  auto& first = graph.stages[0];
  auto& second = graph.stages[1];
  ASSERT_TRUE(first.completion);
  ASSERT_TRUE(second.completion);
  ASSERT_NE(first.completion, second.completion);
  ASSERT_TRUE(second.output_binding);
  std::swap(first.completion, second.completion);
  EXPECT_FALSE(graph.Verify().ok());
  EXPECT_FALSE(
      second.output_binding->Bind(second.source, second.completion).ok());
  EXPECT_FALSE(second.output_binding->Bound());
  std::swap(first.completion, second.completion);

  PipelineExecutor exec(&tx, std::move(graph));
  DataChunk batch;
  ASSERT_TRUE(exec.NextBatch(&batch));
  ASSERT_EQ(batch.Size(), 2U);
  EXPECT_EQ(batch.RowAt(0)[2], Value(9));
  EXPECT_EQ(batch.RowAt(1)[2], Value(7));
  EXPECT_FALSE(exec.NextBatch(&batch));
  ASSERT_SUCCESS(exec.GetStatus());
}

TEST(HighProgramTest, ProbeCannotHideADeferredDependency) {
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create("deferred_probe_" + RandomString()));
  const ScopeExit cleanup([&] { db->DeleteAll(); });
  auto tx = db->BeginReadOnlyContext();
  Plan distinct = std::make_shared<DistinctPlan>(Input("t"));
  ASSIGN_OR_ASSERT_FAIL(PipelineGraph, graph,
                        PipelineLowering::Lower(distinct, tx, {}));
  ASSERT_EQ(graph.stages.size(), 2U);
  auto& reader = graph.stages.back();
  ASSERT_EQ(reader.source, graph.stages.front().output_binding);

  reader.source = std::make_shared<OocAdaptiveHashProbeSource>(
      std::make_shared<OocHashJoinContext>(OocHashJoinSpec{}), reader.source,
      std::vector<std::shared_ptr<PipelineOperator>>{});
  ASSERT_SUCCESS(graph.Verify());
  reader.ready_after = 0;

  EXPECT_FALSE(graph.Verify().ok());
}

TEST(HighProgramTest, ReductionPublishesOnlyItsOwnCompletedUpdates) {
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create("high_done_" + RandomString()));
  auto tx = db->BeginReadOnlyContext();
  auto plan = std::make_shared<HashAggregatePlan>(
      Input("t"),
      AggregatePayload{
          .group_keys = {},
          .aggregates = {NamedExpression(
              "total", AggregateExpressionExp(AggregationType::kSum,
                                              ColumnValueExp("t.x")))}});

  ASSIGN_OR_ASSERT_FAIL(PipelineGraph, graph,
                        PipelineLowering::Lower(plan, tx, {}));
  ASSERT_SUCCESS(graph.Verify());
  ASSERT_GE(graph.stages.size(), 2U);
  auto& stage = graph.stages.front();
  ASSERT_TRUE(stage.output_binding);
  ASSERT_TRUE(stage.completion);
  auto done = *stage.completion;
  EXPECT_EQ(done.result, 2U);
  const LambValue ready{done.producer, 3};
  EXPECT_EQ(stage.output_binding->RequiredReady(), ready);
  EXPECT_FALSE(stage.output_binding->Bind(nullptr, done).ok());
  stage.output_binding->RequireReady(done);
  EXPECT_FALSE(graph.Verify().ok());
  EXPECT_FALSE(stage.output_binding->Bind(stage.source, done).ok());
  stage.output_binding->RequireReady(ready);
  auto wrong = done;
  ++wrong.producer;
  stage.completion = wrong;
  EXPECT_FALSE(graph.Verify().ok());
  EXPECT_FALSE(stage.output_binding->Bind(stage.source, wrong).ok());
  EXPECT_FALSE(stage.output_binding->Bound());
  stage.completion = done;

  DeferredPipelineSource local;
  local.RequireReady(ready);
  ASSERT_SUCCESS(local.Bind(stage.source, done));
  EXPECT_FALSE(local.Bind(stage.source, done).ok());
  EXPECT_EQ(local.Bound(), stage.source);

  PipelineExecutor exec(&tx, std::move(graph));
  DataChunk batch;
  ASSERT_TRUE(exec.NextBatch(&batch));
  ASSERT_EQ(batch.Size(), 1U);
  EXPECT_EQ(batch.RowAt(0)[0], Value(21));
  EXPECT_FALSE(exec.NextBatch(&batch));
  ASSERT_SUCCESS(exec.GetStatus());
}

TEST(HighProgramTest, AggregateTraitsSeparateSharingFromGroupElision) {
  using A = AggregationType;
  using Use = HighMultiplicity::Use;
  const Schema input(
      "t", {Column("i", ValueType::kInt64), Column("d", ValueType::kDouble)});

  for (size_t slot : {0U, 1U}) {
    const auto value = ColumnValueExp(slot ? "t.d" : "t.i");
    const AggregateExpression sum(A::kSum, value);
    const AggregateExpression avg(A::kAvg, value);
    StateBindings bindings;

    bindings.Define(&sum, input, slot);
    bindings.Define(&avg, input, slot);
    const auto sum_traits = LambAggregateTraits::Analyze(sum, input, slot);
    const auto avg_traits = LambAggregateTraits::Analyze(avg, input, slot);

    EXPECT_EQ(bindings.updates.size(), 1U);
    EXPECT_TRUE(bindings.exact_input.front());
    EXPECT_EQ(bindings.use, Use::kOrdered);
    EXPECT_EQ(sum_traits.use, slot ? Use::kOrdered : Use::kRuns);
    EXPECT_FALSE(sum_traits.group_elision);
    EXPECT_EQ(avg_traits.group_elision, slot == 1);
    EXPECT_EQ(avg_traits.needs_count_bound, slot == 1);
  }
}

TEST(HighProgramTest, AggregateModifiersBlockSimpleTransitions) {
  const auto value = ColumnValueExp("t.i");
  const Schema schema("t", {Column("i", ValueType::kInt64)});
  const auto check = [&](const AggregateExpression& agg) {
    const auto traits = LambAggregateTraits::Analyze(agg, schema, 0);
    EXPECT_FALSE(LambAggregateTraits::Simple(agg));
    EXPECT_FALSE(traits.shared_transition);
    EXPECT_FALSE(traits.group_elision);
    EXPECT_EQ(traits.use, HighMultiplicity::Use::kOrdered);
  };
  AggregateExpression filtered(AggregationType::kMin, value);
  AggregateExpression grouped(AggregationType::kMin, value);
  AggregateExpression limited(AggregationType::kMin, value);

  filtered.SetWhereFilter(ConstantValueExp(Value(true)));
  grouped.SetInnerGroupBy({value});
  limited.SetInnerLimit(1);

  check(AggregateExpression(AggregationType::kMin, value, true));
  check(filtered);
  check(grouped);
  check(limited);
}

TEST(HighProgramTest, ComputedKeysCannotRelaxOrderedAggregateInputs) {
  using Use = HighMultiplicity::Use;
  const auto input = std::make_shared<ValuesPlan>(
      Schema("t",
             {Column("k", ValueType::kInt64), Column("x", ValueType::kDouble)}),
      std::vector<Row>{Row({Value(1), Value(1.5)})});
  const auto key = BinaryExpressionExp(
      ColumnValueExp("t.k"), BinaryOperation::kAdd, ConstantValueExp(Value(1)));
  const NamedExpression sum("s", AggregateExpressionExp(AggregationType::kSum,
                                                        ColumnValueExp("t.x")));
  const NamedExpression minimum(
      "m", AggregateExpressionExp(AggregationType::kMin, key));

  for (const bool computed : {false, true}) {
    for (const bool reverse : {false, true}) {
      auto plan = std::make_shared<HashAggregatePlan>(
          input,
          AggregatePayload{.group_keys = {NamedExpression(
                               "g", computed ? key : ColumnValueExp("t.k"))},
                           .aggregates = {reverse ? minimum : sum,
                                          reverse ? sum : minimum}});
      const auto high = ImportHigh(plan);

      ASSERT_SUCCESS(high.GetStatus());
      const auto reduction = high.Instructions().back().Reduction();
      ASSERT_TRUE(reduction && reduction->bindings);
      EXPECT_EQ(reduction->bindings->use, Use::kOrdered)
          << computed << " " << reverse;
    }
  }
}

TEST(HighProgramTest, RejectsIncompatibleSharedAggregateState) {
  auto column = ColumnValueExp("t.x");
  auto plan = std::make_shared<HashAggregatePlan>(
      Input("t"),
      AggregatePayload{
          .group_keys = {NamedExpression("k", ColumnValueExp("t.k"))},
          .aggregates = {
              NamedExpression(
                  "s", AggregateExpressionExp(AggregationType::kSum, column)),
              NamedExpression("m", AggregateExpressionExp(AggregationType::kMin,
                                                          column))}});
  const auto high = ImportHigh(plan);
  ASSERT_SUCCESS(high.GetStatus());
  auto view = high.Instructions();
  HighProgram::Tail code(view.begin(), view.end());
  auto reduction = std::make_shared<LambReduction>(*code.back().Reduction());
  auto bindings = std::make_shared<StateBindings>(*reduction->bindings);
  reduction->bindings = bindings;
  code.back().Stage()->attrs = reduction;
  ASSERT_EQ(bindings->updates.size(), 2U);
  ASSERT_SUCCESS(VerifyLamb(code, high.Output()));

  bindings->exact_input[0] = true;
  EXPECT_FALSE(VerifyLamb(code, high.Output()).ok());
  bindings->exact_input[0] = false;
  bindings->use = HighMultiplicity::Use::kOrdered;
  EXPECT_FALSE(VerifyLamb(code, high.Output()).ok());
  bindings->use = HighMultiplicity::Use::kRuns;
  ASSERT_SUCCESS(VerifyLamb(code, high.Output()));

  bindings->updates.pop_back();
  bindings->states[1] = 0;
  reduction->transitions[1].state = reduction->transitions[0].state;

  EXPECT_FALSE(VerifyLamb(code, high.Output()).ok());
}

TEST(HighProgramTest, VerifyLambReadsBoundStatesWithoutRepair) {
  Plan plan = std::make_shared<HashAggregatePlan>(
      Input("t"),
      AggregatePayload{
          .group_keys = {NamedExpression("k", ColumnValueExp("t.k"))},
          .aggregates = {NamedExpression(
              "total", AggregateExpressionExp(AggregationType::kSum,
                                              ColumnValueExp("t.x")))}});
  const auto high = ImportHigh(plan);
  ASSERT_SUCCESS(high.GetStatus());
  auto view = high.Instructions();
  HighProgram::Tail code(view.begin(), view.end());
  ASSERT_EQ(code.back().Reduction()->transitions.size(), 1U);
  const auto original = high.Explain();
  ASSERT_SUCCESS(VerifyLamb(view, high.Output()));

  auto altered = std::make_shared<LambReduction>(*code.back().Reduction());
  code.back().Stage()->attrs = altered;
  altered->transitions.front().state.producer = 0;
  auto status = VerifyLamb(code, high.Output());

  EXPECT_EQ(status.GetCode(), StatusCode::kInvalidArgument);
  EXPECT_NE(status.GetMessage().find("invalid transition"), std::string::npos);
  EXPECT_EQ(code.back().Reduction()->transitions.front().state.producer, 0U);
  EXPECT_EQ(high.Explain(), original);
}

TEST(HighProgramTest, SortBoundsRequireMatchingPayloadAndKeepExplicitZero) {
  const Plan source = Input("t");
  LambOp op;
  op.schema = source->GetSchema();
  op.op = HighOp::kSlice;
  op.attrs = LambSlice{0, 0};

  const auto empty = ImportHigh(source, {op});
  op.attrs = LambSlice{std::nullopt, 1};
  const auto offset = ImportHigh(source, {op});

  ASSERT_SUCCESS(empty.GetStatus());
  EXPECT_TRUE(empty.Cardinality(1).KnownEmpty());
  ASSERT_SUCCESS(offset.GetStatus());
  EXPECT_EQ(offset.Cardinality(1).rows, 2U);
  op.op = HighOp::kTopN;
  EXPECT_FALSE(ImportHigh(source, {op}).Valid());
  op.attrs = LambTopN{{}, 2, 0, true};
  EXPECT_FALSE(ImportHigh(source, {op}).Valid());
  op.op = HighOp::kOrder;
  EXPECT_FALSE(ImportHigh(source, {op}).Valid());
  op.op = HighOp::kMinMaxIndex;
  op.attrs = LambMinMax{op.schema.ColumnCount()};
  EXPECT_FALSE(ImportHigh(source, {op}).Valid());
}

TEST(HighProgramTest, OrderedDistinctKeepsItsPrefixAcrossSpill) {
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create("distinct_order_" + RandomString()));
  const ScopeExit cleanup([&] { db->DeleteAll(); });
  auto ctx = db->BeginReadOnlyContext();
  const Schema schema(
      "t", {Column("k", ValueType::kInt64), Column("x", ValueType::kInt64)});
  std::vector<Row> input;
  for (int i = 63; i >= 0; --i)
    for (int x : {4, 2, 4}) input.emplace_back(Row({Value(i), Value(x)}));
  auto source = std::make_shared<ValuesPlan>(schema, std::move(input));
  const auto k = ColumnValueExp("t.k");
  auto sorted = std::make_shared<SortPlan>(
      source, std::vector<SortKey>{
                  {.expression = k, .ascending = true, .nulls_first = true}});
  auto all = std::make_shared<DistinctPlan>(sorted);
  Plan plan = std::make_shared<DistinctPlan>(all, std::vector<Expression>{k});
  auto high = ImportHigh(plan);
  ASSERT_SUCCESS(high.GetStatus());
  const auto* inner = FindInstruction(high, all.get());
  ASSERT_NE(inner, nullptr);
  ASSERT_EQ(inner->op, HighOp::kDistinct);
  EXPECT_TRUE(inner->Distinct()->ordered);
  ASSERT_EQ(inner->provided_order.size(), 1U);
  EXPECT_EQ(inner->provided_order.front().slot, 0U);
  EXPECT_EQ(high.Instructions().back().op, HighOp::kUniqueAdjacent);

  auto& budget = ProcessMemoryBudget::Global();
  const ScopeExit restore([&] { budget.SetTestAlwaysSpill(false); });
  for (bool spill : {false, true}) {
    budget.SetTestAlwaysSpill(spill);
    ASSIGN_OR_ASSERT_FAIL(PipelineGraph, graph,
                          PipelineLowering::Lower(plan, ctx));
    PipelineExecutor exec(&ctx, std::move(graph));
    DataChunk batch;
    int next = 0;
    while (exec.NextBatch(&batch))
      for (size_t i = 0; i < batch.Size(); ++i) {
        EXPECT_EQ(batch.RowAt(i)[0], Value(next));
        ++next;
      }
    ASSERT_SUCCESS(exec.GetStatus());
    EXPECT_EQ(next, 64);
    if (spill) EXPECT_GT(exec.Metrics().ooc.spill_bytes, 0U);
  }
}

TEST(HighProgramTest, PhysicalSortDistinctRechecksContiguityAfterEditing) {
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create("distinct_edit_" + RandomString()));
  const ScopeExit cleanup([&] { db->DeleteAll(); });
  auto ctx = db->BeginReadOnlyContext();
  const Schema schema("t", {Column("k", ValueType::kInt64)});
  const auto source = std::make_shared<ValuesPlan>(
      schema,
      std::vector<Row>{Row({Value(1)}), Row({Value(2)}), Row({Value(1)}),
                       Row({Value()}), Row({Value(2)}), Row({Value()})});
  auto sorted = std::make_shared<SortPlan>(
      source, std::vector<SortKey>{{.expression = ColumnValueExp("t.k"),
                                    .ascending = true,
                                    .nulls_first = true}});
  const auto high = ImportHigh(std::make_shared<SortDistinctPlan>(sorted));
  ASSERT_SUCCESS(high.GetStatus());
  const auto code = high.Instructions();
  ASSERT_EQ(code.size(), 3U);
  ASSERT_EQ(code.back().op, HighOp::kUniqueAdjacent);
  HighProgram::Tail stale(code.begin(), code.end());
  stale.back().inputs.front().producer = 0;
  EXPECT_FALSE(VerifyLamb(stale, high.Output()).ok());

  LambEditor edit(HighProgram::Tail(code.begin(), code.end()));
  ASSERT_SUCCESS(edit.ReplaceOperand({2, 0}, 0));
  HighQuery query{std::move(edit).Finish(), {}, {}};
  ASSERT_SUCCESS(query.program.GetStatus());
  const auto& root = query.program.Instructions().back();
  EXPECT_EQ(root.op, HighOp::kDistinct);
  EXPECT_TRUE(root.provided_order.empty());
  EXPECT_FALSE(root.Distinct()->ordered);

  PipelineGraph graph;
  ASSERT_SUCCESS(PipelineLowering::LowerHigh(query, ctx, &graph));
  PipelineExecutor exec(&ctx, std::move(graph));
  DataChunk batch;
  std::array<size_t, 3> counts{};
  while (exec.NextBatch(&batch))
    for (size_t i = 0; i < batch.Size(); ++i) {
      auto v = batch.RowAt(i)[0];
      if (v.IsNull())
        ++counts[0];
      else {
        ASSERT_TRUE(v == Value(1) || v == Value(2));
        ++counts[v.value.int_value];
      }
    }
  ASSERT_SUCCESS(exec.GetStatus());
  EXPECT_EQ(counts, (std::array<size_t, 3>{1, 1, 1}));
}

TEST(HighProgramTest, RebindingLostIncrementalPrefixRestoresTheWholeSort) {
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create("sort_prefix_" + RandomString()));
  const ScopeExit cleanup([&] { db->DeleteAll(); });
  auto ctx = db->BeginReadOnlyContext();
  const Schema schema(
      "t", {Column("k", ValueType::kInt64), Column("x", ValueType::kInt64)});
  const auto source = std::make_shared<ValuesPlan>(
      schema,
      std::vector<Row>{Row({Value(1), Value(3)}), Row({Value(2), Value(5)}),
                       Row({Value(1), Value(7)})});
  const HighOrderKey prefix{ColumnValueExp("t.k"), true, true,
                            Collation::kBinary};
  LambOp order, slice, incremental, distinct;
  order.schema = slice.schema = incremental.schema = distinct.schema = schema;
  order.op = HighOp::kOrder;
  order.attrs.emplace<LambOrdering>().keys.push_back(prefix);
  slice.op = HighOp::kSlice;
  slice.attrs.emplace<LambSlice>();
  incremental.op = HighOp::kIncrementalSort;
  auto& terms = incremental.attrs.emplace<LambIncrementalSort>();
  terms.keys.push_back(prefix);
  terms.suffix.push_back(
      {ColumnValueExp("t.x"), false, false, Collation::kBinary});
  distinct.op = HighOp::kDistinct;
  distinct.attrs.emplace<LambDistinct>().keys = LambDistinct::Slots{0};
  const auto original =
      ImportHigh(source, {order, slice, incremental, distinct});
  ASSERT_SUCCESS(original.GetStatus());
  const auto code = original.Instructions();
  ASSERT_EQ(code.size(), 5U);
  ASSERT_EQ(code[3].op, HighOp::kIncrementalSort);
  ASSERT_EQ(code.back().op, HighOp::kUniqueAdjacent);

  // Bypassing the sort directly or through the slice splits key 1 into two
  // runs.
  for (size_t user : {3U, 2U}) {
    SCOPED_TRACE(user);
    LambEditor edit(HighProgram::Tail(code.begin(), code.end()));
    ASSERT_SUCCESS(edit.GetStatus());
    (void)edit.Cardinalities();
    const auto revision = edit.Revision();

    ASSERT_SUCCESS(edit.ReplaceOperand({user, 0}, 0));
    EXPECT_EQ(edit.Revision(), revision + 1);
    HighQuery query{std::move(edit).Finish(), {}, {}};
    ASSERT_SUCCESS(query.program.GetStatus());
    const auto rebound = query.program.Instructions();
    ASSERT_EQ(rebound.size(), code.size());
    EXPECT_EQ(rebound[user].inputs.front().producer, 0U);
    ASSERT_EQ(rebound[3].op, HighOp::kOrder);
    const auto keys = rebound[3].OrderKeys();
    ASSERT_EQ(keys.size(), 2U);
    EXPECT_EQ(keys[0].column_slot, 0U);
    EXPECT_TRUE(keys[0].ascending);
    EXPECT_EQ(keys[0].nulls_first, true);
    EXPECT_EQ(keys[1].column_slot, 1U);
    EXPECT_FALSE(keys[1].ascending);
    EXPECT_EQ(keys[1].nulls_first, false);
    EXPECT_TRUE(rebound[3].SuffixKeys().empty());
    EXPECT_EQ(rebound.back().op, HighOp::kUniqueAdjacent);

    PipelineGraph graph;
    ASSERT_SUCCESS(PipelineLowering::LowerHigh(query, ctx, &graph));
    PipelineExecutor exec(&ctx, std::move(graph));
    DataChunk batch;
    std::vector<Row> rows;
    while (exec.NextBatch(&batch))
      for (size_t i = 0; i < batch.Size(); ++i) rows.push_back(batch.RowAt(i));
    ASSERT_SUCCESS(exec.GetStatus());
    EXPECT_EQ(rows, (std::vector<Row>{Row({Value(1), Value(7)}),
                                      Row({Value(2), Value(5)})}));
  }
}

TEST(HighProgramTest, OnlyIncrementalSortAcceptsSuffixKeys) {
  LambOp order;
  order.op = HighOp::kIncrementalSort;
  order.schema = Input("t")->GetSchema();
  auto& terms = order.attrs.emplace<LambIncrementalSort>();
  terms.keys.push_back({ColumnValueExp("t.k"), true, true, Collation::kNone});
  terms.suffix.push_back(
      {ColumnValueExp("t.x"), false, false, Collation::kNone});

  LambOp prefix;
  prefix.op = HighOp::kOrder;
  prefix.schema = order.schema;
  auto& key = prefix.attrs.emplace<LambOrdering>().keys.emplace_back(
      terms.keys.front());
  key.nulls_first.reset();
  const auto high = ImportHigh(Input("t"), {prefix, order});
  ASSERT_SUCCESS(high.GetStatus());
  ASSERT_EQ(high.Instructions().back().op, HighOp::kIncrementalSort);
  EXPECT_EQ(high.Instructions().back().SuffixKeys().front().column_slot, 2U);

  auto code = high.Instructions();
  HighProgram::Tail stale(code.begin(), code.end());
  stale[1].provided_order.clear();
  EXPECT_FALSE(VerifyLamb(stale, high.Output()).ok());

  for (auto replacement :
       {HighOrderKey{ColumnValueExp("t.x"), true, true, Collation::kNone},
        HighOrderKey{ColumnValueExp("t.k"), false, true, Collation::kNone},
        HighOrderKey{ColumnValueExp("t.k"), true, false, Collation::kNone},
        HighOrderKey{ColumnValueExp("t.k"), true, true,
                     Collation::kCaseInsensitive}}) {
    key = replacement;
    const auto full = ImportHigh(Input("t"), {prefix, order});
    ASSERT_SUCCESS(full.GetStatus());
    EXPECT_EQ(full.Instructions().back().op, HighOp::kOrder);
    EXPECT_EQ(full.Instructions().back().OrderKeys().size(), 2U);
  }

  order.op = HighOp::kOrder;
  EXPECT_FALSE(ImportHigh(Input("t"), {order}).Valid());
  order.op = HighOp::kSlice;
  EXPECT_FALSE(ImportHigh(Input("t"), {order}).Valid());
}

TEST(HighProgramTest, VerifyLambRejectsScopeEscapesAndStaleBindings) {
  LambOp order;
  order.op = HighOp::kOrder;
  order.schema = Input("t")->GetSchema();
  order.attrs.emplace<LambOrdering>().keys.push_back(
      {ColumnValueExp("t.k"), true, true, Collation::kNone});
  auto high = ImportHigh(Input("t"), {order});
  ASSERT_SUCCESS(high.GetStatus());
  auto view = high.Instructions();
  HighProgram::Tail code(view.begin(), view.end());
  ASSERT_EQ(code.size(), 2U);
  auto output = high.Output();
  HighRegion call{};
  call.statement = std::make_shared<SelectStatement>();
  call.caller = 1;
  call.begin = 2;
  call.root = 3;
  call.outer = order.schema;
  code[1].regions.push_back(call);
  code.push_back(view[0]);
  code.push_back(view[1]);
  code[3].inputs.front().producer = 2;
  ASSERT_SUCCESS(VerifyLamb(code, output));

  auto rejects = [&] {
    return VerifyLamb(code, output).GetCode() == StatusCode::kInvalidArgument;
  };
  code[3].inputs.front().producer = 0;
  EXPECT_TRUE(rejects());
  code[3].inputs.front().producer = 2;
  code[1].regions.front().captures = {3};
  EXPECT_TRUE(rejects());
  code[1].regions.front().captures.clear();
  code[2].attrs = LambFeedback{1};
  EXPECT_TRUE(rejects());
  code[2].attrs = view[0].attrs;
  code[3].Ordering()->keys.front().column_slot = 3;
  EXPECT_TRUE(rejects());
  code[3].Ordering()->keys.front().column_slot = 0;
}

TEST(HighProgramTest, VerifierReportsInstructionAndChecksStateOperands) {
  const auto input = Input("t");
  LambOp order;
  order.op = HighOp::kTopN;
  order.schema = input->GetSchema();
  order.attrs.emplace<LambTopN>().keys.push_back(
      {{}, true, std::nullopt, Collation::kNone, 3});
  LambOp window;
  window.op = HighOp::kWindow;
  window.schema =
      input->GetSchema() + Schema("out", {Column("r", ValueType::kInt64)});
  auto call = std::make_shared<WindowFunctionCallExpression>();
  call->function = "SUM";
  call->has_frame = true;
  call->frame_start.type = WindowFrameBoundType::kUnboundedFollowing;
  auto spec = std::make_shared<LambWindow::Spec>();
  spec->outputs.emplace_back("r", call);
  window.attrs.emplace<LambWindow>().spec = std::move(spec);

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
  LambOp node;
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
  // C0: JitBatchKernel executes the stage loop in C++ (Native() == false).
  EXPECT_EQ(exec.Metrics().native_stages, 0U);
  EXPECT_EQ(exec.Metrics().interpreted_stages, 1U);
}

TEST(HighProgramTest, InvalidCommandNeverReachesTheRuntime) {
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create("invalid_effect_" + RandomString()));
  auto ctx = db->BeginContext();
  size_t calls = 0;
  const HighCommand replay{StatementType::kCreateTable,
                           HighCommand::Mode::kReplay};
  LambOp effect;
  effect.op = HighOp::kCommand;
  effect.attrs = HighCommand{StatementType::kDelete};
  LambOp rows;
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
  if (!StageEvalEnabled()) GTEST_SKIP();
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
  DataChunk src_chunk;
  src_chunk.AdoptColumns(std::move(cols), 3);
  TileArena arena(nullptr, TileArenaBilling::kExternallyAccounted);
  TileView src, out;
  ASSERT_SUCCESS(TileViewFromDataChunk(src_chunk, arena, &src));
  const std::array<uint32_t, 4> live_sel{2, 1, 2, 2};
  src.SetSelection(live_sel.data(), live_sel.size());
  auto inc = BinaryExpressionExp(ColumnValueExp("t.k"), BinaryOperation::kAdd,
                                 ConstantValueExp(Value(1)));
  auto equal =
      BinaryExpressionExp(ColumnValueExp("t.s"), BinaryOperation::kEquals,
                          ConstantValueExp(Value("a long blue string")));
  ProjectOp op({{"inc", inc}, {"same", equal}, {"s", ColumnName("t.s")}},
               schema);
  bool exhausted = false;

  ASSERT_SUCCESS(op.ProcessTile(nullptr, src, arena, &out, &exhausted));

  EXPECT_EQ(src.Col(1).encoding, TileEncoding::kDict);
  EXPECT_EQ(out.Col(2).encoding, TileEncoding::kDict);
  ASSERT_EQ(out.Size(), 4U);
  EXPECT_EQ(out.RowAt(0)[0], Value(10));
  EXPECT_EQ(out.RowAt(0)[1], Value(1));
  EXPECT_EQ(out.RowAt(1)[0], Value(7));
  EXPECT_TRUE(out.RowAt(1)[1].IsNull());
  EXPECT_EQ(out.RowAt(2), out.RowAt(3));
  const std::array<uint32_t, 1> bad_sel{0};
  src.SetSelection(bad_sel.data(), bad_sel.size());
  EXPECT_FALSE(op.ProcessTile(nullptr, src, arena, &out, &exhausted).ok());
  EXPECT_EQ(src.Col(1).encoding, TileEncoding::kDict);
}

TEST(HighProgramTest, ParallelOutputDrainsPartialSelectedBatchesAcrossWaves) {
  struct Source final : PipelineSource {
    std::array<int, 2> next{};
    bool SupportsParallelPull() const noexcept override { return true; }
    bool SupportsParallelRoot() const noexcept override { return true; }
    std::string Describe() const override { return "SelectedSource"; }
    StatusOr<bool> NextTile(PipelineContext*, TileArena&, TileView*,
                            size_t) override {
      return StatusError(StatusCode::kRuntimeError, "unexpected serial pull");
    }
    StatusOr<bool> NextTileParallel(PipelineContext*, size_t id,
                                    TileArena& arena, TileView* out,
                                    size_t) override {
      if (next[id] == 5) return false;
      const int base = 100 * static_cast<int>(id) + 10 * next[id]++;
      DataChunk tmp;
      for (int i = 0; i < 3; ++i) tmp.Append(Row({Value(base + i)}));
      tmp.SetSelection(std::array<uint32_t, 3>{2, 0, 2});
      RETURN_IF_FAIL(TileViewFromDataChunk(tmp, arena, out));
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
  if (!StageEvalEnabled()) GTEST_SKIP();
  auto source = Input("t");
  auto add = BinaryExpressionExp(ColumnValueExp("t.x"), BinaryOperation::kAdd,
                                 ColumnValueExp("t.k"));
  std::vector<NamedExpression> outputs{{"x", ColumnName("t.x")},
                                       {"k", ColumnName("t.k")},
                                       {"x2", ColumnName("t.x")},
                                       {"sum", add}};
  auto op = std::make_shared<ProjectOp>(outputs, source->GetSchema());
  std::vector<std::shared_ptr<PipelineOperator>> ops{op};
  DataChunk src_chunk;
  src_chunk.Reset(source->GetSchema());
  src_chunk.Append(Row({Value(3), Value(4), Value(7)}));
  TileArena arena(nullptr, TileArenaBilling::kExternallyAccounted);
  TileView batch, scratch;
  ASSERT_SUCCESS(TileViewFromDataChunk(src_chunk, arena, &batch));
  const void* x = batch.Col(2).data;
  const void* k = batch.Col(0).data;
  bool exhausted = false;

  ASSERT_SUCCESS(ApplyOperatorChainTile(nullptr, ops, arena, &batch, &scratch,
                                        &exhausted));

  // Immutable TileView shares every unfiltered passthrough column zero-copy
  // while leaving inputs intact for sibling readers.
  EXPECT_EQ(batch.Col(0).data, x);
  EXPECT_EQ(batch.Col(2).data, x);
  EXPECT_EQ(batch.Col(1).data, k);
  EXPECT_EQ(batch.ValueAt(0, 0), Value(7));
  EXPECT_EQ(batch.ValueAt(3, 0), Value(10));
}

TEST(HighProgramTest, ProjectionKeepsRowsAndDictionaryUntilDenseConsumer) {
  Schema schema(
      "t", {Column("k", ValueType::kInt64), Column("v", ValueType::kVarChar)});
  auto pred =
      BinaryExpressionExp(ColumnValueExp("t.k"), BinaryOperation::kGreaterThan,
                          ConstantValueExp(Value(0)));
  std::vector<std::shared_ptr<PipelineOperator>> ops{
      std::make_shared<FilterOp>(pred, schema),
      std::make_shared<ProjectOp>(
          std::vector<NamedExpression>{{"v", ColumnName("t.v")}}, schema)};
  DataChunk src_chunk;
  src_chunk.Reset(schema, 4);
  const std::array<int64_t, 4> ints{0, 1, 0, 2};
  auto dict = std::make_shared<const std::vector<std::string>>(
      std::vector<std::string>{"left", "right"});
  const std::array<uint8_t, 4> codes{0, 1, 1, 0};
  src_chunk.ColumnAt(0).AppendIntBatch(ValueType::kInt64, false, ints.data(),
                                       nullptr, 4);
  src_chunk.ColumnAt(1).AppendDictCodeBatch(dict, codes.data(), nullptr, 4);
  src_chunk.CommitBatchAppend(4);
  TileArena arena(nullptr, TileArenaBilling::kExternallyAccounted);
  TileView batch, scratch;
  ASSERT_SUCCESS(TileViewFromDataChunk(src_chunk, arena, &batch));
  bool exhausted = false;

  ASSERT_SUCCESS(ApplyOperatorChainTile(nullptr, ops, arena, &batch, &scratch,
                                        &exhausted, false));

  ASSERT_TRUE(batch.HasSelection());
  EXPECT_EQ(batch.PhysicalSize(), 4U);
  EXPECT_EQ(batch.Size(), 2U);
  ASSERT_EQ(batch.Col(0).encoding, TileEncoding::kDict);
  EXPECT_NE(batch.Col(0).meta.dict.dict_id, 0U);
  TileView batch2;
  ASSERT_SUCCESS(TileViewFromDataChunk(src_chunk, arena, &batch2));
  EXPECT_NE(batch2.Col(1).meta.dict.dict_id, 0U);
  EXPECT_NE(batch2.Col(1).meta.dict.dict_id, batch.Col(0).meta.dict.dict_id);
  EXPECT_EQ(batch.ValueAt(0, 0), Value("right"));
  EXPECT_EQ(batch.ValueAt(0, 1), Value("left"));
  ASSERT_SUCCESS(batch.CompactInto(arena, &scratch, /*copy_strings=*/false));
  EXPECT_FALSE(scratch.HasSelection());
  ASSERT_EQ(scratch.Size(), 2U);
  EXPECT_EQ(scratch.ValueAt(0, 0), Value("right"));
  EXPECT_EQ(scratch.ValueAt(0, 1), Value("left"));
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
    StatusOr<bool> NextTile(PipelineContext*, TileArena&, TileView*,
                            size_t) override {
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

TEST(HighProgramTest, SharedBlockingStateChargedOnceAcrossConsumers) {
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create("shared_grant_" + RandomString()));
  const ScopeExit cleanup([&] { db->DeleteAll(); });
  auto ctx = db->BeginReadOnlyContext();
  auto sorted = std::make_shared<SortPlan>(
      Input("t"), std::vector<SortKey>{{.expression = ColumnValueExp("t.k"),
                                        .ascending = true,
                                        .nulls_first = false}});
  auto shared = std::make_shared<SetOperationPlan>(
      std::vector<Plan>{sorted, sorted}, SetOperationKind::kUnionAll);

  auto one = PipelineLowering::Bind(sorted, ctx);
  auto both = PipelineLowering::Bind(shared, ctx);

  ASSERT_SUCCESS(one.program.GetStatus());
  ASSERT_SUCCESS(both.program.GetStatus());
  ASSERT_GT(one.memory.working_set, 0U);
  EXPECT_EQ(both.memory.working_set, one.memory.working_set);
  EXPECT_EQ(both.memory.working_set,
            both.program.Instructions()[1].working_set_bytes);
  EXPECT_EQ(one.memory.input.WorkRows(), 3U);
  EXPECT_EQ(one.memory.stream, one.memory.working_set);
}

TEST(HighProgramTest, JoinWorkingSetFloorsOnlyUnreliableSmallBuilds) {
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create("join_floor_" + RandomString()));
  const ScopeExit cleanup([&] { db->DeleteAll(); });
  const Schema l_sc("l", {Column("k", ValueType::kInt64)});
  const Schema r_sc(
      "r", {Column("k", ValueType::kInt64), Column("v", ValueType::kInt64)});
  {
    auto w = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, rt, db->CreateTable(w, r_sc));
    for (int64_t i = 0; i < 10; ++i) {
      ASSERT_TRUE(rt.Insert(w.txn_, Row({Value(i), Value(i)})).HasValue());
    }
    ASSERT_SUCCESS(w.PreCommit());
  }
  auto ro = db->BeginReadOnlyContext();
  ASSIGN_OR_ASSERT_FAIL(Table, rtbl, db->GetTable(ro, "r"));
  const uint64_t fresh_gen = rtbl.LayoutGeneration();
  ASSERT_NE(fresh_gen, 0U);

  const auto make_scan = [&](size_t stats_rows, uint64_t gen,
                             size_t planned_rows) {
    auto hs = std::make_shared<HighScan>();
    hs->table = &rtbl;
    hs->schema = r_sc;
    hs->stats_rows = stats_rows;
    hs->stats_measured = stats_rows > 0;
    hs->generation = gen;
    LambOp op;
    op.op = HighOp::kScan;
    op.schema = r_sc;
    op.planned_rows = planned_rows;
    op.access_rows = stats_rows;
    op.attrs = std::shared_ptr<const HighScan>(std::move(hs));
    return op;
  };
  const auto make_join = [&](size_t left, size_t right, const Schema& r_schema,
                             size_t planned_rows = 0) {
    auto hj = std::make_shared<HighJoin>();
    hj->kind = JoinKind::kInner;
    hj->left_keys = {ColumnName("l", "k")};
    hj->right_keys = {ColumnName("r", "k")};
    LambOp op;
    op.op = HighOp::kJoin;
    op.schema = l_sc + r_schema;
    op.planned_rows = planned_rows;
    op.inputs = {{left, {}, {}}, {right, {}, {}}};
    op.attrs = std::shared_ptr<const HighJoin>(std::move(hj));
    return op;
  };
  LambOp probe;
  probe.op = HighOp::kValues;
  probe.schema = l_sc;
  probe.attrs = std::make_shared<const std::vector<Row>>(
      std::vector<Row>{Row({Value(int64_t{1})})});

  LambOp filter;
  filter.op = HighOp::kFilter;
  filter.schema = r_sc;
  filter.inputs = {{1, {}, {}}};
  filter.predicate =
      BinaryExpressionExp(ColumnValueExp("r.k"), BinaryOperation::kEquals,
                          ConstantValueExp(Value(int64_t{1})));
  filter.planned_rows = 3;

  constexpr size_t kMinJoinFloor = size_t{4} << 20;

  // Freshly measured small filter and join builds stay at the 4 MiB per-join
  // floor (not 64 MiB * 4/16), and proven-empty builds request 0.
  LambOp empty_r;
  empty_r.op = HighOp::kEmpty;
  empty_r.schema = r_sc;
  const HighProgram empty_build({probe, empty_r, make_join(0, 1, r_sc)});
  ASSERT_SUCCESS(empty_build.GetStatus());
  EXPECT_EQ(empty_build.Instructions().back().working_set_bytes, 0U);

  const HighProgram fresh_filter(
      {probe, make_scan(100, fresh_gen, 100), filter, make_join(0, 2, r_sc)});
  ASSERT_SUCCESS(fresh_filter.GetStatus());
  EXPECT_EQ(fresh_filter.Instructions().back().working_set_bytes,
            kMinJoinFloor);

  const HighProgram fresh_join_build({probe, make_scan(100, fresh_gen, 100),
                                      filter,
                                      make_join(0, 2, r_sc, /*planned_rows=*/3),
                                      make_join(0, 3, l_sc + r_sc)});
  ASSERT_SUCCESS(fresh_join_build.GetStatus());
  EXPECT_EQ(fresh_join_build.Instructions().back().working_set_bytes,
            kMinJoinFloor);

  // Exact small VALUES and LIMIT <= 16 over an unmeasured scan stay at 4 MiB.
  LambOp exact_r;
  exact_r.op = HighOp::kValues;
  exact_r.schema = r_sc;
  exact_r.attrs = std::make_shared<const std::vector<Row>>(
      std::vector<Row>{Row({Value(int64_t{1}), Value(int64_t{2})})});
  const HighProgram exact_build({probe, exact_r, make_join(0, 1, r_sc)});
  ASSERT_SUCCESS(exact_build.GetStatus());
  EXPECT_EQ(exact_build.Instructions().back().working_set_bytes, kMinJoinFloor);

  LambOp lim5;
  lim5.op = HighOp::kSlice;
  lim5.schema = r_sc;
  lim5.inputs = {{1, {}, {}}};
  lim5.attrs = LambSlice{5, 0};
  const HighProgram bounded_build(
      {probe, make_scan(0, 0, 0), lim5, make_join(0, 2, r_sc)});
  ASSERT_SUCCESS(bounded_build.GetStatus());
  EXPECT_EQ(bounded_build.Instructions().back().working_set_bytes,
            kMinJoinFloor);

  // With TryGrow (MB-3) in place, absent stats, stale generation, unknown
  // generation (0), and heuristic-only operators (kDelta/kUnnest) start at
  // the bounded 4 MiB floor instead of 64 MiB * 4 (R1-1).
  const HighProgram absent_stats(
      {probe, make_scan(0, 0, 0), filter, make_join(0, 2, r_sc)});
  ASSERT_SUCCESS(absent_stats.GetStatus());
  EXPECT_EQ(absent_stats.Instructions().back().working_set_bytes,
            kMinJoinFloor);

  const HighProgram stale_filter({probe, make_scan(100, fresh_gen + 1, 100),
                                  filter, make_join(0, 2, r_sc)});
  ASSERT_SUCCESS(stale_filter.GetStatus());
  EXPECT_EQ(stale_filter.Instructions().back().working_set_bytes,
            kMinJoinFloor);

  const HighProgram stale_scan(
      {probe, make_scan(5, fresh_gen + 1, 5), make_join(0, 1, r_sc)});
  ASSERT_SUCCESS(stale_scan.GetStatus());
  EXPECT_EQ(stale_scan.Instructions().back().working_set_bytes, kMinJoinFloor);

  const HighProgram zero_gen(
      {probe, make_scan(100, 0, 100), filter, make_join(0, 2, r_sc)});
  ASSERT_SUCCESS(zero_gen.GetStatus());
  EXPECT_EQ(zero_gen.Instructions().back().working_set_bytes, kMinJoinFloor);

  LambOp unnest;
  unnest.op = HighOp::kUnnest;
  unnest.schema = r_sc;
  unnest.planned_rows = 10;
  unnest.attrs = std::make_shared<const HighSource>();
  const HighProgram unnest_build({probe, unnest, make_join(0, 1, r_sc)});
  ASSERT_SUCCESS(unnest_build.GetStatus());
  EXPECT_EQ(unnest_build.Instructions().back().working_set_bytes,
            kMinJoinFloor);

  // Unknown-selectivity unary filter/map/alias over a fresh measured scan
  // cannot expand rows past its input, avoiding the 64 MiB escalation (q44).
  LambOp unknown_filter = filter;
  unknown_filter.planned_rows = 0;
  LambOp map_over_filter;
  map_over_filter.op = HighOp::kMap;
  map_over_filter.schema = r_sc;
  map_over_filter.inputs = {{2, {}, {}}};
  LambOp est_filter = filter;
  est_filter.inputs = {{3, {}, {}}};
  est_filter.planned_rows = 5;
  const HighProgram fresh_unknown_filter({probe, make_scan(5, fresh_gen, 5),
                                          unknown_filter, map_over_filter,
                                          est_filter, make_join(0, 4, r_sc)});
  ASSERT_SUCCESS(fresh_unknown_filter.GetStatus());
  EXPECT_EQ(fresh_unknown_filter.Instructions().back().working_set_bytes,
            kMinJoinFloor);

  // The same unknown-selectivity filter over a stale scan also stays at 4 MiB.
  LambOp stale_est_filter = filter;
  stale_est_filter.inputs = {{2, {}, {}}};
  stale_est_filter.planned_rows = 5;
  const HighProgram stale_unknown_filter({probe, make_scan(5, fresh_gen + 1, 5),
                                          unknown_filter, stale_est_filter,
                                          make_join(0, 3, r_sc)});
  ASSERT_SUCCESS(stale_unknown_filter.GetStatus());
  EXPECT_EQ(stale_unknown_filter.Instructions().back().working_set_bytes,
            kMinJoinFloor);
}

TEST(HighProgramTest, OrderSurvivesProjectionOnlyThroughTheFirstMissingKey) {
  auto sorted = std::make_shared<SortPlan>(
      Input("t"), std::vector<SortKey>{{.expression = ColumnValueExp("t.k"),
                                        .ascending = false,
                                        .nulls_first = true},
                                       {.expression = ColumnValueExp("t.x"),
                                        .ascending = true,
                                        .nulls_first = false}});
  auto reordered = std::make_shared<ProjectionPlan>(
      sorted, std::vector<ColumnName>{ColumnName("t.x"), ColumnName("t.k")});
  auto suffix = std::make_shared<ProjectionPlan>(
      sorted, std::vector<ColumnName>{ColumnName("t.x")});

  auto complete = ImportHigh(std::make_shared<DistinctPlan>(reordered));
  auto missing = ImportHigh(std::make_shared<DistinctPlan>(suffix));
  auto partial = ImportHigh(std::make_shared<DistinctPlan>(sorted));
  auto on = ImportHigh(std::make_shared<DistinctPlan>(
      reordered, std::vector<Expression>{ColumnValueExp("t.x")}));

  ASSERT_SUCCESS(complete.GetStatus());
  const auto& root = complete.Instructions().back();
  ASSERT_EQ(root.op, HighOp::kUniqueAdjacent);
  ASSERT_EQ(root.provided_order.size(), 2U);
  EXPECT_EQ(root.provided_order[0].slot, 1U);
  EXPECT_FALSE(root.provided_order[0].ascending);
  EXPECT_EQ(root.provided_order[0].nulls_first, true);
  EXPECT_EQ(root.provided_order[1].slot, 0U);
  EXPECT_EQ(root.working_set_bytes, 0U);
  for (const auto* high : {&missing, &partial, &on}) {
    ASSERT_SUCCESS(high->GetStatus());
    EXPECT_EQ(high->Instructions().back().op, HighOp::kDistinct);
  }
  EXPECT_TRUE(missing.Instructions()[2].provided_order.empty());
}

TEST(HighProgramTest, MixedProjectionKeepsOnlyDirectLeadingOrderForDistinct) {
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create("distinct_map_" + RandomString()));
  auto tx = db->BeginReadOnlyContext();
  const auto k = ColumnValueExp("t.k"), x = ColumnValueExp("t.x");
  const auto source = std::make_shared<ValuesPlan>(
      Schema("t",
             {Column("k", ValueType::kInt64), Column("x", ValueType::kInt64)}),
      std::vector<Row>{Row({Value(1), Value(7)}), Row({Value(1), Value(5)})});
  const auto sorted = std::make_shared<SortPlan>(
      source, std::vector<SortKey>{
                  {.expression = k, .ascending = false, .nulls_first = true},
                  {.expression = x, .ascending = true, .nulls_first = false}});
  auto project = [&](Expression direct, int64_t delta) {
    auto payload = BinaryExpressionExp(x, BinaryOperation::kAdd,
                                       ConstantValueExp(Value(delta)));
    return std::make_shared<ProjectionPlan>(
        sorted,
        std::vector<NamedExpression>{{"payload", payload}, {"key", direct}});
  };
  auto on_key = [](Plan map) {
    return std::make_shared<DistinctPlan>(
        map, std::vector<Expression>{ColumnValueExp("key")});
  };
  auto map = project(k, 1);
  const auto plan = on_key(map);
  const auto high = ImportHigh(plan);

  ASSERT_SUCCESS(high.GetStatus());
  const auto* projected = FindInstruction(high, map.get());
  ASSERT_TRUE(projected);
  EXPECT_TRUE(projected->projection.empty());
  ASSERT_EQ(projected->provided_order.size(), 1U);
  EXPECT_EQ(projected->provided_order.front().slot, 1U);
  EXPECT_FALSE(projected->provided_order.front().ascending);
  EXPECT_EQ(projected->provided_order.front().nulls_first, true);
  EXPECT_EQ(high.Instructions().back().op, HighOp::kUniqueAdjacent);
  for (const auto& other :
       {on_key(project(x, 1)), std::make_shared<DistinctPlan>(map),
        std::make_shared<DistinctPlan>(
            map, std::vector<Expression>{ColumnValueExp("payload")})}) {
    const auto fallback = ImportHigh(other);
    ASSERT_SUCCESS(fallback.GetStatus());
    EXPECT_EQ(fallback.Instructions().back().op, HighOp::kDistinct);
  }

  for (bool overflow : {false, true}) {
    const auto query = overflow ? on_key(project(k, INT64_MAX - 6)) : plan;
    ASSIGN_OR_ASSERT_FAIL(PipelineGraph, graph,
                          PipelineLowering::Lower(query, tx));
    PipelineExecutor exec(&tx, std::move(graph));
    DataChunk batch;
    std::vector<Row> rows;
    while (exec.NextBatch(&batch))
      for (size_t i = 0; i < batch.Size(); ++i) rows.push_back(batch.RowAt(i));

    if (overflow) {
      // Only the second row of the same run fails. It must still be evaluated.
      EXPECT_EQ(exec.GetStatus().GetCode(), StatusCode::kIsInfinity);
    } else {
      ASSERT_SUCCESS(exec.GetStatus());
      ASSERT_EQ(rows.size(), 1U);
      EXPECT_EQ(rows.front(), Row({Value(6), Value(1)}));
    }
  }
}

TEST(HighProgramTest, DistinctOnUsesOnlyTheContiguousKeyPrefix) {
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create("distinct_prefix_" + RandomString()));
  const ScopeExit cleanup([&] { db->DeleteAll(); });
  auto tx = db->BeginReadOnlyContext();
  const auto k = ColumnValueExp("t.k"), s = ColumnValueExp("t.s"),
             x = ColumnValueExp("t.x");
  auto sorted = std::make_shared<SortPlan>(
      Input("t"),
      std::vector<SortKey>{
          {.expression = k, .ascending = true, .nulls_first = true},
          {.expression = s, .ascending = true, .nulls_first = true},
          {.expression = x, .ascending = false, .nulls_first = false}});
  auto distinct = [&](std::vector<Expression> keys) {
    return std::make_shared<DistinctPlan>(sorted, std::move(keys));
  };
  Plan plan = distinct({s, k});
  const auto high = ImportHigh(plan);
  ASSERT_SUCCESS(high.GetStatus());
  const auto code = high.Instructions();
  const auto& root = code.back();
  ASSERT_EQ(root.op, HighOp::kUniqueAdjacent);
  EXPECT_EQ(root.inputs.front().keys, (LambDistinct::Slots{1, 0}));
  EXPECT_EQ(root.Distinct()->Readers().size(), 2U);
  EXPECT_EQ(root.working_set_bytes, 0U);
  HighProgram::Tail changed(code.begin(), code.end());
  changed.back().inputs.front().keys[0] = 2;
  EXPECT_FALSE(VerifyLamb(changed, high.Output()).ok());

  ASSIGN_OR_ASSERT_FAIL(PipelineGraph, graph,
                        PipelineLowering::Lower(plan, tx));
  ASSERT_SUCCESS(graph.Verify());
  ASSERT_EQ(graph.stages.size(), 2U);
  PipelineExecutor exec(&tx, std::move(graph));
  DataChunk batch;
  std::vector<Row> rows;
  while (exec.NextBatch(&batch))
    for (size_t i = 0; i < batch.Size(); ++i) rows.push_back(batch.RowAt(i));

  ASSERT_SUCCESS(exec.GetStatus());
  ASSERT_EQ(rows.size(), 2U);
  EXPECT_EQ(rows[0], Row({Value(), Value(2), Value(9)}));
  EXPECT_EQ(rows[1], Row({Value(1), Value(2), Value(7)}));
  for (auto other :
       {distinct({s}), distinct({k, x}), distinct({k, k}),
        distinct({BinaryExpressionExp(k, BinaryOperation::kAdd,
                                      ConstantValueExp(Value(1)))})}) {
    const auto fallback = ImportHigh(other);
    ASSERT_SUCCESS(fallback.GetStatus());
    EXPECT_EQ(fallback.Instructions().back().op, HighOp::kDistinct);
  }
}

TEST(HighProgramTest, DistinctOnSlotProofIsRecomputedAfterRebinding) {
  auto source = Input("t");
  LambOp order;
  order.op = HighOp::kOrder;
  order.schema = source->GetSchema();
  order.attrs.emplace<LambOrdering>().keys.push_back(
      {{}, true, false, Collation::kBinary, 1});
  LambOp distinct;
  distinct.op = HighOp::kDistinct;
  distinct.attrs.emplace<LambDistinct>().keys = LambDistinct::Slots{1};
  distinct.schema = order.schema;
  const auto ordered = ImportHigh(source, {order, distinct});
  ASSERT_SUCCESS(ordered.GetStatus());
  ASSERT_EQ(ordered.Instructions().back().op, HighOp::kUniqueAdjacent);

  LambEditor edit(HighProgram::Tail(ordered.Instructions().begin(),
                                    ordered.Instructions().end()));
  ASSERT_SUCCESS(edit.ReplaceOperand({2, 0}, 0));
  const auto rebound = std::move(edit).Finish();
  order.Ordering()->keys.front().collation = Collation::kCaseInsensitive;
  const auto mixed = ImportHigh(source, {order, distinct});

  for (const auto* high : {&rebound, &mixed}) {
    ASSERT_SUCCESS(high->GetStatus());
    const auto& op = high->Instructions().back();
    EXPECT_EQ(op.op, HighOp::kDistinct);
    EXPECT_TRUE(op.inputs.front().keys.empty());
    EXPECT_EQ(op.Distinct()->KeySlots(), LambDistinct::Slots{1});
  }
}

TEST(HighProgramTest, InvalidAccessOrderIsRejectedBeforePropagation) {
  LambOp leaf;
  leaf.op = HighOp::kEmpty;
  leaf.schema = Input("t")->GetSchema();
  leaf.provided_order.push_back(
      {leaf.schema.ColumnCount(), true, false, Collation::kBinary});

  HighProgram invalid({leaf});

  EXPECT_FALSE(invalid.Valid());
}

TEST(HighProgramTest, DistinctOperandsAreExclusiveAndCheckedInTheirInput) {
  auto source = Input("t");
  LambOp op;
  op.op = HighOp::kDistinct;
  op.schema = source->GetSchema();
  auto& distinct = op.attrs.emplace<LambDistinct>();

  distinct.keys =
      LambDistinct::Slots{static_cast<slot_t>(op.schema.ColumnCount())};
  EXPECT_FALSE(ImportHigh(source, {op}).Valid());
  distinct.keys = LambDistinct::Expressions{nullptr};
  EXPECT_FALSE(ImportHigh(source, {op}).Valid());
  distinct.keys = LambDistinct::Expressions{ColumnValueExp("t.k")};
  auto result = ImportHigh(source, {op});

  ASSERT_SUCCESS(result.GetStatus());
  const auto* bound = result.Instructions().back().Distinct();
  ASSERT_NE(bound, nullptr);
  EXPECT_TRUE(bound->KeySlots().empty());
  EXPECT_EQ(bound->Readers().size(), 1U);
}

TEST(HighProgramTest, RebindingInvalidatesAdjacentDistinctProof) {
  auto source = Input("t");
  LambOp order;
  order.op = HighOp::kOrder;
  order.schema = source->GetSchema();
  auto& keys = order.attrs.emplace<LambOrdering>().keys;
  for (size_t i = 0; i < 3; ++i)
    keys.push_back({{}, true, false, Collation::kBinary, i});
  LambOp distinct;
  distinct.op = HighOp::kDistinct;
  distinct.attrs.emplace<LambDistinct>();
  distinct.schema = order.schema;
  auto ordered = ImportHigh(source, {order, distinct});
  ASSERT_SUCCESS(ordered.GetStatus());
  ASSERT_EQ(ordered.Instructions().back().op, HighOp::kUniqueAdjacent);

  LambEditor edit(HighProgram::Tail(ordered.Instructions().begin(),
                                    ordered.Instructions().end()));
  ASSERT_SUCCESS(edit.ReplaceOperand({2, 0}, 0));
  auto rebound = std::move(edit).Finish();
  order.Ordering()->keys[1].collation = Collation::kCaseInsensitive;
  auto mixed = ImportHigh(source, {order, distinct});

  ASSERT_SUCCESS(rebound.GetStatus());
  ASSERT_SUCCESS(mixed.GetStatus());
  EXPECT_EQ(rebound.Instructions().back().op, HighOp::kDistinct);
  EXPECT_TRUE(rebound.Instructions().back().provided_order.empty());
  EXPECT_EQ(mixed.Instructions().back().op, HighOp::kDistinct);
}

TEST(HighProgramTest, WorkerRequestUsesAccessRowsAndStructuralEmptiness) {
  LambCardinality input;
  input.rows = 1;
  input.access_rows = 1000000;
  LambCardinality narrow;
  narrow.rows = 1;
  LambCardinality empty = input;
  empty.upper_bound = 0;
  empty.rows = 0;

  EXPECT_EQ(input.WorkRows(), 1000000U);
  EXPECT_EQ(narrow.RequestedDop(), 1U);
  EXPECT_EQ(empty.RequestedDop(), 1U);
  EXPECT_GE(input.RequestedDop(), narrow.RequestedDop());
}

TEST(HighProgramTest, RankingBoundNeedsPrivateTransparentInputs) {
  auto call = std::make_shared<WindowFunctionCallExpression>();
  call->function = "RANK";
  call->order_by.push_back({.expression = ColumnValueExp("t.x")});
  auto window = std::make_shared<WindowPlan>(
      Input("t"), std::vector<NamedExpression>{{"rank_col", call}},
      WindowMemoryPolicy{});
  auto projected = [&](Expression second) {
    return std::make_shared<ProjectionPlan>(
        window, std::vector<NamedExpression>{{"r", ColumnValueExp("rank_col")},
                                             {"x", std::move(second)}});
  };
  auto filter = [](Plan input, Expression bound) {
    return std::make_shared<SelectionPlan>(
        input,
        BinaryExpressionExp(bound, BinaryOperation::kGreaterThan,
                            ColumnValueExp("r")),
        input->GetStats());
  };
  auto plain = projected(ColumnValueExp("t.x"));
  auto bound = ConstantValueExp(Value(4));
  auto selection = filter(plain, bound);
  auto both = std::make_shared<SetOperationPlan>(
      std::vector<Plan>{selection, plain}, SetOperationKind::kUnionAll);
  auto computed = projected(BinaryExpressionExp(ConstantValueExp(Value(1)),
                                                BinaryOperation::kDivide,
                                                ColumnValueExp("t.x")));

  auto eligible = ImportHigh(selection);
  auto shared = ImportHigh(both);
  auto unsafe = ImportHigh(filter(computed, bound));
  auto parameter =
      ImportHigh(filter(plain, std::make_shared<ParameterSlot>(0, Value(4))));

  ASSERT_SUCCESS(eligible.GetStatus());
  const auto view = eligible.Instructions();
  ASSERT_TRUE(view[1].Window());
  HighProgram::Tail broken(view.begin(), view.end());
  broken[1].Window()->partition_ordered = true;
  EXPECT_FALSE(VerifyLamb(broken, eligible.Output()).ok());
  broken[1].Window()->partition_ordered = false;
  ASSERT_TRUE(eligible.Instructions()[1].Window()->ranking_limit);
  broken[1].Window()->ranking_limit->slot =
      broken[1].Window()->spec->outputs.size();
  EXPECT_FALSE(VerifyLamb(broken, eligible.Output()).ok());
  broken[1].Window()->spec.reset();
  EXPECT_FALSE(VerifyLamb(broken, eligible.Output()).ok());
  broken[1].attrs = std::monostate{};
  EXPECT_FALSE(VerifyLamb(broken, eligible.Output()).ok());
  EXPECT_EQ(eligible.Instructions()[1].Window()->ranking_limit->slot, 0U);
  EXPECT_EQ(eligible.Instructions()[1].Window()->ranking_limit->limit, 3U);
  EXPECT_TRUE(eligible.Instructions().back().predicate);
  for (const auto* high : {&shared, &unsafe, &parameter}) {
    ASSERT_SUCCESS(high->GetStatus());
    EXPECT_FALSE(high->Instructions()[1].Window()->ranking_limit);
  }
  auto alias = std::make_shared<RelationRenamePlan>(
      plain, "c", std::string(plain->GetSchema().Name()));
  alias->SetSharedCte(true);
  auto cte = ImportHigh(filter(alias, bound));
  ASSERT_SUCCESS(cte.GetStatus());
  EXPECT_FALSE(cte.Instructions()[1].Window()->ranking_limit);
}

TEST(HighProgramTest, TopKUsesAggregateSlotsAndKeepsTheOuterLimit) {
  Plan reduce = std::make_shared<HashAggregatePlan>(
      Input("t"),
      AggregatePayload{
          .group_keys = {NamedExpression("k", ColumnValueExp("t.k"))},
          .aggregates = {NamedExpression(
              "total", AggregateExpressionExp(AggregationType::kSum,
                                              ColumnValueExp("t.x")))}});
  Plan map = std::make_shared<ProjectionPlan>(
      reduce, std::vector<NamedExpression>{{"s", ColumnValueExp("total")},
                                           {"g", ColumnValueExp("k")}});
  const std::vector<TopNKey> order{{.expression = ColumnValueExp("s"),
                                    .ascending = false,
                                    .nulls_first = true},
                                   {.expression = ColumnValueExp("g"),
                                    .ascending = true,
                                    .nulls_first = false}};
  Plan limit = std::make_shared<TopNPlan>(map, order, 2, 1);
  Plan both = std::make_shared<SetOperationPlan>(std::vector<Plan>{map, limit},
                                                 SetOperationKind::kUnionAll);

  auto high = ImportHigh(limit);
  auto ties = ImportHigh(std::make_shared<TopNPlan>(map, order, 2, 1, true));
  auto shared = ImportHigh(both);

  ASSERT_SUCCESS(high.GetStatus());
  const auto& hint = high.Instructions()[1].Reduction()->topk_hint;
  ASSERT_TRUE(hint);
  EXPECT_EQ(hint->keep_count, 3U);
  ASSERT_EQ(hint->keys.size(), 2U);
  EXPECT_EQ(hint->keys[0].agg_output_slot, 1U);
  EXPECT_FALSE(hint->keys[0].ascending);
  EXPECT_TRUE(hint->keys[0].nulls_first);
  EXPECT_EQ(hint->keys[1].agg_output_slot, 0U);
  EXPECT_EQ(high.Instructions().back().op, HighOp::kTopN);
  EXPECT_EQ(high.Instructions().back().TopN()->offset, 1U);
  ASSERT_SUCCESS(ties.GetStatus());
  ASSERT_SUCCESS(shared.GetStatus());
  EXPECT_FALSE(ties.Instructions()[1].Reduction()->topk_hint);
  EXPECT_FALSE(shared.Instructions()[1].Reduction()->topk_hint);
}

TEST(HighProgramTest, TopKTracesKeysAcrossLiteralAndAliasProjections) {
  Plan reduce = std::make_shared<HashAggregatePlan>(
      Input("t"),
      AggregatePayload{
          .group_keys = {NamedExpression("k", ColumnValueExp("t.k"))},
          .aggregates = {NamedExpression(
              "total", AggregateExpressionExp(AggregationType::kSum,
                                              ColumnValueExp("t.x")))}});
  auto query = [&](Expression extra, const char* order) {
    Plan map = std::make_shared<ProjectionPlan>(
        reduce,
        std::vector<NamedExpression>{{"extra", extra},
                                     {"s", ColumnValueExp("total")},
                                     {"g", ColumnValueExp("k")},
                                     {"sort", ColumnValueExp("total")}});
    Plan aliases = std::make_shared<ProjectionPlan>(
        map, std::vector<NamedExpression>{{"v", ColumnValueExp("s")},
                                          {"rank_key", ColumnValueExp("sort")},
                                          {"tag", ColumnValueExp("extra")},
                                          {"key", ColumnValueExp("g")}});
    return ImportHigh(std::make_shared<TopNPlan>(
        aliases,
        std::vector<TopNKey>{
            {.expression = ColumnValueExp(order),
             .ascending = false,
             .nulls_first = std::nullopt},
            {.expression = ColumnValueExp("key"), .nulls_first = std::nullopt}},
        3, 2));
  };

  auto literal = ConstantValueExp(Value(7));
  auto projected = query(literal, "rank_key");
  auto bound = query(std::make_shared<ParameterSlot>(0, Value(5)), "rank_key");
  auto literal_key = query(literal, "tag");
  auto may_throw = query(BinaryExpressionExp(literal, BinaryOperation::kDivide,
                                             ColumnValueExp("k")),
                         "rank_key");

  for (const auto* program : {&projected, &bound}) {
    ASSERT_SUCCESS(program->GetStatus());
    const auto& ops = program->Instructions();
    const auto& hint = ops[1].Reduction()->topk_hint;
    ASSERT_TRUE(hint);
    EXPECT_EQ(hint->keep_count, 5U);
    ASSERT_EQ(hint->keys.size(), 2U);
    EXPECT_EQ(hint->keys[0].agg_output_slot, 1U);
    EXPECT_FALSE(hint->keys[0].ascending);
    EXPECT_EQ(hint->keys[1].agg_output_slot, 0U);
    EXPECT_TRUE(ops[2].projection.empty());
    EXPECT_EQ(ops.back().TopN()->offset, 2U);
  }
  for (const auto* program : {&literal_key, &may_throw}) {
    ASSERT_SUCCESS(program->GetStatus());
    EXPECT_FALSE(program->Instructions()[1].Reduction()->topk_hint);
  }
}

TEST(HighProgramTest, VectorRangeStaysOnAPrivateProjectedScan) {
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create("vector_range_" + RandomString()));
  const ScopeExit cleanup([&] { db->DeleteAll(); });
  Column vector("v", ValueType::kBytes);
  vector.SetVectorDimension(2);
  const Schema schema("t", {Column("id", ValueType::kInt64), vector});
  std::string payload;
  ASSERT_SUCCESS(EncodeVectorPayload(std::vector<float>{1, 0}, &payload));
  const Value query = Value::VectorFromPayload(payload);
  {
    auto w = db->BeginContext();
    ASSERT_TRUE(db->CreateTable(w, schema).HasValue());
    ASSIGN_OR_ASSERT_FAIL(Table, table, db->GetTable(w, "t"));
    ASSERT_TRUE(table.Insert(w.txn_, Row({Value(1), query})).HasValue());
    ASSERT_TRUE(table.Insert(w.txn_, Row({Value(2), Value()})).HasValue());
    ASSERT_SUCCESS(w.PreCommit());
  }
  auto ctx = db->BeginReadOnlyContext();
  ASSIGN_OR_ASSERT_FAIL(Table, table, db->GetTable(ctx, "t"));
  FullScanPlan full(table, TableStatistics(schema).ScaleToRows(2));
  auto scan = std::make_shared<FullScanPlan>(full, std::vector<slot_t>{1});
  auto predicate = BinaryExpressionExp(
      FunctionCallExp("cosine_distance",
                      {ColumnValueExp("v"), ConstantValueExp(query)}),
      BinaryOperation::kLessThan, ConstantValueExp(Value(0.2)));
  auto select =
      std::make_shared<SelectionPlan>(scan, predicate, scan->GetStats());
  auto both = std::make_shared<SetOperationPlan>(
      std::vector<Plan>{select, scan}, SetOperationKind::kUnionAll);

  auto high = ImportHigh(select);
  auto shared = ImportHigh(both);

  ASSERT_SUCCESS(high.GetStatus());
  ASSERT_TRUE(high.Instructions()[0].vector_range);
  EXPECT_EQ(high.Instructions()[0].vector_range->schema_col, 0U);
  EXPECT_TRUE(high.Instructions()[0].vector_range->strict_less);
  EXPECT_TRUE(high.Instructions()[1].predicate);
  ASSERT_SUCCESS(shared.GetStatus());
  EXPECT_FALSE(shared.Instructions()[0].vector_range);
  ASSIGN_OR_ASSERT_FAIL(Executor, exec,
                        PipelineLowering::LowerToExecutor(select, ctx, {}));
  Row row;
  ASSERT_TRUE(exec->Next(&row, nullptr));
  EXPECT_EQ(row[0], query);
  EXPECT_FALSE(exec->Next(&row, nullptr));
  ASSERT_SUCCESS(exec->GetStatus());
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

TEST(HighProgramTest, NestedColumnDemandsDistinguishLengthsFromValues) {
  using D = LambColumnDemand;
  const Schema schema(
      "t", {Column("s", ValueType::kVarChar), Column("b", ValueType::kBytes),
            Column("n", ValueType::kInt64)});
  auto source = std::make_shared<ValuesPlan>(
      schema,
      std::vector<Row>{Row({Value("猫"), Value::Bytes("abc"), Value(0)})});
  const auto s = ColumnValueExp("t.s"), b = ColumnValueExp("t.b"),
             n = ColumnValueExp("t.n");
  const auto size = FunctionCallExp("octet_length", {s});
  const auto length = FunctionCallExp("length", {b});
  const auto missing = UnaryExpressionExp(n, UnaryOperation::kIsNull);
  auto check = [&](Expression expr, HighProgram::Mask expected) {
    auto high = ImportHigh(std::make_shared<ProjectionPlan>(
        source, std::vector<NamedExpression>{{"result", expr}}));
    ASSERT_SUCCESS(high.GetStatus());
    const auto* producer = FindInstruction(high, source.get());
    ASSERT_NE(producer, nullptr);
    EXPECT_EQ(producer->live, expected);
    EXPECT_EQ(high.Instructions().back().inputs.front().required, expected);
  };
  constexpr uint8_t bytes = D::kByteLength | D::kNull;

  check(FunctionCallExp("if", {missing, size, length}),
        {bytes, bytes, D::kNull});
  check(BinaryExpressionExp(size, BinaryOperation::kAdd,
                            FunctionCallExp("length", {s})),
        {bytes | D::kValue, 0, 0});
  check(UnaryExpressionExp(
            BinaryExpressionExp(length, BinaryOperation::kDivide, n),
            UnaryOperation::kIsNull),
        {0, bytes, D::kValue});
  check(FunctionCallExp("byte_length", {FunctionCallExp("upper", {s})}),
        {D::kValue, 0, 0});
}

TEST(HighProgramTest, SharedReadersUnionColumnObservations) {
  auto source = std::make_shared<ValuesPlan>(
      Schema("t", {Column("s", ValueType::kVarChar),
                   Column("dead", ValueType::kInt64)}),
      std::vector<Row>{Row({Value("abc"), Value(1)})});
  const auto s = ColumnValueExp("t.s");
  auto project = [&](std::string name, Expression expr) {
    return std::make_shared<ProjectionPlan>(
        source, std::vector<NamedExpression>{{name, expr}});
  };
  auto lengths = project("len", FunctionCallExp("byte_length", {s}));
  auto missing =
      project("missing", UnaryExpressionExp(s, UnaryOperation::kIsNull));
  auto values = project("value", s);
  auto pair = std::make_shared<ProductPlan>(lengths, missing, JoinKind::kInner);
  auto high =
      ImportHigh(std::make_shared<ProductPlan>(pair, values, JoinKind::kInner));
  ASSERT_SUCCESS(high.GetStatus());

  using D = LambColumnDemand;
  const auto* producer = FindInstruction(high, source.get());
  ASSERT_NE(producer, nullptr);
  EXPECT_EQ(producer->live,
            (std::vector<uint8_t>{D::kValue | D::kByteLength | D::kNull, 0}));
  EXPECT_EQ(D::Count(producer->live), 1U);
  for (const auto& [plan, demand] : std::vector<std::pair<Plan, uint8_t>>{
           {lengths, D::kNull | D::kByteLength},
           {missing, D::kNull},
           {values, D::kValue}}) {
    const auto* reader = FindInstruction(high, plan.get());
    ASSERT_NE(reader, nullptr);
    ASSERT_EQ(reader->inputs.size(), 1U);
    EXPECT_EQ(reader->inputs.front().required,
              (std::vector<uint8_t>{demand, 0}));
  }
  EXPECT_NE(high.Explain().find("+null+bytes"), std::string::npos);
  ASSERT_SUCCESS(VerifyLamb(high.Instructions(), high.Output()));
}

TEST(HighProgramTest, CountCarriesRowsThroughDirectMapSlot) {
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create("high_rows_" + RandomString()));
  auto ctx = db->BeginReadOnlyContext();
  auto source = Input("t");
  auto map = std::make_shared<ProjectionPlan>(
      source, std::vector<NamedExpression>{
                  {"missing", UnaryExpressionExp(ColumnValueExp("t.x"),
                                                 UnaryOperation::kIsNull)},
                  {"nullable", ColumnName("t.k")}});
  AggregatePayload payload;
  payload.aggregates.emplace_back(
      "n",
      AggregateExpressionExp(AggregationType::kCount, ColumnValueExp("*")));
  auto plan = std::make_shared<HashAggregatePlan>(map, std::move(payload));

  auto high = ImportHigh(plan);
  ASSERT_SUCCESS(high.GetStatus());
  ASSIGN_OR_ASSERT_FAIL(Executor, exec,
                        PipelineLowering::LowerToExecutor(plan, ctx));
  DataChunk out;

  EXPECT_EQ(FindInstruction(high, map.get())->live,
            HighProgram::Mask({0, LambColumnDemand::kExistence}));
  EXPECT_EQ(FindInstruction(high, source.get())->live,
            HighProgram::Mask({LambColumnDemand::kExistence, 0, 0}));
  ASSERT_EQ(exec->NextBatch(&out), 1U);
  const auto row = out.RowAt(0);
  EXPECT_EQ(row[0], Value(3));
  EXPECT_EQ(exec->NextBatch(&out), 0U);
  ASSERT_SUCCESS(exec->GetStatus());
}

TEST(HighProgramTest, CountSeparatesRowNullAndValueDemand) {
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create("high_count_" + RandomString()));
  auto ctx = db->BeginReadOnlyContext();
  auto source = Input("t");
  using D = LambColumnDemand;
  auto check = [&](Expression arg, bool distinct, uint8_t demand,
                   int64_t expected) {
    AggregatePayload payload;
    payload.aggregates.emplace_back(
        "n", AggregateExpressionExp(AggregationType::kCount, std::move(arg),
                                    distinct));
    auto plan = std::make_shared<HashAggregatePlan>(source, std::move(payload));

    auto high = ImportHigh(plan);
    ASSERT_SUCCESS(high.GetStatus());
    EXPECT_EQ(FindInstruction(high, source.get())->live,
              HighProgram::Mask({demand, 0, 0}));
    EXPECT_EQ(high.Explain().find("+rows") != std::string::npos,
              demand == D::kExistence);
    ASSIGN_OR_ASSERT_FAIL(Executor, exec,
                          PipelineLowering::LowerToExecutor(plan, ctx));
    DataChunk out;

    ASSERT_EQ(exec->NextBatch(&out), 1U);
    const auto row = out.RowAt(0);
    EXPECT_EQ(row[0], Value(expected));
    EXPECT_EQ(exec->NextBatch(&out), 0U);
    ASSERT_SUCCESS(exec->GetStatus());
  };

  check(ColumnValueExp("*"), false, D::kExistence, 3);
  check(ColumnValueExp("t.k"), false, D::kNull, 2);
  check(ColumnValueExp("t.k"), true, D::kValue, 1);
  check(BinaryExpressionExp(ColumnValueExp("t.k"), BinaryOperation::kAdd,
                            ConstantValueExp(Value(1))),
        false, D::kValue, 2);
}

TEST(HighProgramTest, RejectsPrematureTransferOnSharedInput) {
  auto source = Input("a");
  auto join = std::make_shared<ProductPlan>(source, source, JoinKind::kInner);
  auto high = ImportHigh(join);
  ASSERT_SUCCESS(high.GetStatus());
  auto view = high.Instructions();
  HighProgram::Tail code(view.begin(), view.end());
  auto& edges = code.back().inputs;
  ASSERT_EQ(edges.size(), 2U);
  ASSERT_EQ(edges[0].producer, edges[1].producer);
  ASSERT_SUCCESS(VerifyLamb(code, high.Output()));

  auto out = high.Output();
  out.required[0] = 0;
  EXPECT_FALSE(VerifyLamb(code, out).ok());
  code[edges[0].producer].live[0] = 0;
  EXPECT_FALSE(VerifyLamb(code, high.Output()).ok());
}

TEST(HighProgramTest, NestedLoopRetainsPredicateKeysAcrossNarrowedInputs) {
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create("high_pairs_" + RandomString()));
  auto ctx = db->BeginReadOnlyContext();
  auto left = Input("a"), right = Input("b");
  auto join = std::make_shared<ProductPlan>(left, right, JoinKind::kLeftOuter);
  join->SetJoinNotes(
      {}, BinaryExpressionExp(ColumnValueExp("a.x"), BinaryOperation::kLessThan,
                              ColumnValueExp("b.x")));
  auto root = std::make_shared<ProjectionPlan>(
      join, std::vector<NamedExpression>{{"lv", ColumnName("a.k")},
                                         {"rv", ColumnName("b.x")}});
  auto high = ImportHigh(root);
  auto* bound = FindInstruction(high, join.get());
  ASSERT_NE(bound, nullptr);
  ASSERT_TRUE(bound->predicate);
  EXPECT_EQ(bound->inputs[0].required, HighProgram::Mask({1, 0, 1}));
  EXPECT_EQ(bound->inputs[1].required, HighProgram::Mask({0, 0, 1}));
  EXPECT_FALSE(bound->Repeat());
  PipelineLoweringOptions options;
  options.capture_explain = true;

  ASSIGN_OR_ASSERT_FAIL(Executor, exec,
                        PipelineLowering::LowerToExecutor(root, ctx, options));
  DataChunk batch;
  std::vector<Row> result;
  while (exec->NextBatch(&batch, 1)) result.push_back(batch.RowAt(0));

  ASSERT_EQ(exec->GetStatus(), Status::kSuccess);
  EXPECT_EQ(result, (std::vector<Row>{
                        Row({Value(1), Value(7)}), Row({Value(1), Value(9)}),
                        Row({Value(1), Value(9)}), Row({Value(), Value()})}));
  std::ostringstream dump;
  exec->Dump(dump, 0);
  EXPECT_NE(dump.str().find("width=1/3"), std::string::npos) << dump.str();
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

TEST(HighProgramTest, MixedProjectionPrunesOnlyDiscardableBoundOutputs) {
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create("high_trim_" + RandomString()));
  auto ctx = db->BeginReadOnlyContext();
  auto input = Input("t");
  auto x = ColumnValueExp("t.x");
  Plan project = std::make_shared<ProjectionPlan>(
      input,
      std::vector<NamedExpression>{
          {"unused", ColumnName("t.s")},
          {"next", BinaryExpressionExp(x, BinaryOperation::kAdd,
                                       ConstantValueExp(Value(1)))},
          {"missing",
           UnaryExpressionExp(ColumnValueExp("t.k"), UnaryOperation::kIsNull)},
          {"square", BinaryExpressionExp(x, BinaryOperation::kMultiply, x)}});
  Plan root = std::make_shared<ProjectionPlan>(
      project,
      std::vector<ColumnName>{ColumnName("square"), ColumnName("next")});

  auto high = ImportHigh(root);
  ASSERT_SUCCESS(high.GetStatus());
  auto* map = FindInstruction(high, project.get());
  ASSERT_TRUE(map && map->ProjectionStage());
  auto stage = map->ProjectionStage();
  ASSERT_EQ(stage->OutputCount(), 2U);
  EXPECT_EQ(stage->OutputSlot(0), 1U);
  EXPECT_EQ(stage->OutputSlot(1), 3U);
  EXPECT_EQ(FindInstruction(high, input.get())->live,
            HighProgram::Mask({0, 0, 1}));
  ASSIGN_OR_ASSERT_FAIL(Executor, exec,
                        PipelineLowering::LowerToExecutor(root, ctx));
  DataChunk batch;
  std::vector<int64_t> rows;
  while (exec->NextBatch(&batch, 2)) {
    ASSERT_EQ(batch.ColumnCount(), 2U);
    for (size_t i = 0; i < batch.Size(); ++i) {
      rows.push_back(batch.ColumnAt(0).IntegerData()[i]);
      rows.push_back(batch.ColumnAt(1).IntegerData()[i]);
    }
  }

  EXPECT_EQ(exec->GetStatus(), Status::kSuccess);
  EXPECT_EQ(rows, std::vector<int64_t>({25, 6, 49, 8, 81, 10}));
}

TEST(HighProgramTest, MixedProjectionForwardsNullDemand) {
  auto input = Input("t");
  Plan project = std::make_shared<ProjectionPlan>(
      input, std::vector<NamedExpression>{
                 {"key", ColumnName("t.k")},
                 {"unused", UnaryExpressionExp(ColumnValueExp("t.x"),
                                               UnaryOperation::kIsNull)}});
  Plan root = std::make_shared<ProjectionPlan>(
      project, std::vector<NamedExpression>{
                   {"missing", UnaryExpressionExp(ColumnValueExp("key"),
                                                  UnaryOperation::kIsNull)}});

  auto high = ImportHigh(root);

  ASSERT_SUCCESS(high.GetStatus());
  EXPECT_EQ(FindInstruction(high, input.get())->live,
            HighProgram::Mask({LambColumnDemand::kNull, 0, 0}));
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
      input, std::vector<NamedExpression>{{"unused", ColumnName("t.k")},
                                          {"keep", ColumnName("t.s")},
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
  LambOp scan;
  scan.op = HighOp::kScan;

  HighProgram program({scan});

  EXPECT_FALSE(program.Valid());
}

TEST(HighProgramTest, UnionAllRoutesJoinFiltersToEachPhysicalKey) {
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create("union_filter_" + RandomString()));
  const ScopeExit cleanup([&] { db->DeleteAll(); });
  const Schema schema(
      "t", {Column("a", ValueType::kInt64), Column("unused", ValueType::kInt64),
            Column("b", ValueType::kInt64)});
  {
    auto w = db->BeginContext();
    ASSERT_TRUE(db->CreateTable(w, schema).HasValue());
    ASSIGN_OR_ASSERT_FAIL(Table, t, db->GetTable(w, "t"));
    for (const auto& row : {Row({Value(1), Value(0), Value(2)}),
                            Row({Value(2), Value(0), Value(1)}),
                            Row({Value(), Value(0), Value(1)})})
      ASSERT_TRUE(t.Insert(w.txn_, row).HasValue());
    ASSERT_SUCCESS(w.PreCommit());
  }
  auto ctx = db->BeginReadOnlyContext();
  ASSIGN_OR_ASSERT_FAIL(Table, t, db->GetTable(ctx, "t"));
  auto branch = [&](const char* key) -> Plan {
    auto scan = std::make_shared<FullScanPlan>(
        t, TableStatistics(schema).ScaleToRows(3));
    return std::make_shared<ProjectionPlan>(
        scan, std::vector<NamedExpression>{{"k", ColumnValueExp(key)}});
  };
  auto concat = std::make_shared<SetOperationPlan>(
      std::vector<Plan>{branch("t.a"), branch("t.b")},
      SetOperationKind::kUnionAll);
  auto build = std::make_shared<ValuesPlan>(
      Schema("dim", {Column("id", ValueType::kInt64)}),
      std::vector<Row>{Row({Value(1)})});
  auto join = std::make_shared<ProductPlan>(
      concat, std::vector<ColumnName>{ColumnName("k")}, build,
      std::vector<ColumnName>{ColumnName("dim.id")}, JoinKind::kInner);
  join->PreferDynamicFilter(false);
  ResetRuntimeFilterPushdownTelemetry();
  const ScopeExit stop([] { DisableRuntimeFilterPushdownTelemetry(); });

  ASSIGN_OR_ASSERT_FAIL(Executor, exec,
                        PipelineLowering::LowerToExecutor(join, ctx, {}));
  Row row;
  size_t rows = 0;
  while (exec->Next(&row, nullptr)) {
    EXPECT_EQ(row, Row({Value(1), Value(1)}));
    ++rows;
  }

  ASSERT_SUCCESS(exec->GetStatus());
  EXPECT_EQ(rows, 3U);
  const auto filters = GetRuntimeFilterPushdownTelemetry();
  ASSERT_EQ(filters.size(), 2U);
  EXPECT_EQ(filters[0].columns, std::vector<slot_t>{0});
  EXPECT_EQ(filters[1].columns, std::vector<slot_t>{2});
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

TEST(HighProgramTest, SingleInputRootsFollowTheSelectedRowDomain) {
  using enum ValueType;
  const Schema schema(
      "t", {Column("i", kInt64), Column("d", kDouble), Column("day", kDate),
            Column("s", kVarChar), Column("b", kBytes), Column("n", kNumeric)});
  DataChunk input(schema);
  input.Append(Row({Value(INT64_MIN), Value(-0.0), Value::DateFromDays(-5),
                    Value(std::string("a\0b", 3)), Value::Bytes("abc"),
                    Value::Numeric(Numeric128::FromInt64(123, 4))}));
  input.Append(Row({Value(), Value(), Value(), Value(), Value(), Value()}));
  input.Append(Row({Value(7), Value(1.5), Value::DateFromDays(3), Value(""),
                    Value::Bytes(""), Value::Numeric(Numeric128::Zero(7))}));

  for (auto name : {"t.i", "t.d", "t.day", "t.s", "t.b", "t.n"}) {
    SCOPED_TRACE(name);
    CheckBuiltinStage(schema, input, ColumnValueExp(name), {2, 1, 0, 0}, {});
  }
}

TEST(HighProgramTest, InputStagePromotionStaysLocalAndReadsSelectedRows) {
  if (!StageEvalEnabled()) GTEST_SKIP();
  const Schema schema("t", {Column("k", ValueType::kInt64)});
  const auto column = ColumnValueExp("t.k");
  ASSERT_TRUE(std::holds_alternative<LambProjectionStage::Bound>(
      BatchExpression::Bind(column, schema, 0)));
  BatchExpression binding(column, schema, 0);
  DataChunk input(schema);
  input.Append(Row({Value(7)}));
  input.Append(Row({Value()}));
  input.Append(Row({Value(-3)}));
  size_t calls = 0;
  const size_t promoted = JitInt64Kernels::Available() ? 1 : 0;
  const auto check = [&](BatchExpression& expr, size_t expected_calls) {
    ASSIGN_OR_ASSERT_FAIL(ColumnVector, result,
                          expr.Evaluate(input, schema, 6, 6, calls));

    EXPECT_EQ(calls, expected_calls);
    ASSERT_EQ(result.Size(), input.Size());
    for (size_t i = 0; i < input.Size(); ++i)
      EXPECT_EQ(result.ValueAt(i), input.RowAt(i)[0]);
  };

  // Evict the process-wide JIT cache before each binding so R4b cache-hit
  // promotion does not mask warmup vs worker-shared counter assertions.
  (void)jit_detail::JitCacheRegistry::Global().Reclaim(SIZE_MAX);
  check(binding, 0);
  check(binding, promoted);
  (void)jit_detail::JitCacheRegistry::Global().Reclaim(SIZE_MAX);
  auto worker = binding.CloneForWorker();
  // CloneForWorker shares the R4b row counter (already 6 >= 6), so the worker
  // promotes immediately even after cache eviction.
  check(worker, 2 * promoted);
  check(worker, 3 * promoted);
  input.SetSelection(std::array<uint32_t, 4>{2, 1, 0, 2});
  check(binding, 4 * promoted);
  check(worker, 5 * promoted);
  // A distinct BatchExpression keeps an independent R4b row counter.
  input.SetSelection(std::array<uint32_t, 3>{0, 1, 2});
  input.MaterializeSelection();
  (void)jit_detail::JitCacheRegistry::Global().Reclaim(SIZE_MAX);
  BatchExpression fresh(column, schema, 0);
  check(fresh, 5 * promoted);
  check(fresh, 6 * promoted);
}

TEST(HighProgramTest, SnapshotSourceStopsAtOrderAndRebindsAfterEdit) {
  const Schema schema("t", {Column("k", ValueType::kInt64)});
  const Table table(schema, 1);
  auto scan = std::make_shared<FullScanPlan>(
      table, TableStatistics(schema).ScaleToRows(7));
  LambOp order;
  order.op = HighOp::kOrder;
  order.schema = schema;
  order.attrs.emplace<LambOrdering>().keys.push_back(
      {{}, true, false, Collation::kBinary, 0});
  LambOp distinct;
  distinct.op = HighOp::kDistinct;
  distinct.attrs.emplace<LambDistinct>();
  distinct.schema = schema;
  const auto program = ImportHigh(scan, {order, distinct});
  ASSERT_SUCCESS(program.GetStatus());
  LambEditor edit(HighProgram::Tail(program.Instructions().begin(),
                                    program.Instructions().end()));
  ASSERT_SUCCESS(edit.GetStatus());
  ASSERT_FALSE(edit.Cardinalities()[2].snapshot_source);

  ASSERT_SUCCESS(edit.ReplaceOperand({2, 0}, 0));
  auto rebound = std::move(edit).Finish();

  ASSERT_SUCCESS(rebound.GetStatus());
  EXPECT_EQ(rebound.Cardinality(2).snapshot_source, HighRows{0});
  EXPECT_FALSE(rebound.Cardinality(2).upper_bound);
}

TEST(HighProgramTest, SnapshotSourceRelocatesWithBoundRegion) {
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create("snapshot_source_" + RandomString()));
  const ScopeExit cleanup([&] { db->DeleteAll(); });
  auto ctx = db->BeginReadOnlyContext();
  const Schema schema("inner", {Column("k", ValueType::kInt64)});
  const Table table(schema, 1);
  auto scan = std::make_shared<FullScanPlan>(
      table, TableStatistics(schema).ScaleToRows(7));
  auto projection = std::make_shared<ProjectionPlan>(
      scan, std::vector<NamedExpression>{{"v", ColumnValueExp("inner.k")}});
  LambOp caller;
  caller.op = HighOp::kMap;
  caller.schema = Schema("", {Column("v", ValueType::kInt64)});
  caller.columns.emplace_back(
      "v", QueryExpressionExp(std::make_shared<SelectStatement>()));
  PipelineContext::SubqueryExecuteFn scope;
  scope.bind = [&](TransactionContext&, const SelectStatement&, HighRegion&,
                   const Schema&,
                   HighRegionScope&) -> StatusOr<std::shared_ptr<HighProgram>> {
    return std::make_shared<HighProgram>(ImportHigh(projection));
  };

  const auto query =
      PipelineLowering::Bind(Input("t"), ctx, {}, {caller}, scope);

  ASSERT_SUCCESS(query.program.GetStatus());
  ASSERT_EQ(query.program.Instructions().size(), 4U);
  EXPECT_FALSE(query.program.Cardinality(1).snapshot_source);
  EXPECT_EQ(query.program.Cardinality(2).snapshot_source, HighRows{2});
  EXPECT_EQ(query.program.Cardinality(3).snapshot_source, HighRows{2});
  EXPECT_FALSE(query.program.Cardinality(3).upper_bound);
  ASSERT_SUCCESS(ctx.Abort());
}

TEST(HighProgramTest, AnalyzeOrderPropagatesOnlyVerifiedOperatorOrders) {
  const Schema l_schema(
      "l", {Column("k", ValueType::kInt64), Column("x", ValueType::kInt64)});
  const Schema r_schema(
      "r", {Column("k", ValueType::kInt64), Column("y", ValueType::kInt64)});
  const Schema lr_schema = l_schema + r_schema;
  auto make_values = [](const Schema& sc, std::vector<Row> rows) {
    LambOp op;
    op.op = HighOp::kValues;
    op.schema = sc;
    op.attrs = std::make_shared<const std::vector<Row>>(std::move(rows));
    return op;
  };
  auto make_order = [](size_t producer, const Schema& sc,
                       std::vector<HighOrderKey> keys) {
    LambOp op;
    op.op = HighOp::kOrder;
    op.schema = sc;
    op.inputs.push_back(HighInput{producer, {}, {}});
    op.attrs = LambOrdering{std::move(keys)};
    return op;
  };
  auto make_inc_sort = [](size_t producer, const Schema& sc,
                          HighOrderKey prefix, HighOrderKey suffix) {
    LambOp op;
    op.op = HighOp::kIncrementalSort;
    op.schema = sc;
    op.inputs.push_back(HighInput{producer, {}, {}});
    op.attrs = LambIncrementalSort{{std::move(prefix)}, {std::move(suffix)}};
    return op;
  };
  const HighOrderKey lk_asc{ColumnValueExp("l.k"), true, true,
                            Collation::kNone};
  const HighOrderKey lx_desc{ColumnValueExp("l.x"), false, false,
                             Collation::kNone};
  const HighOrderKey rk_asc{ColumnValueExp("r.k"), true, true,
                            Collation::kNone};

  // MergeJoin and BandJoin preserve left order for INNER/LEFT/SEMI/ANTI, and
  // drop it for RIGHT/FULL outer joins (which emit NULL-padded left rows).
  for (const HighOp join_op : {HighOp::kMergeJoin, HighOp::kBandJoin}) {
    for (const JoinKind kind :
         {JoinKind::kInner, JoinKind::kLeftOuter, JoinKind::kSemi,
          JoinKind::kAnti, JoinKind::kRightOuter, JoinKind::kFullOuter}) {
      SCOPED_TRACE(static_cast<int>(join_op) * 100 + static_cast<int>(kind));
      const bool left_only = kind == JoinKind::kSemi || kind == JoinKind::kAnti;
      const bool expect_ordered =
          kind != JoinKind::kRightOuter && kind != JoinKind::kFullOuter;
      const Schema out_sc = left_only ? l_schema : lr_schema;
      auto hj = std::make_shared<HighJoin>();
      hj->kind = kind;
      hj->left_keys = {ColumnName("l", "k")};
      hj->right_keys = {ColumnName("r", "k")};
      hj->comparison = BinaryOperation::kLessThan;
      LambOp join;
      join.op = join_op;
      join.schema = out_sc;
      join.attrs = std::shared_ptr<const HighJoin>(std::move(hj));
      join.inputs = {HighInput{1, {}, {}}, HighInput{3, {}, {}}};

      HighProgram::Tail nodes{
          make_values(l_schema, {}),
          make_order(0, l_schema, {lk_asc, lx_desc}),
          make_values(r_schema, {}),
          make_order(2, r_schema, {rk_asc}),
          std::move(join),
          make_inc_sort(4, out_sc, lk_asc,
                        {ColumnValueExp("l.x"), true, true, Collation::kNone}),
      };
      const HighProgram prog = LambEditor(std::move(nodes)).Finish();

      ASSERT_SUCCESS(prog.GetStatus());
      const auto& code = prog.Instructions();
      if (expect_ordered) {
        ASSERT_EQ(code[4].provided_order.size(), 2U);
        EXPECT_EQ(code[4].provided_order[0].slot, 0U);
        EXPECT_TRUE(code[4].provided_order[0].ascending);
        EXPECT_EQ(code[4].provided_order[1].slot, 1U);
        EXPECT_FALSE(code[4].provided_order[1].ascending);
        EXPECT_EQ(code[5].op, HighOp::kIncrementalSort);
      } else {
        EXPECT_TRUE(code[4].provided_order.empty());
        EXPECT_EQ(code[5].op, HighOp::kOrder);
      }
    }
  }

  // LateMaterializationJoin preserves left order for kRowId and for equi-key /
  // unique-winner modes with non-empty join keys (stale-index hash fallback
  // sets preserve_probe_order=true and cross fallback is serial outer-left).
  {
    const Schema rid_schema(
        "l", {Column("k", ValueType::kInt64), Column("pg", ValueType::kInt64),
              Column("sl", ValueType::kInt64)});
    const Table rtable(r_schema, 1);
    for (const auto ident : {LateMaterializationIdentity::kRowId,
                             LateMaterializationIdentity::kEquiKey,
                             LateMaterializationIdentity::kUniqueWinner}) {
      auto hj = std::make_shared<HighJoin>();
      hj->kind = JoinKind::kInner;
      hj->identity = ident;
      hj->table = &rtable;
      hj->row_id =
          LateMaterializationRowIdBinding{.page_column = 1, .slot_column = 2};
      if (ident != LateMaterializationIdentity::kRowId) {
        hj->left_keys = {ColumnName("l", "k")};
        hj->right_keys = {ColumnName("r", "k")};
      }
      LambOp lm;
      lm.op = HighOp::kLateMaterializationJoin;
      lm.schema = rid_schema + r_schema;
      lm.attrs = std::shared_ptr<const HighJoin>(std::move(hj));
      lm.inputs = {HighInput{1, {}, {}}};
      HighOrderKey rk_asc = lk_asc;
      rk_asc.column_slot = 0;
      LambOp inc;
      inc.op = HighOp::kIncrementalSort;
      inc.label = "IncrementalSort";
      inc.schema = lm.schema;
      HighOrderKey suf = lk_asc;
      suf.expression = ColumnValueExp("r.k");
      suf.column_slot = 3;
      inc.attrs = LambIncrementalSort{.keys = {rk_asc}, .suffix = {suf}};
      inc.inputs = {HighInput{2, {}, {}}};
      HighProgram::Tail nodes{
          make_values(rid_schema, {}),
          make_order(0, rid_schema, {lk_asc}),
          std::move(lm),
          std::move(inc),
      };
      const HighProgram prog = LambEditor(std::move(nodes)).Finish();

      ASSERT_SUCCESS(prog.GetStatus());
      ASSERT_EQ(prog.Instructions()[2].provided_order.size(), 1U);
      EXPECT_EQ(prog.Instructions()[2].provided_order[0].slot, 0U);
      EXPECT_EQ(prog.Instructions()[3].op, HighOp::kIncrementalSort);
    }

    // Without equi-keys, non-kRowId LateMaterializationJoin drops left order.
    auto bad_hj = std::make_shared<HighJoin>();
    bad_hj->kind = JoinKind::kInner;
    bad_hj->identity = LateMaterializationIdentity::kEquiKey;
    bad_hj->table = &rtable;
    LambOp bad_lm;
    bad_lm.op = HighOp::kLateMaterializationJoin;
    bad_lm.schema = rid_schema + r_schema;
    bad_lm.attrs = std::shared_ptr<const HighJoin>(std::move(bad_hj));
    bad_lm.inputs = {HighInput{1, {}, {}}};
    const HighProgram bad_prog =
        LambEditor({make_values(rid_schema, {}),
                    make_order(0, rid_schema, {lk_asc}), std::move(bad_lm)})
            .Finish();
    ASSERT_SUCCESS(bad_prog.GetStatus());
    EXPECT_TRUE(bad_prog.Instructions()[2].provided_order.empty());
  }

  // LookupJoin (HighOp::kJoin) propagates left order for INNER/LEFT/SEMI/ANTI
  // when preserve_probe_order=true holds (preserving IncrementalSort and Window
  // partition_ordered), and drops order for null-safe or nested-loop variants.
  {
    const Table rtable(r_schema, 1);
    const Index rindex("idx_r_k", {0}, 2);
    for (const bool null_safe : {false, true}) {
      for (const bool nested_loop : {false, true}) {
        auto hj = std::make_shared<HighJoin>();
        hj->kind = JoinKind::kLeftOuter;
        hj->table = &rtable;
        hj->index = &rindex;
        hj->lookup = LookupSeek{.left_columns = {ColumnName("l", "k")},
                                .right_columns = {ColumnName("r", "k")}};
        hj->left_keys = {ColumnName("l", "k")};
        hj->right_keys = {ColumnName("r", "k")};
        hj->null_safe = {null_safe};
        hj->nested_loop = nested_loop;
        LambOp lj;
        lj.op = HighOp::kJoin;
        lj.schema = l_schema + r_schema;
        lj.attrs = std::shared_ptr<const HighJoin>(std::move(hj));
        lj.inputs = {HighInput{1, {}, {}}};
        auto call = std::make_shared<WindowFunctionCallExpression>();
        call->function = "ROW_NUMBER";
        call->partition_by = {ColumnValueExp(ColumnName("l", "k"))};
        auto wspec = std::make_shared<LambWindow::Spec>();
        wspec->outputs = {NamedExpression("rn", std::move(call))};
        LambOp win;
        win.op = HighOp::kWindow;
        win.schema = lj.schema + Schema("w", {Column("rn", ValueType::kInt64)});
        win.attrs = LambWindow{std::move(wspec), std::nullopt, false, false};
        win.inputs = {HighInput{2, {}, {}}};
        const HighProgram prog = LambEditor({make_values(l_schema, {}),
                                             make_order(0, l_schema, {lk_asc}),
                                             std::move(lj), std::move(win)})
                                     .Finish();
        ASSERT_SUCCESS(prog.GetStatus());
        const bool expect_ordered = !null_safe && !nested_loop;
        EXPECT_EQ(prog.Instructions()[2].provided_order.size(),
                  expect_ordered ? 1U : 0U);
        EXPECT_EQ(prog.Instructions()[3].Window()->partition_ordered,
                  expect_ordered);
      }
    }
  }

  // kReduce: ordered=false drops order; ordered=true non-stream guarantees
  // ASC NULLS FIRST on group keys; stream_aggregate requires matching proven
  // input order (and drops it on rebind to an unordered or DESC producer).
  {
    const Schema agg_schema(
        "g", {Column("k", ValueType::kInt64), Column("c", ValueType::kInt64)});
    auto make_reduce = [&](size_t producer, bool ordered, bool stream) {
      auto spec = std::make_shared<LambReduceSpec>();
      spec->groups.emplace_back("k", ColumnValueExp("l.k"));
      spec->outputs.emplace_back("c", std::make_shared<AggregateExpression>(
                                          AggregationType::kCount, nullptr));
      spec->ordered = ordered;
      spec->stream_aggregate = stream;
      LambOp red;
      red.op = HighOp::kReduce;
      red.schema = agg_schema;
      red.attrs = std::shared_ptr<const LambReduceSpec>(std::move(spec));
      red.inputs = {HighInput{producer, {}, {}}};
      return red;
    };
    const HighProgram hash_prog = LambEditor({make_values(l_schema, {}),
                                              make_order(0, l_schema, {lk_asc}),
                                              make_reduce(1, false, false)})
                                      .Finish();
    ASSERT_SUCCESS(hash_prog.GetStatus());
    EXPECT_TRUE(hash_prog.Instructions()[2].provided_order.empty());

    const HighProgram sorted_prog =
        LambEditor({make_values(l_schema, {}), make_reduce(0, true, false)})
            .Finish();
    ASSERT_SUCCESS(sorted_prog.GetStatus());
    ASSERT_EQ(sorted_prog.Instructions()[1].provided_order.size(), 1U);
    EXPECT_EQ(sorted_prog.Instructions()[1].provided_order[0].slot, 0U);
    EXPECT_TRUE(sorted_prog.Instructions()[1].provided_order[0].ascending);
    EXPECT_EQ(sorted_prog.Instructions()[1].provided_order[0].nulls_first,
              true);

    const HighProgram stream_prog =
        LambEditor(
            {make_values(l_schema, {}), make_order(0, l_schema, {lk_asc}),
             make_reduce(1, true, true),
             make_inc_sort(
                 2, agg_schema,
                 {ColumnValueExp("g.k"), true, true, Collation::kNone},
                 {ColumnValueExp("g.c"), false, false, Collation::kNone})})
            .Finish();
    ASSERT_SUCCESS(stream_prog.GetStatus());
    ASSERT_EQ(stream_prog.Instructions()[2].provided_order.size(), 1U);
    EXPECT_EQ(stream_prog.Instructions()[3].op, HighOp::kIncrementalSort);

    // Rebinding stream_aggregate to the unordered Values drops order and
    // demotes the downstream IncrementalSort back to a full Sort.
    const auto scode = stream_prog.Instructions();
    LambEditor edit(HighProgram::Tail(scode.begin(), scode.end()));
    ASSERT_SUCCESS(edit.ReplaceOperand({2, 0}, 0));
    const HighProgram rebound = std::move(edit).Finish();
    ASSERT_SUCCESS(rebound.GetStatus());
    EXPECT_TRUE(rebound.Instructions()[2].provided_order.empty());
    EXPECT_EQ(rebound.Instructions()[3].op, HighOp::kOrder);

    // DESC input does not satisfy stream_aggregate's ASC NULLS FIRST contract.
    const HighProgram desc_stream =
        LambEditor({make_values(l_schema, {}),
                    make_order(0, l_schema,
                               {{ColumnValueExp("l.k"), false, false,
                                 Collation::kNone}}),
                    make_reduce(1, true, true)})
            .Finish();
    ASSERT_SUCCESS(desc_stream.GetStatus());
    EXPECT_TRUE(desc_stream.Instructions()[2].provided_order.empty());

    // Collation mismatch (input sorted binary, output group key und:ci).
    Column ci_col("s", ValueType::kVarChar);
    ci_col.SetCollation(static_cast<uint8_t>(Collation::kCaseInsensitive));
    const Schema s_in("l", {Column("s", ValueType::kVarChar)});
    const Schema s_out("g", {ci_col});
    auto ci_spec = std::make_shared<LambReduceSpec>();
    ci_spec->groups.emplace_back("s", ColumnValueExp("l.s"));
    ci_spec->ordered = true;
    ci_spec->stream_aggregate = true;
    LambOp ci_red;
    ci_red.op = HighOp::kReduce;
    ci_red.schema = s_out;
    ci_red.attrs = std::shared_ptr<const LambReduceSpec>(std::move(ci_spec));
    ci_red.inputs = {HighInput{1, {}, {}}};
    const HighProgram ci_prog =
        LambEditor({make_values(s_in, {}),
                    make_order(0, s_in,
                               {{ColumnValueExp("l.s"), true, true,
                                 Collation::kNone}}),
                    std::move(ci_red)})
            .Finish();
    ASSERT_SUCCESS(ci_prog.GetStatus());
    EXPECT_TRUE(ci_prog.Instructions()[2].provided_order.empty());
  }

  // kSet (MergeAppend): preserves order only for kUnionAll when every branch
  // provides the matching order prefix and same column domain.
  {
    const HighOrderKey k_desc_nf{ColumnValueExp("l.k"), false, true,
                                 Collation::kNone};
    auto make_set = [&](SetOperationKind kind, const Schema& sc,
                        std::vector<HighOrderKey> keys, size_t a, size_t b) {
      LambOp set;
      set.op = HighOp::kSet;
      set.schema = sc;
      set.attrs = LambSet{std::move(keys), kind};
      set.inputs = {HighInput{a, {}, {}}, HighInput{b, {}, {}}};
      return set;
    };
    const HighProgram merged =
        LambEditor(
            {make_values(l_schema, {}), make_order(0, l_schema, {k_desc_nf}),
             make_values(l_schema, {}), make_order(2, l_schema, {k_desc_nf}),
             make_set(SetOperationKind::kUnionAll, l_schema, {k_desc_nf}, 1, 3),
             make_inc_sort(
                 4, l_schema, k_desc_nf,
                 {ColumnValueExp("l.x"), true, true, Collation::kNone})})
            .Finish();
    ASSERT_SUCCESS(merged.GetStatus());
    ASSERT_EQ(merged.Instructions()[4].provided_order.size(), 1U);
    EXPECT_FALSE(merged.Instructions()[4].provided_order[0].ascending);
    EXPECT_EQ(merged.Instructions()[4].provided_order[0].nulls_first, true);
    EXPECT_EQ(merged.Instructions()[5].op, HighOp::kIncrementalSort);

    // One unsorted branch (via rebind) drops MergeAppend order.
    const auto mcode = merged.Instructions();
    LambEditor edit(HighProgram::Tail(mcode.begin(), mcode.end()));
    ASSERT_SUCCESS(edit.ReplaceOperand({4, 1}, 2));
    const HighProgram unsorted_branch = std::move(edit).Finish();
    ASSERT_SUCCESS(unsorted_branch.GetStatus());
    EXPECT_TRUE(unsorted_branch.Instructions()[4].provided_order.empty());
    EXPECT_EQ(unsorted_branch.Instructions()[5].op, HighOp::kOrder);

    // UNION DISTINCT (non-kUnionAll) with OrderKeys still delivers its full
    // OrderKeys via OocSortSink on the coordinator fallback.
    const HighProgram union_distinct =
        LambEditor(
            {make_values(l_schema, {}), make_order(0, l_schema, {k_desc_nf}),
             make_values(l_schema, {}), make_order(2, l_schema, {k_desc_nf}),
             make_set(SetOperationKind::kUnion, l_schema, {k_desc_nf}, 1, 3)})
            .Finish();
    ASSERT_SUCCESS(union_distinct.GetStatus());
    EXPECT_FALSE(SortedSetOpLowerable(union_distinct.Instructions()[4],
                                      union_distinct.Instructions()));
    EXPECT_EQ(union_distinct.Instructions()[4].provided_order.size(), 1U);

    // Domain coercion (INT64 -> DOUBLE) drops order so secondary keys cannot
    // be silently inverted by precision loss.
    const Schema d_schema(
        "l", {Column("k", ValueType::kDouble), Column("x", ValueType::kInt64)});
    const HighProgram coerced =
        LambEditor(
            {make_values(l_schema, {}), make_order(0, l_schema, {lk_asc}),
             make_values(d_schema, {}), make_order(2, d_schema, {lk_asc}),
             make_set(SetOperationKind::kUnionAll, d_schema, {lk_asc}, 1, 3)})
            .Finish();
    ASSERT_SUCCESS(coerced.GetStatus());
    EXPECT_TRUE(coerced.Instructions()[4].provided_order.empty());

    // Non-kUnionAll kSet (INTERSECT) claims order and lowers to MergeSetOp
    // only when SortedSetOpLowerable holds (full-width permutation,
    // SameSetDomain, and every branch provides the full order).
    const HighOrderKey lx_asc{ColumnValueExp("l.x"), true, true,
                              Collation::kNone};
    const std::vector<Row> s0_rows{
        Row({Value(int64_t{2}), Value(int64_t{10})}),
        Row({Value(int64_t{1}), Value(int64_t{20})}),
        Row({Value(int64_t{1}), Value(int64_t{30})}),
        Row({Value(int64_t{2}), Value(int64_t{10})}),
    };
    const std::vector<Row> s1_rows{
        Row({Value(int64_t{2}), Value(int64_t{10})}),
        Row({Value(int64_t{1}), Value(int64_t{30})}),
        Row({Value(int64_t{3}), Value(int64_t{99})}),
    };
    const HighProgram sorted_inter =
        LambEditor({make_values(l_schema, s0_rows),
                    make_order(0, l_schema, {k_desc_nf, lx_asc}),
                    make_values(l_schema, s1_rows),
                    make_order(2, l_schema, {k_desc_nf, lx_asc}),
                    make_set(SetOperationKind::kIntersect, l_schema,
                             {k_desc_nf, lx_asc}, 1, 3),
                    make_order(4, l_schema, {k_desc_nf, lx_asc})})
            .Finish();
    ASSERT_SUCCESS(sorted_inter.GetStatus());
    EXPECT_TRUE(SortedSetOpLowerable(sorted_inter.Instructions()[4],
                                     sorted_inter.Instructions()));
    EXPECT_EQ(sorted_inter.Instructions()[4].provided_order.size(), 2U);

    // One branch providing only a prefix must NOT take MergeSetOp; it lowers
    // to the hash coordinator + OocSortSink(keys), which still delivers the
    // full OrderKeys order (eliding the redundant parent HighOp::kOrder) and
    // returns exact rows in requested order.
    const HighProgram prefix_only =
        LambEditor({make_values(l_schema, s0_rows),
                    make_order(0, l_schema, {k_desc_nf, lx_asc}),
                    make_values(l_schema, s1_rows),
                    make_order(2, l_schema, {k_desc_nf}),
                    make_set(SetOperationKind::kIntersect, l_schema,
                             {k_desc_nf, lx_asc}, 1, 3),
                    make_order(4, l_schema, {k_desc_nf, lx_asc})})
            .Finish();
    ASSERT_SUCCESS(prefix_only.GetStatus());
    EXPECT_FALSE(SortedSetOpLowerable(prefix_only.Instructions()[4],
                                      prefix_only.Instructions()));
    EXPECT_EQ(prefix_only.Instructions()[4].provided_order.size(), 2U);

    ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                          Database::Create("setop_prefix_" + RandomString()));
    const ScopeExit cleanup([&] { db->DeleteAll(); });
    auto ctx = db->BeginReadOnlyContext();
    auto explain_of = [&](const PipelineGraph& g) {
      std::ostringstream exp;
      for (const auto& st : g.stages) {
        if (st.source) st.source->DumpExplain(exp, 0);
        if (st.sink) st.sink->DumpExplain(exp, 0);
      }
      return exp.str();
    };
    {
      HighQuery sq{sorted_inter, {}, {}};
      PipelineGraph sgraph;
      ASSERT_SUCCESS(PipelineLowering::LowerHigh(sq, ctx, &sgraph));
      const std::string sexp = explain_of(sgraph);
      EXPECT_NE(sexp.find("MergeSetOp"), std::string::npos) << sexp;
      EXPECT_EQ(sexp.find("SetOperation"), std::string::npos) << sexp;
      PipelineExecutor sexec(&ctx, std::move(sgraph));
      std::vector<Row> sgot;
      DataChunk schunk;
      while (sexec.NextBatch(&schunk) > 0) {
        for (size_t i = 0; i < schunk.Size(); ++i)
          sgot.push_back(schunk.RowAt(i));
      }
      ASSERT_SUCCESS(sexec.GetStatus());
      ASSERT_EQ(sgot.size(), 2U);
      EXPECT_EQ(sgot[0], Row({Value(int64_t{2}), Value(int64_t{10})}));
      EXPECT_EQ(sgot[1], Row({Value(int64_t{1}), Value(int64_t{30})}));
    }
    {
      HighQuery pq{prefix_only, {}, {}};
      PipelineGraph graph;
      ASSERT_SUCCESS(PipelineLowering::LowerHigh(pq, ctx, &graph));
      const std::string exp = explain_of(graph);
      EXPECT_EQ(exp.find("MergeSetOp"), std::string::npos) << exp;
      EXPECT_NE(exp.find("SetOperation"), std::string::npos) << exp;
      PipelineExecutor exec(&ctx, std::move(graph));
      std::vector<Row> got;
      DataChunk chunk;
      while (exec.NextBatch(&chunk) > 0) {
        for (size_t i = 0; i < chunk.Size(); ++i) got.push_back(chunk.RowAt(i));
      }
      ASSERT_SUCCESS(exec.GetStatus());
      ASSERT_EQ(got.size(), 2U);
      EXPECT_EQ(got[0], Row({Value(int64_t{2}), Value(int64_t{10})}));
      EXPECT_EQ(got[1], Row({Value(int64_t{1}), Value(int64_t{30})}));
    }
  }
}

TEST(HighProgramTest, MergeAndBandJoinOrderHoldsUnderForcedSpillAndRebind) {
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create("join_order_" + RandomString()));
  auto& budget = ProcessMemoryBudget::Global();
  const ScopeExit cleanup([&] {
    budget.SetTestAlwaysSpill(false);
    db->DeleteAll();
  });
  auto ctx = db->BeginReadOnlyContext();
  const Schema l_schema(
      "l", {Column("k", ValueType::kInt64), Column("x", ValueType::kInt64)});
  const Schema r_schema(
      "r", {Column("k", ValueType::kInt64), Column("y", ValueType::kInt64)});
  const Schema lr_schema = l_schema + r_schema;
  const std::vector<Row> l_rows{
      Row({Value(int64_t{2}), Value(int64_t{10})}),
      Row({Value(), Value(int64_t{99})}),
      Row({Value(int64_t{1}), Value(int64_t{30})}),
      Row({Value(int64_t{1}), Value(int64_t{20})}),
  };
  const std::vector<Row> r_rows{
      Row({Value(int64_t{1}), Value(int64_t{100})}),
      Row({Value(int64_t{1}), Value(int64_t{200})}),
      Row({Value(int64_t{3}), Value(int64_t{300})}),
  };
  const HighOrderKey lk_asc{ColumnValueExp("l.k"), true, true,
                            Collation::kNone};
  const HighOrderKey rk_asc{ColumnValueExp("r.k"), true, true,
                            Collation::kNone};
  const HighOrderKey ry_desc{ColumnValueExp("r.y"), false, false,
                             Collation::kNone};
  auto run_prog = [&](const HighProgram& prog) {
    HighQuery query{prog, {}, {}};
    PipelineGraph graph;
    EXPECT_EQ(PipelineLowering::LowerHigh(query, ctx, &graph),
              Status::kSuccess);
    PipelineExecutor exec(&ctx, std::move(graph));
    std::vector<Row> out;
    DataChunk batch;
    while (exec.NextBatch(&batch)) {
      for (size_t i = 0; i < batch.Size(); ++i) out.push_back(batch.RowAt(i));
    }
    EXPECT_EQ(exec.GetStatus(), Status::kSuccess);
    return out;
  };

  for (const bool spill : {false, true}) {
    SCOPED_TRACE(spill);
    budget.SetTestAlwaysSpill(spill);
    LambOp lv, lo, rv, ro, mj, inc, dist;
    lv.op = HighOp::kValues;
    lv.schema = l_schema;
    lv.attrs = std::make_shared<const std::vector<Row>>(l_rows);
    lo.op = HighOp::kOrder;
    lo.schema = l_schema;
    lo.inputs = {HighInput{0, {}, {}}};
    lo.attrs = LambOrdering{{lk_asc}};
    rv.op = HighOp::kValues;
    rv.schema = r_schema;
    rv.attrs = std::make_shared<const std::vector<Row>>(r_rows);
    ro.op = HighOp::kOrder;
    ro.schema = r_schema;
    ro.inputs = {HighInput{2, {}, {}}};
    ro.attrs = LambOrdering{{rk_asc}};
    auto hj = std::make_shared<HighJoin>();
    hj->kind = JoinKind::kLeftOuter;
    hj->left_keys = {ColumnName("l", "k")};
    hj->right_keys = {ColumnName("r", "k")};
    mj.op = HighOp::kMergeJoin;
    mj.schema = lr_schema;
    mj.inputs = {HighInput{1, {}, {}}, HighInput{3, {}, {}}};
    mj.attrs = std::shared_ptr<const HighJoin>(std::move(hj));
    inc.op = HighOp::kIncrementalSort;
    inc.schema = lr_schema;
    inc.inputs = {HighInput{4, {}, {}}};
    inc.attrs = LambIncrementalSort{{lk_asc}, {ry_desc}};
    dist.op = HighOp::kDistinct;
    dist.schema = lr_schema;
    dist.inputs = {HighInput{5, {}, {}}};
    dist.attrs.emplace<LambDistinct>().keys = LambDistinct::Slots{0};

    const HighProgram prog =
        LambEditor({lv, lo, rv, ro, mj, inc, dist}).Finish();
    ASSERT_SUCCESS(prog.GetStatus());
    EXPECT_EQ(prog.Instructions()[5].op, HighOp::kIncrementalSort);
    EXPECT_EQ(prog.Instructions()[6].op, HighOp::kUniqueAdjacent);

    const auto rows = run_prog(prog);
    ASSERT_EQ(rows.size(), 3U);
    EXPECT_TRUE(rows[0][0].IsNull());
    EXPECT_EQ(rows[1][0], Value(int64_t{1}));
    EXPECT_EQ(rows[1][3], Value(int64_t{200}));
    EXPECT_EQ(rows[2][0], Value(int64_t{2}));
    EXPECT_TRUE(rows[2][3].IsNull());

    // Rebinding MergeJoin's left input to unordered Values drops the order and
    // restores a full Sort.
    const auto code = prog.Instructions();
    LambEditor edit(HighProgram::Tail(code.begin(), code.end()));
    ASSERT_SUCCESS(edit.ReplaceOperand({4, 0}, 0));
    const HighProgram rebound = std::move(edit).Finish();
    ASSERT_SUCCESS(rebound.GetStatus());
    EXPECT_TRUE(rebound.Instructions()[4].provided_order.empty());
    EXPECT_EQ(rebound.Instructions()[5].op, HighOp::kOrder);

    // BandJoin LEFT OUTER (l.k < r.k) with IncrementalSort on (l.k, r.y DESC).
    auto bhj = std::make_shared<HighJoin>();
    bhj->kind = JoinKind::kLeftOuter;
    bhj->left_keys = {ColumnName("l", "k")};
    bhj->right_keys = {ColumnName("r", "k")};
    bhj->comparison = BinaryOperation::kLessThan;
    LambOp bj;
    bj.op = HighOp::kBandJoin;
    bj.schema = lr_schema;
    bj.inputs = {HighInput{1, {}, {}}, HighInput{3, {}, {}}};
    bj.attrs = std::shared_ptr<const HighJoin>(std::move(bhj));
    const HighProgram bprog = LambEditor({lv, lo, rv, ro, bj, inc}).Finish();
    ASSERT_SUCCESS(bprog.GetStatus());
    EXPECT_EQ(bprog.Instructions()[5].op, HighOp::kIncrementalSort);
    const auto brows = run_prog(bprog);
    ASSERT_EQ(brows.size(), 4U);
    EXPECT_TRUE(brows[0][0].IsNull());
    EXPECT_EQ(brows[1][0], Value(int64_t{1}));
    EXPECT_EQ(brows[1][3], Value(int64_t{300}));
    EXPECT_EQ(brows[2][0], Value(int64_t{1}));
    EXPECT_EQ(brows[3][0], Value(int64_t{2}));
    EXPECT_EQ(brows[3][3], Value(int64_t{300}));
  }
  ASSERT_SUCCESS(ctx.Abort());
}

TEST(HighProgramTest, StageScratchIsReusedWhileOpenAndReleasedOnReclaim) {
  const ScopedEnvVar eager_jit("TINYLAMB_JIT_THRESHOLD_ROWS", "1");
  const Schema schema(
      "t", {Column("x", ValueType::kInt64), Column("y", ValueType::kInt64)});
  const Expression e0 = BinaryExpressionExp(
      ColumnValueExp("t.x"), BinaryOperation::kAdd, ConstantValueExp(Value(1)));
  const Expression e1 =
      BinaryExpressionExp(ColumnValueExp("t.y"), BinaryOperation::kMultiply,
                          ConstantValueExp(Value(2)));
  const std::vector<NamedExpression> cols{{"a", e0}, {"b", e1}};
  auto stage = std::make_shared<LambProjectionStage>();
  auto i0 = LambProjectionStage::Match(0, e0, schema);
  auto i1 = LambProjectionStage::Match(1, e1, schema);
  ASSERT_TRUE(i0 && i1);
  stage->items = {*i0, *i1};

  DataChunk input(schema, 4);
  for (int64_t i = 0; i < 4; ++i) input.Append(Row({Value(i), Value(i + 10)}));
  DataChunk out;
  bool exhausted = false;

  auto& budget = ProcessMemoryBudget::Global();
  budget.ResetForTest(size_t{4} << 20, 0, 0, false);
  const ScopeExit restore([&] {
    budget.ApplyConfigForTest(ProcessMemoryBudget::ComputeConfigFromEnv(),
                              true);
  });
  QueryMemoryCoordinator coord(&budget);
  constexpr size_t kGrant = size_t{2} << 20;
  ASSIGN_OR_ASSERT_FAIL(QueryMemoryGrant, grant,
                        coord.AcquireGrant(kGrant, kGrant, 50));
  PipelineContext ctx(nullptr, std::move(grant), 1);

  ProjectOp op(cols, schema, stage);
  ASSERT_SUCCESS(op.Open(&ctx));
  ASSERT_SUCCESS(TestProcessChunk(op, &ctx, input, &out, &exhausted));
  const size_t first_used = ctx.grant.UsedBytes();
  const bool jit = StageEvalEnabled() && JitInt64Kernels::Available();
  if (jit) EXPECT_GT(first_used, 0U);

  // Subsequent batches reuse the same reservation without growing UsedBytes.
  for (int iter = 0; iter < 3; ++iter) {
    ASSERT_SUCCESS(TestProcessChunk(op, &ctx, input, &out, &exhausted));
    EXPECT_EQ(ctx.grant.UsedBytes(), first_used);
    ASSERT_EQ(out.Size(), 4U);
    EXPECT_EQ(out.RowAt(3), Row({Value(int64_t{4}), Value(int64_t{26})}));
  }

  // Memory pressure (SpillRequested) drops the resident scratch cleanly.
  ASSERT_GT(budget.SoftLimit(), budget.TotalUsed());
  const size_t rest = budget.SoftLimit() - budget.TotalUsed();
  ASSIGN_OR_ASSERT_FAIL(QueryMemoryGrant, peer,
                        coord.AcquireGrant(rest, rest, 50));
  QueryMemoryGrant::LocalBatchCache peer_pin(&peer, 0);
  ASSERT_TRUE(peer_pin.Reserve(rest));
  QueryMemoryGrant::LocalBatchCache grant_pin(&ctx.grant, 0);
  const size_t slack = kGrant - ctx.grant.UsedBytes();
  ASSERT_TRUE(grant_pin.Reserve(slack));
  Status failure;
  ASSERT_FALSE(budget.TryReserveWithReclaim(MemoryPoolKind::kQuery, 512U << 10,
                                            &failure));
  ASSERT_TRUE(ctx.grant.SpillRequested());
  grant_pin.ReleaseAll();
  ASSERT_SUCCESS(TestProcessChunk(op, &ctx, input, &out, &exhausted));
  EXPECT_EQ(ctx.grant.UsedBytes(), 0U);
  EXPECT_EQ(out.RowAt(2), Row({Value(int64_t{3}), Value(int64_t{24})}));
  peer_pin.ReleaseAll();
  peer.ReleaseGrant();
  (void)ctx.grant.ReleaseUnusedGrantForReclaim();
  ASSERT_FALSE(ctx.grant.SpillRequested());

  // Re-acquires after pressure subsides and releases on explicit
  // ReleaseScratch.
  ASSERT_SUCCESS(TestProcessChunk(op, &ctx, input, &out, &exhausted));
  if (jit) EXPECT_EQ(ctx.grant.UsedBytes(), first_used);
  op.ReleaseScratch();
  EXPECT_EQ(ctx.grant.UsedBytes(), 0U);

  // Switching to a second grant releases the first grant's reservation.
  ASSERT_SUCCESS(TestProcessChunk(op, &ctx, input, &out, &exhausted));
  QueryMemoryCoordinator local_coord(nullptr);
  ASSIGN_OR_ASSERT_FAIL(QueryMemoryGrant, other_grant,
                        local_coord.AcquireGrant(size_t{1} << 20));
  PipelineContext other_ctx(nullptr, std::move(other_grant), 1);
  ASSERT_SUCCESS(TestProcessChunk(op, &other_ctx, input, &out, &exhausted));
  EXPECT_EQ(ctx.grant.UsedBytes(), 0U);
  op.ReleaseScratch();
  EXPECT_EQ(other_ctx.grant.UsedBytes(), 0U);

  // OocGroupAggSink reuses ChildBatch scratch across Consume calls and drops
  // it on OnSpillRequested / Combine / Finalize. Disable stage JIT (so
  // TryRunUngroupedReduceStage does not fuse away ChildBatch) and use
  // non-affine expressions (so E7b affine SUM factoring does not bypass it).
  const ScopedEnvVar disable_reduce_jit("TINYLAMB_DISABLE_STAGE_JIT", "1");
  const Expression ae0 = BinaryExpressionExp(
      ColumnValueExp("t.x"), BinaryOperation::kAdd, ColumnValueExp("t.y"));
  const Expression ae1 = BinaryExpressionExp(
      ColumnValueExp("t.x"), BinaryOperation::kMultiply, ColumnValueExp("t.y"));
  auto ai0 = LambProjectionStage::Match(0, ae0, schema);
  auto ai1 = LambProjectionStage::Match(1, ae1, schema);
  ASSERT_TRUE(ai0 && ai1);
  const Schema agg_out(
      "o", {Column("s0", ValueType::kInt64), Column("s1", ValueType::kInt64)});
  std::vector<Expression> aggs{
      std::make_shared<AggregateExpression>(AggregationType::kSum, ae0),
      std::make_shared<AggregateExpression>(AggregationType::kSum, ae1),
  };
  auto bindings = std::make_shared<StateBindings>();
  bindings->Define(&aggs[0]->AsAggregateExpression(), schema, std::nullopt);
  bindings->Define(&aggs[1]->AsAggregateExpression(), schema, std::nullopt);
  bindings->Seal();
  OocGroupAggSink sink(schema, {}, std::move(aggs), agg_out, "ScratchAgg");
  const std::array<LambProjectionStage::Item, 2> children{*ai0, *ai1};
  sink.BindReduction(HighRows{0},
                     HighMultiplicity{0, HighMultiplicity::Use::kEvaluatedRuns},
                     std::move(bindings), children);
  ASSIGN_OR_ASSERT_FAIL(QueryMemoryGrant, agg_grant,
                        local_coord.AcquireGrant(size_t{1} << 20));
  PipelineContext agg_ctx(nullptr, std::move(agg_grant), 1);
  ASSERT_SUCCESS(sink.Init(&agg_ctx, 1));
  ASSERT_SUCCESS(TestConsumeChunk(sink, &agg_ctx, 0, input));
  const size_t agg_used = agg_ctx.grant.UsedBytes();
  ASSERT_SUCCESS(TestConsumeChunk(sink, &agg_ctx, 0, input));
  EXPECT_EQ(agg_ctx.grant.UsedBytes(), agg_used);
  ASSERT_SUCCESS(sink.OnSpillRequested(&agg_ctx));
  const size_t after_spill = agg_ctx.grant.UsedBytes();
  if (StageEvalEnabled()) EXPECT_LT(after_spill, agg_used);
  ASSERT_SUCCESS(TestConsumeChunk(sink, &agg_ctx, 0, input));
  const size_t after_third = agg_ctx.grant.UsedBytes();
  if (StageEvalEnabled()) EXPECT_GT(after_third, after_spill);
  ASSERT_SUCCESS(sink.Combine(&agg_ctx));
  EXPECT_EQ(agg_ctx.grant.UsedBytes(), after_spill);
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<PipelineSource>, src,
                        sink.Finalize(&agg_ctx));
  ASSERT_SUCCESS(src->Open(&agg_ctx));
  DataChunk res;
  ASSIGN_OR_ASSERT_FAIL(bool, got, TestNextChunk(*src, &agg_ctx, &res, 8));
  ASSERT_TRUE(got);
  ASSERT_EQ(res.Size(), 1U);
  // 3 batches * (sum(10,12,14,16)=52, sum(0,11,24,39)=74)
  EXPECT_EQ(res.RowAt(0), Row({Value(int64_t{156}), Value(int64_t{222})}));
  src.reset();
  EXPECT_EQ(agg_ctx.grant.UsedBytes(), 0U);
}

TEST(HighProgramTest, BindStageInputsBoolCheckUsesZoneMapAndNullBitmap) {
  TestTileBindPool tile_bind_pool;
  Column bcol("b", ValueType::kInt64);
  bcol.SetBool(true);
  const Schema schema("t", {bcol});
  const Expression expr =
      FunctionCallExp("nulliferror", {ColumnValueExp("t.b")});
  auto item = LambProjectionStage::Match(0, expr, schema);
  ASSERT_TRUE(item);
  ASSERT_TRUE(item->program.code.front().predicate_result);

  // Valid [0, 1] with populated ZoneMap and all-NULL with populated ZoneMap.
  DataChunk valid(schema, 4);
  valid.Append(Row({Value(int64_t{0})}));
  valid.Append(Row({Value(int64_t{1})}));
  valid.Append(Row({Value()}));
  std::vector<LambScalar::Input> views;
  EXPECT_TRUE(tile_bind_pool.Bind(valid, *item, views));

  DataChunk all_null(schema, 2);
  all_null.Append(Row({Value()}));
  all_null.Append(Row({Value()}));
  views.clear();
  EXPECT_TRUE(tile_bind_pool.Bind(all_null, *item, views));

  // Uninitialized ZoneMap (AdoptColumns(..., false)) with >64 rows, testing
  // both all-null first word, non-null word, and invalid payload (>1 and -1).
  auto make_adopted = [&](std::span<const int64_t> vals,
                          std::span<const uint8_t> nulls) {
    ColumnVector cv(ValueType::kInt64, vals.size());
    cv.AppendIntBatch(ValueType::kInt64, false, vals.data(), nulls.data(),
                      vals.size());
    std::vector<ColumnVector> cols;
    cols.push_back(std::move(cv));
    DataChunk ch;
    ch.AdoptColumns(std::move(cols), vals.size(), nullptr, false);
    return ch;
  };
  std::vector<int64_t> vals(130, 0);
  std::vector<uint8_t> nulls(130, 0);
  for (size_t i = 0; i < 64; ++i) {
    vals[i] = 42;  // Masked by NULL in word 0.
    nulls[i] = 1;
  }
  vals[65] = 1;
  vals[129] = 99;  // Masked by NULL in tail word.
  nulls[129] = 1;
  views.clear();
  EXPECT_TRUE(tile_bind_pool.Bind(make_adopted(vals, nulls), *item, views));

  nulls[129] = 0;  // Now live invalid payload 99.
  views.clear();
  EXPECT_FALSE(tile_bind_pool.Bind(make_adopted(vals, nulls), *item, views));

  vals[129] = -1;  // Negative payload is also invalid for BOOL.
  views.clear();
  EXPECT_FALSE(tile_bind_pool.Bind(make_adopted(vals, nulls), *item, views));
}

TEST(HighProgramTest, LambFactsEpistemicWrappersAndLattices) {
  static_assert(!std::is_default_constructible_v<Proven<size_t>>);
  static_assert(!std::is_default_constructible_v<Guard<size_t>>);
  static_assert(!std::is_default_constructible_v<Estimate<size_t>>);
  static_assert(!std::is_convertible_v<size_t, Proven<size_t>>);
  static_assert(!std::is_convertible_v<size_t, Guard<size_t>>);
  static_assert(!std::is_convertible_v<size_t, Estimate<size_t>>);
  static_assert(!std::is_convertible_v<Proven<size_t>, size_t>);
  static_assert(!std::is_convertible_v<Guard<size_t>, Proven<size_t>>);
  static_assert(!std::is_convertible_v<Estimate<size_t>, Proven<size_t>>);
  static_assert(!std::is_convertible_v<Proven<size_t>, Guard<size_t>>);
  static_assert(!std::is_convertible_v<Estimate<size_t>, Guard<size_t>>);
  static_assert(!std::is_convertible_v<Proven<size_t>, Estimate<size_t>>);
  static_assert(!std::is_convertible_v<Guard<size_t>, Estimate<size_t>>);
  static_assert(!std::is_constructible_v<Proven<size_t>, Estimate<size_t>>);
  static_assert(!std::is_constructible_v<Proven<size_t>, Guard<size_t>>);

  using T = TemporalRank;
  const std::array<FreqScope, 15> scopes{
      FreqScope::Uniform(T::kStatic),
      FreqScope::Uniform(T::kQuery),
      FreqScope::Uniform(T::kBlock),
      FreqScope::Uniform(T::kSubRegion),
      FreqScope::Dict(0, 1, 10),
      FreqScope::Dict(1, 1, 10),
      FreqScope::Dict(0, 1, 11),
      FreqScope::Dict(0, 2, 10),
      FreqScope::Dict(0, uint64_t{1} << 40, uint64_t{1} << 41),
      FreqScope::Run(0, 0),
      FreqScope::Run(1, 0),
      FreqScope::Uniform(T::kTile),
      FreqScope::Uniform(T::kWord64),
      FreqScope::Uniform(T::kRow),
      FreqScope::Row(),
  };

  EXPECT_EQ(Proven<size_t>(0).value, 0U);
  EXPECT_EQ(Guard<int>(7), Guard<int>(7));
  EXPECT_NE(Estimate<size_t>(3), Estimate<size_t>(4));
  EXPECT_EQ(
      FreqScope::Join(FreqScope::Dict(0, 1, 10), FreqScope::Dict(0, 1, 10)),
      FreqScope::Dict(0, 1, 10));
  EXPECT_EQ(
      FreqScope::Join(FreqScope::Dict(0, 1, 10), FreqScope::Dict(1, 1, 10)),
      (FreqScope{T::kSubRegion, IndexFiber::Row()}));
  EXPECT_EQ(
      FreqScope::Join(FreqScope::Dict(0, 1, 10), FreqScope::Dict(0, 1, 11)),
      (FreqScope{T::kSubRegion, IndexFiber::Row()}));
  EXPECT_EQ(
      FreqScope::Join(FreqScope::Dict(0, 1, 10), FreqScope::Dict(0, 2, 10)),
      (FreqScope{T::kSubRegion, IndexFiber::Row()}));
  EXPECT_EQ(FreqScope::Join(FreqScope::Dict(0, 1, 10), FreqScope::Run(0, 0)),
            (FreqScope{T::kSubRegion, IndexFiber::Row()}));
  EXPECT_EQ(FreqScope::Join(FreqScope::Run(0, 0), FreqScope::Run(1, 0)),
            (FreqScope{T::kSubRegion, IndexFiber::Row()}));
  EXPECT_EQ(
      FreqScope::Join(FreqScope::Dict(0, 1, 10), FreqScope::Uniform(T::kTile)),
      FreqScope::Dict(0, 1, 10, T::kTile));
  EXPECT_EQ(FreqScope::Dict(0, 1, 10) <=> FreqScope::Run(0, 0),
            std::partial_ordering::unordered);
  EXPECT_EQ(FreqScope::Dict(0, 1, 10) <=> FreqScope::Dict(0, 1, 11),
            std::partial_ordering::unordered);
  EXPECT_EQ(FreqScope::Dict(0, 1, 10) <=> FreqScope::Uniform(T::kTile),
            std::partial_ordering::unordered);
  EXPECT_LT(FreqScope::Uniform(T::kSubRegion), FreqScope::Dict(0, 1, 10));
  EXPECT_LT(FreqScope::Uniform(T::kSubRegion), FreqScope::Run(0, 0));
  EXPECT_LT(FreqScope::Dict(0, 1, 10), FreqScope::Row());
  EXPECT_LT(FreqScope::Uniform(T::kTile), FreqScope::Uniform(T::kWord64));
  EXPECT_LT(FreqScope::Uniform(T::kWord64), FreqScope::Uniform(T::kRow));
  EXPECT_LT(FreqScope::Uniform(T::kRow), FreqScope::Row());
  const FreqScope noisy_query{T::kQuery,
                              IndexFiber{IndexFiberKind::kUniform, 7, 99, 123}};
  EXPECT_EQ(noisy_query, FreqScope::Uniform(T::kQuery));
  EXPECT_EQ(
      FreqScope::Join(noisy_query, FreqScope::Uniform(T::kStatic)).fiber.id,
      0U);
  for (const auto& a : scopes) {
    EXPECT_EQ(FreqScope::Join(a, a), a);
    for (const auto& b : scopes) {
      const auto ab = FreqScope::Join(a, b);
      EXPECT_EQ(ab, FreqScope::Join(b, a));
      EXPECT_EQ(a <= b, ab == b);
      EXPECT_TRUE(a <= ab && b <= ab);
      for (const auto& c : scopes) {
        EXPECT_EQ(FreqScope::Join(ab, c),
                  FreqScope::Join(a, FreqScope::Join(b, c)));
      }
    }
  }

  EffectFlags drop_only;
  drop_only.can_drop = true;
  EXPECT_EQ(EffectFlags{}, EffectFlags::Conservative());
  EXPECT_EQ(EffectFlags::Pure().Meet(drop_only), drop_only);
  EXPECT_EQ(EffectFlags::Pure().Meet(EffectFlags::Conservative()),
            EffectFlags::Conservative());
  EXPECT_EQ((LambEvaluation{}).ToEffectFlags(), EffectFlags::Pure());
  EXPECT_EQ((LambEvaluation{.may_raise = true}).ToEffectFlags(),
            EffectFlags::Conservative());
  EXPECT_EQ((LambEvaluation{.volatile_call = true}).ToEffectFlags(),
            EffectFlags::Conservative());
  EXPECT_EQ((LambEvaluation{.unknown = true}).ToEffectFlags(),
            EffectFlags::Conservative());
  const LambEvaluation group_count{.scope = LambEvaluation::Scope::kWholeGroup,
                                   .needs_count_bound = true};
  EXPECT_EQ(group_count.ToEffectFlags(LambEvaluation::Scope::kRow, 10),
            EffectFlags::Conservative());
  EXPECT_EQ(group_count.ToEffectFlags(LambEvaluation::Scope::kWholeGroup),
            EffectFlags::Conservative());
  EXPECT_EQ(group_count.ToEffectFlags(LambEvaluation::Scope::kWholeGroup,
                                      static_cast<uint64_t>(INT64_MAX) + 1),
            EffectFlags::Conservative());
  EXPECT_EQ(group_count.ToEffectFlags(LambEvaluation::Scope::kWholeGroup, 10),
            drop_only);

  const ReprFacts repr;
  EXPECT_EQ(repr.alias_set, ReprFacts::kUnknownAliasSet);
  EXPECT_EQ(repr.alignment, 1U);
  EXPECT_EQ(repr.tail_padding_bytes, 0U);
  EXPECT_FALSE(repr.slice_zero_padded);
  EXPECT_NE(DomainKind::kBase, DomainKind::kGroup);
  EXPECT_NE(ErrorRegime::kStrict, ErrorRegime::kSuppressed);

  LambCardinality card;
  card.rows = 0;
  EXPECT_FALSE(card.ProvenUpperBound().has_value());
  EXPECT_EQ(card.EstimatedRows(), Estimate<size_t>(0));
  card.upper_bound = 5;
  EXPECT_EQ(card.ProvenUpperBound(), Proven<size_t>(5));
}

TEST(HighProgramTest, LambEditorInsertOnEdgeEraseAndStableIds) {
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create("editor_ins_" + RandomString()));
  const ScopeExit cleanup([&] { db->DeleteAll(); });
  auto ctx = db->BeginReadOnlyContext();
  const auto base = ImportHigh(Input("t"));
  const Schema schema = base.Instructions().front().schema;
  HighProgram::Tail code(2);
  code[0] = base.Instructions().front();
  code[1].op = HighOp::kSlice;
  code[1].schema = schema;
  code[1].attrs = LambSlice{10, 0};
  code[1].inputs = {{0, {}, {}}};
  LambEditor edit(std::move(code));
  ASSERT_SUCCESS(edit.GetStatus());
  const LambOrigin orig0 = edit.Node(0).origin;
  const LambOrigin orig1 = edit.Node(1).origin;

  LambOp bad_dead;
  bad_dead.op = HighOp::kSlice;
  bad_dead.schema = schema;
  bad_dead.attrs = LambSlice{1, 0};
  bad_dead.inputs = {{99, {}, {}}};
  EXPECT_FALSE(edit.Insert(bad_dead).HasValue());

  LambOp bad_result = bad_dead;
  bad_result.inputs = {{0, {}, {}, 1}};
  EXPECT_FALSE(edit.Insert(bad_result).HasValue());

  LambOp bad_cmd;
  bad_cmd.op = HighOp::kCommand;
  bad_cmd.attrs = HighCommand{StatementType::kSelect};
  EXPECT_FALSE(edit.Insert(bad_cmd).HasValue());

  LambOp bad_region;
  bad_region.op = HighOp::kEmpty;
  bad_region.schema = schema;
  bad_region.regions.push_back(HighRegion{});
  EXPECT_FALSE(edit.Insert(bad_region).HasValue());
  EXPECT_EQ(edit.Revision(), 0U);
  EXPECT_EQ(edit.ArenaSize(), 2U);

  LambOp wrong_schema;
  wrong_schema.op = HighOp::kFilter;
  wrong_schema.schema = Schema("other", {Column("k", ValueType::kInt64)});
  EXPECT_FALSE(edit.InsertOnEdge({1, 0}, wrong_schema).HasValue());

  LambOp non_unary;
  non_unary.op = HighOp::kEmpty;
  non_unary.schema = schema;
  EXPECT_FALSE(edit.InsertOnEdge({1, 0}, non_unary).HasValue());

  LambOp wrong_in;
  wrong_in.op = HighOp::kFilter;
  wrong_in.schema = schema;
  wrong_in.inputs = {{1, {}, {}}};
  EXPECT_FALSE(edit.InsertOnEdge({1, 0}, wrong_in).HasValue());
  wrong_in.inputs = {{0, {}, {}}, {0, {}, {}}};
  EXPECT_FALSE(edit.InsertOnEdge({1, 0}, wrong_in).HasValue());
  EXPECT_EQ(edit.Revision(), 0U);
  ASSERT_EQ(edit.Users(0).size(), 1U);
  EXPECT_EQ(edit.Users(0).front(), (LambEditor::Use{1, 0}));

  LambOp filter;
  filter.op = HighOp::kFilter;
  filter.schema = schema;
  filter.predicate =
      BinaryExpressionExp(ColumnValueExp("t.x"), BinaryOperation::kGreaterThan,
                          ConstantValueExp(Value(int64_t{5})));
  ASSIGN_OR_ASSERT_FAIL(LambEditor::NodeId, fid,
                        edit.InsertOnEdge({1, 0}, std::move(filter)));
  EXPECT_EQ(fid, 2U);
  EXPECT_EQ(edit.Revision(), 1U);
  EXPECT_EQ(edit.Node(0).origin, orig0);
  EXPECT_EQ(edit.Node(1).origin, orig1);
  EXPECT_EQ(edit.Node(fid).origin, (LambOrigin{0, 2}));
  EXPECT_EQ(edit.Node(1).inputs[0].producer, fid);
  EXPECT_EQ(edit.Root(), 1U);

  LambOp extra;
  extra.op = HighOp::kSlice;
  extra.schema = schema;
  extra.attrs = LambSlice{1, 0};
  extra.inputs = {{0, {}, {}}};
  ASSIGN_OR_ASSERT_FAIL(LambEditor::NodeId, eid, edit.Insert(std::move(extra)));
  EXPECT_EQ(eid, 3U);
  EXPECT_EQ(edit.Users(0).size(), 2U);

  EXPECT_FALSE(edit.Erase(edit.Root()).ok());
  EXPECT_FALSE(edit.Erase(0).ok());
  EXPECT_FALSE(edit.Erase(fid).ok());
  EXPECT_FALSE(edit.Erase(99).ok());
  ASSERT_SUCCESS(edit.Erase(eid));
  EXPECT_FALSE(edit.IsAlive(eid));
  EXPECT_FALSE(edit.Erase(eid).ok());
  EXPECT_EQ(edit.Users(0).size(), 1U);
  EXPECT_EQ(edit.Users(0).front(), (LambEditor::Use{fid, 0}));
  EXPECT_TRUE(edit.IsDemandStale(0));
  EXPECT_TRUE(edit.IsAlive(fid));

  HighQuery query{std::move(edit).Finish(), {}, {}};
  ASSERT_SUCCESS(query.program.GetStatus());
  ASSERT_EQ(query.program.Instructions().size(), 3U);
  EXPECT_EQ(query.program.Instructions()[0].op, HighOp::kValues);
  EXPECT_EQ(query.program.Instructions()[1].op, HighOp::kFilter);
  EXPECT_EQ(query.program.Instructions()[2].op, HighOp::kSlice);
  EXPECT_EQ(query.program.Output().producer, 2U);
  EXPECT_EQ(query.program.Instructions()[1].origin, (LambOrigin{0, 2}));

  PipelineGraph graph;
  ASSERT_SUCCESS(PipelineLowering::LowerHigh(query, ctx, &graph));
  PipelineExecutor exec(&ctx, std::move(graph));
  DataChunk batch;
  size_t rows = 0;
  while (exec.NextBatch(&batch)) rows += batch.Size();
  ASSERT_SUCCESS(exec.GetStatus());
  EXPECT_EQ(rows, 2U);
}

TEST(HighProgramTest, LambEditorReplaceAllUsesWithAndCycleChecks) {
  const auto base = ImportHigh(Input("t"));
  const Schema schema = base.Instructions().front().schema;
  HighProgram::Tail code(3);
  code[0] = base.Instructions().front();
  code[1].op = HighOp::kSlice;
  code[1].schema = schema;
  code[1].attrs = LambSlice{2, 0};
  code[1].inputs = {{0, {}, {}}};
  code[2].op = HighOp::kSet;
  code[2].schema = schema;
  code[2].attrs = LambSet{{}, SetOperationKind::kUnionAll};
  code[2].inputs = {{1, {}, {}}, {1, {}, {}}};
  LambEditor edit(std::move(code));
  ASSERT_SUCCESS(edit.GetStatus());

  ASSERT_SUCCESS(edit.ReplaceAllUsesWith(1, 1));
  EXPECT_EQ(edit.Revision(), 0U);
  EXPECT_FALSE(edit.ReplaceAllUsesWith(0, 1).ok());
  EXPECT_FALSE(edit.ReplaceAllUsesWith(0, 2).ok());
  EXPECT_FALSE(edit.ReplaceAllUsesWith(1, 2).ok());
  EXPECT_EQ(edit.Revision(), 0U);
  EXPECT_EQ(edit.Users(1).size(), 2U);

  LambOp wrong;
  wrong.op = HighOp::kEmpty;
  wrong.schema = Schema("w", {Column("k", ValueType::kInt64)});
  ASSIGN_OR_ASSERT_FAIL(LambEditor::NodeId, wid, edit.Insert(std::move(wrong)));
  const size_t rev_before = edit.Revision();
  EXPECT_FALSE(edit.ReplaceAllUsesWith(1, wid).ok());
  EXPECT_EQ(edit.Revision(), rev_before);
  EXPECT_EQ(edit.Users(1).size(), 2U);

  LambOp one_row;
  one_row.op = HighOp::kValues;
  one_row.schema = schema;
  one_row.attrs = std::make_shared<const std::vector<Row>>(std::vector<Row>{
      Row({Value(int64_t{9}), Value(int64_t{8}), Value(int64_t{7})})});
  ASSIGN_OR_ASSERT_FAIL(LambEditor::NodeId, rid,
                        edit.Insert(std::move(one_row)));
  EXPECT_GT(rid, 2U);

  ASSERT_SUCCESS(edit.ReplaceAllUsesWith(1, rid));
  EXPECT_TRUE(edit.Users(1).empty());
  EXPECT_EQ(edit.Users(rid).size(), 2U);
  EXPECT_EQ(edit.Cardinalities()[2].rows, 2U);

  ASSERT_SUCCESS(edit.ReplaceOperand({1, 0}, rid));
  EXPECT_EQ(edit.Node(1).inputs[0].producer, rid);
  EXPECT_FALSE(edit.ReplaceOperand({1, 0}, 1).ok());

  ASSERT_SUCCESS(edit.ReplaceAllUsesWith(2, rid));
  EXPECT_EQ(edit.Root(), rid);
  const HighProgram finished = std::move(edit).Finish();
  ASSERT_SUCCESS(finished.GetStatus());
  ASSERT_EQ(finished.Instructions().size(), 1U);
  EXPECT_EQ(finished.Instructions()[0].op, HighOp::kValues);
  EXPECT_EQ(finished.Cardinality(0).rows, 1U);
}

TEST(HighProgramTest, LambEditorNarrowSchemaRemapsSlotsAndRollsBackAtomically) {
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create("editor_narrow_" + RandomString()));
  const ScopeExit cleanup([&] { db->DeleteAll(); });
  auto ctx = db->BeginReadOnlyContext();
  const Schema schema(
      "t", {Column("k", ValueType::kInt64), Column("s", ValueType::kInt64),
            Column("x", ValueType::kInt64)});
  const Schema out_schema(
      "o", {Column("k", ValueType::kInt64), Column("xp", ValueType::kInt64)});
  const auto build_chain = [&] {
    HighProgram::Tail code(4);
    code[0].op = HighOp::kValues;
    code[0].schema = schema;
    code[0].attrs = std::make_shared<const std::vector<Row>>(std::vector<Row>{
        Row({Value(int64_t{1}), Value(int64_t{100}), Value(int64_t{5})}),
        Row({Value(int64_t{2}), Value(int64_t{200}), Value(int64_t{3})}),
        Row({Value(int64_t{3}), Value(int64_t{300}), Value(int64_t{5})}),
    });
    code[0].provided_order = {{0, true, true, Collation::kNone},
                              {1, true, true, Collation::kNone},
                              {2, false, false, Collation::kNone}};
    code[1].op = HighOp::kOrder;
    code[1].schema = schema;
    code[1].inputs = {{0, {}, {}}};
    code[1].attrs =
        LambOrdering{{{ColumnValueExp("t.x"), true, true, Collation::kNone, 2},
                      {ColumnValueExp("t.k"), true, true, Collation::kNone, 0}},
                     0};
    code[2].op = HighOp::kDistinct;
    code[2].schema = schema;
    code[2].inputs = {{1, {}, {}}};
    code[2].attrs = LambDistinct{LambDistinct::Slots{2}, false};
    code[3].op = HighOp::kMap;
    code[3].schema = out_schema;
    code[3].inputs = {{2, {}, {}}};
    code[3].columns = {
        NamedExpression("k", ColumnValueExp("t.k")),
        NamedExpression("xp", BinaryExpressionExp(
                                  ColumnValueExp("t.x"), BinaryOperation::kAdd,
                                  ConstantValueExp(Value(int64_t{1})))),
    };
    const HighProgram bound(std::move(code));
    EXPECT_TRUE(bound.Valid());
    const auto ins = bound.Instructions();
    return HighProgram::Tail(ins.begin(), ins.end());
  };

  const std::array<size_t, 2> keep_kx{0, 2};
  const std::array<size_t, 3> keep_id{0, 1, 2};
  const std::array<size_t, 2> keep_dup{0, 0};
  const std::array<size_t, 2> keep_oob{0, 3};
  const std::array<size_t, 2> keep_ks{0, 1};

  LambEditor edit(build_chain());
  ASSERT_SUCCESS(edit.GetStatus());
  ASSERT_TRUE(edit.Node(3).ProjectionStage());
  EXPECT_EQ(edit.Node(3).ProjectionStage()->items.front().inputs,
            (std::vector<size_t>{2}));

  ASSERT_SUCCESS(edit.NarrowSchema(0, keep_id));
  EXPECT_FALSE(edit.NarrowSchema(0, keep_dup).ok());
  EXPECT_FALSE(edit.NarrowSchema(0, keep_oob).ok());
  EXPECT_FALSE(edit.NarrowSchema(0, keep_ks).ok());
  EXPECT_FALSE(edit.NarrowSchema(0, keep_kx,
                                 [&](size_t user, std::span<const size_t>) {
                                   return edit.NarrowSchema(
                                       user, keep_kx,
                                       [&](size_t, std::span<const size_t>) {
                                         return Status::kInvalidArgument;
                                       });
                                 })
                   .ok());
  // Even if rewrite_user swallows an inner NarrowSchema failure after partial
  // mutation of `user`, the outermost call must still fail and roll back.
  EXPECT_FALSE(edit.NarrowSchema(0, keep_kx,
                                 [&](size_t user, std::span<const size_t>) {
                                   (void)edit.NarrowSchema(
                                       user, keep_kx,
                                       [&](size_t, std::span<const size_t>) {
                                         return Status::kInvalidArgument;
                                       });
                                   return Status::kSuccess;
                                 })
                   .ok());
  EXPECT_FALSE(edit.NarrowSchema(0, keep_kx,
                                 [&](size_t, std::span<const size_t>) {
                                   LambOp leaf;
                                   leaf.op = HighOp::kEmpty;
                                   leaf.schema = schema;
                                   return edit.Insert(leaf).GetStatus();
                                 })
                   .ok());
  EXPECT_EQ(edit.Revision(), 0U);
  EXPECT_EQ(edit.Node(0).schema.ColumnCount(), 3U);
  EXPECT_EQ(edit.Node(0).Values()->front().Count(), 3U);
  EXPECT_EQ(edit.Node(0).provided_order.size(), 3U);
  EXPECT_EQ(edit.Node(1).schema.ColumnCount(), 3U);
  EXPECT_EQ(edit.Node(1).OrderKeys().front().column_slot, 2U);
  EXPECT_EQ(edit.Node(2).Distinct()->KeySlots(), (LambDistinct::Slots{2}));
  EXPECT_TRUE(edit.Node(3).ProjectionStage());

  ASSERT_SUCCESS(edit.NarrowSchema(
      0, keep_kx, [&](size_t u1, std::span<const size_t> map1) {
        EXPECT_EQ(map1[0], 0U);
        EXPECT_EQ(map1[1], LambEditor::kInvalidSlot);
        EXPECT_EQ(map1[2], 1U);
        return edit.NarrowSchema(u1, keep_kx,
                                 [&](size_t u2, std::span<const size_t>) {
                                   return edit.NarrowSchema(u2, keep_kx);
                                 });
      }));
  EXPECT_EQ(edit.Revision(), 1U);
  EXPECT_EQ(edit.Node(0).schema.ColumnCount(), 2U);
  EXPECT_EQ(edit.Node(0).Values()->front().Count(), 2U);
  ASSERT_EQ(edit.Node(0).provided_order.size(), 1U);
  EXPECT_EQ(edit.Node(0).provided_order[0].slot, 0U);
  EXPECT_EQ(edit.Node(1).OrderKeys().front().column_slot, 1U);
  EXPECT_EQ(edit.Node(1).OrderKeys()[1].column_slot, 0U);
  EXPECT_EQ(edit.Node(2).Distinct()->KeySlots(), (LambDistinct::Slots{1}));
  EXPECT_EQ(edit.Node(3).Stage(), nullptr);
  EXPECT_TRUE(edit.IsDemandStale(0));

  HighQuery query{std::move(edit).Finish(), {}, {}};
  ASSERT_SUCCESS(query.program.GetStatus());
  ASSERT_TRUE(query.program.Instructions()[3].ProjectionStage());
  EXPECT_EQ(
      query.program.Instructions()[3].ProjectionStage()->items.front().inputs,
      (std::vector<size_t>{1}));

  PipelineGraph graph;
  ASSERT_SUCCESS(PipelineLowering::LowerHigh(query, ctx, &graph));
  PipelineExecutor exec(&ctx, std::move(graph));
  DataChunk batch;
  std::vector<Row> rows;
  while (exec.NextBatch(&batch))
    for (size_t i = 0; i < batch.Size(); ++i) rows.push_back(batch.RowAt(i));
  ASSERT_SUCCESS(exec.GetStatus());
  ASSERT_EQ(rows.size(), 2U);
  EXPECT_EQ(rows[0], Row({Value(int64_t{2}), Value(int64_t{4})}));
  EXPECT_EQ(rows[1], Row({Value(int64_t{1}), Value(int64_t{6})}));

  // Self-join HighInput::keys, LambMinMax::value_slot, kAlias VerifyShape
  // rollback, and kWindow ranking_limit->slot remap.
  {
    HighProgram::Tail sj(2);
    sj[0].op = HighOp::kValues;
    sj[0].schema = schema;
    sj[0].attrs = std::make_shared<const std::vector<Row>>();
    auto hj = std::make_shared<HighJoin>();
    hj->kind = JoinKind::kInner;
    hj->left_keys = {ColumnName("t", "x")};
    hj->right_keys = {ColumnName("t", "x")};
    sj[1].op = HighOp::kJoin;
    sj[1].schema = schema + schema;
    sj[1].attrs = std::shared_ptr<const HighJoin>(std::move(hj));
    sj[1].inputs = {{0, {}, {2}}, {0, {}, {2}}};
    LambEditor sj_edit(std::move(sj));
    size_t calls = 0;
    const std::array<size_t, 4> keep_join{0, 2, 3, 5};
    ASSERT_SUCCESS(sj_edit.NarrowSchema(
        0, keep_kx, [&](size_t u, std::span<const size_t>) {
          ++calls;
          return sj_edit.NarrowSchema(u, keep_join);
        }));
    EXPECT_EQ(calls, 1U);
    EXPECT_EQ(sj_edit.Node(1).inputs[0].keys, (std::vector<slot_t>{1}));
    EXPECT_EQ(sj_edit.Node(1).inputs[1].keys, (std::vector<slot_t>{1}));
    ASSERT_SUCCESS(std::move(sj_edit).Finish().GetStatus());
  }
  {
    HighProgram::Tail mm(2);
    mm[0].op = HighOp::kValues;
    mm[0].schema = schema;
    mm[0].attrs = std::make_shared<const std::vector<Row>>();
    mm[1].op = HighOp::kMinMaxIndex;
    mm[1].schema = Schema("", {Column("x", ValueType::kInt64)});
    mm[1].attrs = LambMinMax{2};
    mm[1].inputs = {{0, {}, {}}};
    LambEditor mm_edit(std::move(mm));
    ASSERT_SUCCESS(mm_edit.NarrowSchema(0, keep_kx));
    EXPECT_EQ(std::get<LambMinMax>(mm_edit.Node(1).attrs).value_slot, 1U);
  }
  {
    HighProgram::Tail al(2);
    al[0].op = HighOp::kValues;
    al[0].schema = schema;
    al[0].attrs = std::make_shared<const std::vector<Row>>();
    al[1].op = HighOp::kAlias;
    al[1].schema = schema;
    al[1].attrs = std::make_shared<const HighSource>();
    al[1].inputs = {{0, {}, {}}};
    LambEditor al_edit(std::move(al));
    EXPECT_FALSE(al_edit.NarrowSchema(0, keep_kx).ok());
    EXPECT_EQ(al_edit.Revision(), 0U);
    EXPECT_EQ(al_edit.Node(0).schema.ColumnCount(), 3U);
  }
  {
    auto r1 = std::make_shared<WindowFunctionCallExpression>();
    r1->function = "ROW_NUMBER";
    r1->order_by.push_back({.expression = ColumnValueExp("t.k")});
    auto r2 = std::make_shared<WindowFunctionCallExpression>();
    r2->function = "RANK";
    r2->order_by.push_back({.expression = ColumnValueExp("t.x")});
    auto spec = std::make_shared<LambWindow::Spec>();
    spec->outputs = {NamedExpression("rn", r1), NamedExpression("rk", r2)};
    HighProgram::Tail win(2);
    win[0].op = HighOp::kValues;
    win[0].schema = schema;
    win[0].attrs = std::make_shared<const std::vector<Row>>();
    win[1].op = HighOp::kWindow;
    win[1].schema = schema + Schema("w", {Column("rn", ValueType::kInt64),
                                          Column("rk", ValueType::kInt64)});
    win[1].inputs = {{0, {}, {}}};
    win[1].attrs = LambWindow{spec, HighRankingLimit{1, 5}, false, false};
    LambEditor w_edit(std::move(win));
    ASSERT_SUCCESS(w_edit.GetStatus());
    const std::array<size_t, 4> drop_ranked{0, 1, 2, 3};
    EXPECT_FALSE(w_edit.NarrowSchema(1, drop_ranked).ok());
    EXPECT_EQ(w_edit.Node(1).Window()->ranking_limit->slot, 1U);
    const std::array<size_t, 4> keep_ranked{0, 1, 2, 4};
    ASSERT_SUCCESS(w_edit.NarrowSchema(1, keep_ranked));
    ASSERT_EQ(w_edit.Node(1).Window()->spec->outputs.size(), 1U);
    EXPECT_EQ(w_edit.Node(1).Window()->ranking_limit->slot, 0U);

    HighProgram::Tail win_ovf(2);
    win_ovf[0].op = HighOp::kValues;
    win_ovf[0].schema = schema;
    win_ovf[0].attrs = std::make_shared<const std::vector<Row>>();
    win_ovf[1].op = HighOp::kWindow;
    win_ovf[1].schema = schema + Schema("w", {Column("rn", ValueType::kInt64),
                                              Column("rk", ValueType::kInt64)});
    win_ovf[1].inputs = {{0, {}, {}}};
    win_ovf[1].attrs =
        LambWindow{spec, HighRankingLimit{SIZE_MAX, 5}, false, false};
    LambEditor ovf_edit(std::move(win_ovf));
    EXPECT_FALSE(ovf_edit.NarrowSchema(1, keep_ranked).ok());
    EXPECT_EQ(ovf_edit.Revision(), 0U);
  }
  // Unprojected kScan populates scan->projection; reordered/empty/mismatched,
  // select-bearing, non-kScan scan ops, and kReduce fail closed.
  {
    const Table table(schema, 1);
    auto make_scan_op = [&](HighOp op, const Schema& scan_schema,
                            bool with_select = false,
                            std::vector<size_t> column_ndv = {}) {
      auto hs = std::make_shared<HighScan>();
      hs->table = &table;
      hs->schema = scan_schema;
      hs->column_ndv = std::move(column_ndv);
      if (with_select) {
        hs->select.emplace_back("k", ColumnValueExp("t.k"));
      }
      LambOp n;
      n.op = op;
      n.schema = schema;
      n.attrs = std::shared_ptr<const HighScan>(std::move(hs));
      return n;
    };
    const std::array<size_t, 2> reordered{2, 0};
    LambEditor s_edit(
        {make_scan_op(HighOp::kScan, schema, false, {100, 20, 5})});
    ASSERT_SUCCESS(s_edit.GetStatus());
    EXPECT_FALSE(s_edit.NarrowSchema(0, reordered).ok());
    EXPECT_FALSE(s_edit.NarrowSchema(0, std::span<const size_t>{}).ok());
    EXPECT_EQ(s_edit.Revision(), 0U);
    EXPECT_FALSE(s_edit.Node(0).Scan()->projection.has_value());
    EXPECT_EQ(s_edit.Node(0).Scan()->column_ndv,
              (std::vector<size_t>{100, 20, 5}));
    ASSERT_SUCCESS(s_edit.NarrowSchema(0, keep_kx));
    ASSERT_TRUE(s_edit.Node(0).Scan()->projection.has_value());
    EXPECT_EQ(*s_edit.Node(0).Scan()->projection, (std::vector<slot_t>{0, 2}));
    EXPECT_EQ(s_edit.Node(0).Scan()->column_ndv, (std::vector<size_t>{100, 5}));
    const std::array<size_t, 1> keep_second{1};
    ASSERT_SUCCESS(s_edit.NarrowSchema(0, keep_second));
    EXPECT_EQ(*s_edit.Node(0).Scan()->projection, (std::vector<slot_t>{2}));
    EXPECT_EQ(s_edit.Node(0).Scan()->column_ndv, (std::vector<size_t>{5}));

    LambEditor ndv_mismatch_edit(
        {make_scan_op(HighOp::kScan, schema, false, {100, 20})});
    EXPECT_EQ(ndv_mismatch_edit.NarrowSchema(0, keep_kx),
              Status::kInvalidArgument);
    EXPECT_EQ(ndv_mismatch_edit.Revision(), 0U);
    EXPECT_FALSE(ndv_mismatch_edit.Node(0).Scan()->projection.has_value());
    EXPECT_EQ(ndv_mismatch_edit.Node(0).Scan()->column_ndv,
              (std::vector<size_t>{100, 20}));

    LambEditor mismatch_edit({make_scan_op(
        HighOp::kScan, Schema("t", {Column("k", ValueType::kInt64)}))});
    EXPECT_FALSE(mismatch_edit.NarrowSchema(0, keep_kx).ok());
    LambEditor select_edit({make_scan_op(HighOp::kScan, schema, true)});
    EXPECT_FALSE(select_edit.NarrowSchema(0, keep_kx).ok());
    LambEditor bitmap_edit({make_scan_op(HighOp::kBitmapScan, schema)});
    EXPECT_FALSE(bitmap_edit.NarrowSchema(0, keep_kx).ok());
    EXPECT_EQ(bitmap_edit.Revision(), 0U);

    auto rspec = std::make_shared<LambReduceSpec>();
    rspec->groups.emplace_back("k", ColumnValueExp("t.k"));
    rspec->outputs.emplace_back("c", std::make_shared<AggregateExpression>(
                                         AggregationType::kCount, nullptr));
    HighProgram::Tail red(2);
    red[0].op = HighOp::kValues;
    red[0].schema = schema;
    red[0].attrs = std::make_shared<const std::vector<Row>>();
    red[1].op = HighOp::kReduce;
    red[1].schema = Schema(
        "g", {Column("k", ValueType::kInt64), Column("c", ValueType::kInt64)});
    red[1].inputs = {{0, {}, {}}};
    red[1].attrs = std::shared_ptr<const LambReduceSpec>(rspec);
    LambEditor r_edit(std::move(red));
    const std::array<size_t, 1> keep_first{0};
    EXPECT_FALSE(r_edit.NarrowSchema(1, keep_first).ok());
    EXPECT_EQ(r_edit.Revision(), 0U);
    EXPECT_EQ(r_edit.Node(1).schema.ColumnCount(), 2U);
    EXPECT_EQ(r_edit.Node(1).ReduceSpec(), rspec);
  }
}

TEST(HighProgramTest, LambEditorCompactAndIncrementalTopoBackwardInvalidation) {
  const Schema schema = Input("t")->GetSchema();
  const Table table(schema, 1);
  auto hs = std::make_shared<HighScan>();
  hs->table = &table;
  hs->schema = schema;

  HighProgram::Tail code(4);
  code[0].op = HighOp::kEmpty;  // Unreachable sibling.
  code[0].schema = schema;
  code[1].op = HighOp::kScan;
  code[1].schema = schema;
  code[1].attrs = std::shared_ptr<const HighScan>(hs);
  code[1].provided_order = {{0, true, true, Collation::kNone}};
  code[2].op = HighOp::kFilter;
  code[2].schema = schema;
  code[2].inputs = {{1, {}, {}}};
  code[2].predicate =
      BinaryExpressionExp(ColumnValueExp("t.k"), BinaryOperation::kEquals,
                          ConstantValueExp(Value(int64_t{1})));
  code[2].provided_order = {{0, true, true, Collation::kNone}};
  code[2].bound_effects = {};
  code[3].op = HighOp::kSlice;
  code[3].schema = schema;
  code[3].inputs = {{2, {}, {}}};
  code[3].attrs = LambSlice{2, 0};

  LambEditor edit(std::move(code));
  ASSERT_SUCCESS(edit.GetStatus());
  ASSERT_EQ(edit.Cardinalities()[2].snapshot_source, HighRows{1});

  // Insert a duplicate filter on edge (1 -> 2) at out-of-order NodeId 4, and
  // confirm forward/backward invalidation and R3/R7 handle out-of-order IDs.
  LambOp dup_filter;
  dup_filter.op = HighOp::kFilter;
  dup_filter.schema = schema;
  dup_filter.predicate = edit.Node(2).predicate;
  ASSIGN_OR_ASSERT_FAIL(LambEditor::NodeId, df,
                        edit.InsertOnEdge({2, 0}, std::move(dup_filter)));
  EXPECT_EQ(df, 4U);
  EXPECT_TRUE(edit.Node(2).provided_order.empty());
  EXPECT_EQ(edit.Node(1).provided_order.size(), 1U);
  EXPECT_TRUE(edit.Node(2).bound_effects.unknown);
  EXPECT_TRUE(edit.IsDemandStale(df));
  EXPECT_TRUE(edit.IsDemandStale(1));
  EXPECT_FALSE(edit.IsDemandStale(0));
  EXPECT_EQ(edit.Cardinalities()[2].snapshot_source, HighRows{1});

  const size_t rev_before_compact = edit.Revision();
  ASSERT_SUCCESS(edit.Compact());
  EXPECT_EQ(edit.Revision(), rev_before_compact);
  ASSERT_EQ(edit.ArenaSize(), 4U);
  EXPECT_EQ(edit.Root(), 3U);
  EXPECT_EQ(edit.Node(0).op, HighOp::kScan);
  EXPECT_EQ(edit.Node(1).op, HighOp::kFilter);
  EXPECT_EQ(edit.Node(1).origin, (LambOrigin{0, 4}));
  EXPECT_EQ(edit.Node(2).op, HighOp::kFilter);
  EXPECT_EQ(edit.Node(2).origin, (LambOrigin{0, 2}));
  EXPECT_EQ(edit.Node(3).op, HighOp::kSlice);
  EXPECT_EQ(edit.Cardinalities()[0].snapshot_source, HighRows{0});
  EXPECT_EQ(edit.Cardinalities()[2].snapshot_source, HighRows{0});

  const HighProgram prog = std::move(edit).Finish();
  ASSERT_SUCCESS(prog.GetStatus());
  EXPECT_TRUE(prog.Instructions()[2].predicate_enforced);

  // Out-of-order producer (NodeId 3 -> NodeId 1 -> NodeId 2) updates
  // Cardinalities() in topological order without prior Compact().
  HighProgram::Tail ooo(3);
  ooo[0] = ImportHigh(Input("t")).Instructions().front();
  ooo[1].op = HighOp::kSlice;
  ooo[1].schema = schema;
  ooo[1].inputs = {{0, {}, {}}};
  ooo[1].attrs = LambSlice{2, 0};
  ooo[2].op = HighOp::kSlice;
  ooo[2].schema = schema;
  ooo[2].inputs = {{1, {}, {}}};
  ooo[2].attrs = LambSlice{10, 0};
  LambEditor ooo_edit(std::move(ooo));
  ASSERT_EQ(ooo_edit.Cardinalities()[2].rows, 2U);
  LambOp single;
  single.op = HighOp::kValues;
  single.schema = schema;
  single.attrs = std::make_shared<const std::vector<Row>>(std::vector<Row>{
      Row({Value(int64_t{1}), Value(int64_t{2}), Value(int64_t{3})})});
  ASSIGN_OR_ASSERT_FAIL(LambEditor::NodeId, sid,
                        ooo_edit.Insert(std::move(single)));
  ASSERT_SUCCESS(ooo_edit.ReplaceOperand({1, 0}, sid));
  EXPECT_EQ(ooo_edit.Cardinalities()[1].rows, 1U);
  EXPECT_EQ(ooo_edit.Cardinalities()[2].rows, 1U);
  EXPECT_TRUE(ooo_edit.IsDemandStale(0));
  EXPECT_TRUE(ooo_edit.IsDemandStale(sid));

  // R3 also sees out-of-order NodeIds when Finish() runs before Compact().
  HighProgram::Tail r3_ooo(2);
  r3_ooo[0] = ImportHigh(Input("t")).Instructions().front();
  r3_ooo[1].op = HighOp::kFilter;
  r3_ooo[1].schema = schema;
  r3_ooo[1].inputs = {{0, {}, {}}};
  r3_ooo[1].predicate =
      BinaryExpressionExp(ColumnValueExp("t.k"), BinaryOperation::kEquals,
                          ConstantValueExp(Value(int64_t{1})));
  LambEditor r3_edit(std::move(r3_ooo));
  LambOp earlier;
  earlier.op = HighOp::kFilter;
  earlier.schema = schema;
  earlier.predicate = r3_edit.Node(1).predicate;
  ASSERT_TRUE(r3_edit.InsertOnEdge({1, 0}, std::move(earlier)).HasValue());
  const HighProgram r3_prog = std::move(r3_edit).Finish();
  ASSERT_SUCCESS(r3_prog.GetStatus());
  ASSERT_EQ(r3_prog.Instructions().size(), 3U);
  EXPECT_FALSE(r3_prog.Instructions()[1].predicate_enforced);
  EXPECT_TRUE(r3_prog.Instructions()[2].predicate_enforced);
}

TEST(HighProgramTest, R1EliminatesOnlyTrueIdentityMaps) {
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create("r1_idmap_" + RandomString()));
  const ScopeExit cleanup([&] { db->DeleteAll(); });
  auto ctx = db->BeginReadOnlyContext();
  const LambOp leaf = ImportHigh(Input("t")).Instructions().front();
  const Schema schema = leaf.schema;
  auto make_id_map = [&](size_t src) {
    LambOp m;
    m.op = HighOp::kMap;
    m.schema = schema;
    m.inputs = {{src, {}, {}}};
    m.columns = {NamedExpression("k", ColumnValueExp("t.k")),
                 NamedExpression("s", ColumnValueExp("t.s")),
                 NamedExpression("x", ColumnValueExp("t.x"))};
    return m;
  };

  // Root and chained mid-DAG identity maps are removed, letting R3 eliminate
  // a duplicate filter across them while preserving downstream planned_rows.
  {
    const HighProgram root_id({leaf, make_id_map(0)});
    ASSERT_SUCCESS(root_id.GetStatus());
    ASSERT_EQ(root_id.Instructions().size(), 1U);
    EXPECT_EQ(root_id.Instructions()[0].op, HighOp::kValues);
    EXPECT_NE(root_id.Explain().find("identity_map(removed=1)"),
              std::string::npos);
  }
  {
    const Expression pred =
        BinaryExpressionExp(ColumnValueExp("t.k"), BinaryOperation::kEquals,
                            ConstantValueExp(Value(int64_t{1})));
    LambOp f1;
    f1.op = HighOp::kFilter;
    f1.schema = schema;
    f1.inputs = {{0, {}, {}}};
    f1.predicate = pred;
    f1.planned_rows = 2;
    LambOp f2 = f1;
    f2.inputs = {{3, {}, {}}};
    f2.planned_rows = 2;
    HighQuery query{
        HighProgram({leaf, f1, make_id_map(1), make_id_map(2), f2}), {}, {}};
    ASSERT_SUCCESS(query.program.GetStatus());
    ASSERT_EQ(query.program.Instructions().size(), 3U);
    EXPECT_TRUE(query.program.Instructions()[2].predicate_enforced);
    EXPECT_EQ(query.program.Cardinality(2).rows, 2U);
    EXPECT_NE(query.program.Explain().find("identity_map(removed=2)"),
              std::string::npos);

    PipelineGraph graph;
    ASSERT_SUCCESS(PipelineLowering::LowerHigh(query, ctx, &graph));
    PipelineExecutor exec(&ctx, std::move(graph));
    DataChunk batch;
    size_t rows = 0;
    while (exec.NextBatch(&batch)) rows += batch.Size();
    ASSERT_SUCCESS(exec.GetStatus());
    EXPECT_EQ(rows, 2U);

    LambOp other_filter = f1;
    other_filter.inputs = {{2, {}, {}}};
    other_filter.predicate =
        BinaryExpressionExp(ColumnValueExp("t.s"), BinaryOperation::kEquals,
                            ConstantValueExp(Value(int64_t{2})));
    other_filter.planned_rows = 1;
    const HighProgram preserved({leaf, f1, make_id_map(1), other_filter});
    ASSERT_SUCCESS(preserved.GetStatus());
    ASSERT_EQ(preserved.Instructions().size(), 3U);
    EXPECT_EQ(preserved.Cardinality(2).rows, 1U);
  }

  // Non-identity variations must all be preserved.
  const auto kept = [&](LambOp m) {
    const HighProgram p({leaf, std::move(m)});
    EXPECT_TRUE(p.Valid()) << p.GetStatus().GetMessage();
    return p.Instructions().size() == 2U &&
           p.Instructions()[1].op == HighOp::kMap;
  };
  {
    auto m = make_id_map(0);
    m.columns[0].name = "renamed";
    EXPECT_TRUE(kept(std::move(m)));
  }
  {
    auto m = make_id_map(0);
    m.schema = schema.WithName("u");
    EXPECT_TRUE(kept(std::move(m)));
  }
  {
    auto m = make_id_map(0);
    std::swap(m.columns[0], m.columns[1]);
    EXPECT_TRUE(kept(std::move(m)));
  }
  {
    auto m = make_id_map(0);
    m.columns[1] = NamedExpression("s", ColumnValueExp("t.k"));
    EXPECT_TRUE(kept(std::move(m)));
  }
  {
    auto m = make_id_map(0);
    m.columns[0].expression =
        BinaryExpressionExp(ColumnValueExp("t.k"), BinaryOperation::kAdd,
                            ConstantValueExp(Value(int64_t{0})));
    EXPECT_TRUE(kept(std::move(m)));
  }
  {
    auto m = make_id_map(0);
    m.schema = Schema("t", {schema.GetColumn(0).WithNotNull(true),
                            schema.GetColumn(1), schema.GetColumn(2)});
    EXPECT_TRUE(kept(std::move(m)));
  }
  {
    auto m = make_id_map(0);
    Column ucol = schema.GetColumn(0);
    ucol.SetUnsigned(true);
    m.schema = Schema("t", {ucol, schema.GetColumn(1), schema.GetColumn(2)});
    EXPECT_TRUE(kept(std::move(m)));
  }
  {
    auto m = make_id_map(0);
    m.shared_cte = 7;
    EXPECT_TRUE(kept(std::move(m)));
  }
  {
    auto m = make_id_map(0);
    m.columns[0].star_modifiers = std::make_shared<StarModifiers>();
    EXPECT_TRUE(kept(std::move(m)));
  }
  {
    auto m = make_id_map(0);
    auto stage = std::make_shared<LambProjectionStage>();
    stage->masked_call = BinaryOperation::kAnd;
    m.attrs = LambStage{HighRows{0}, std::move(stage)};
    EXPECT_TRUE(kept(std::move(m)));
  }
  {
    Column ci("v", ValueType::kVarChar);
    ci.SetCollation(static_cast<uint8_t>(Collation::kCaseInsensitive));
    LambOp s_leaf;
    s_leaf.op = HighOp::kValues;
    s_leaf.schema = Schema("t", {Column("v", ValueType::kVarChar)});
    s_leaf.attrs = std::make_shared<const std::vector<Row>>();
    LambOp m;
    m.op = HighOp::kMap;
    m.schema = Schema("t", {ci});
    m.inputs = {{0, {}, {}}};
    m.columns = {NamedExpression("v", ColumnValueExp("t.v"))};
    const HighProgram p({s_leaf, m});
    ASSERT_SUCCESS(p.GetStatus());
    EXPECT_EQ(p.Instructions().size(), 2U);
  }
}

TEST(HighProgramTest, R4aFoldsProvenEmptyBranchesAndPreservesSemantics) {
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create("r4a_empty_" + RandomString()));
  const ScopeExit cleanup([&] { db->DeleteAll(); });
  auto ctx = db->BeginReadOnlyContext();
  const LambOp a_rows = ImportHigh(Input("a")).Instructions().front();
  const LambOp b_rows = ImportHigh(Input("b")).Instructions().front();
  const Schema a_sc = a_rows.schema;
  const Schema b_sc = b_rows.schema;
  const auto make_empty = [](const Schema& sc) {
    LambOp e;
    e.op = HighOp::kEmpty;
    e.schema = sc;
    return e;
  };
  const auto stmt = [](HighProgram::Tail code) {
    return LambEditor(std::move(code), {}, LambBinding::kStatement).Finish();
  };
  const auto run_rows = [&](HighProgram prog) {
    HighQuery query{std::move(prog), {}, {}};
    PipelineGraph graph;
    EXPECT_TRUE(PipelineLowering::LowerHigh(query, ctx, &graph).ok());
    PipelineExecutor exec(&ctx, std::move(graph));
    DataChunk batch;
    std::vector<Row> out;
    while (exec.NextBatch(&batch))
      for (size_t i = 0; i < batch.Size(); ++i) out.push_back(batch.RowAt(i));
    EXPECT_TRUE(exec.GetStatus().ok()) << exec.GetStatus().GetMessage();
    return out;
  };
  const auto is_single_empty = [](const HighProgram& p) {
    return p.Valid() && p.Instructions().size() == 1U &&
           p.Instructions()[0].op == HighOp::kEmpty;
  };
  const auto expect_not_folded = [](const HighProgram& p) {
    EXPECT_TRUE(p.Valid()) << p.GetStatus().GetMessage();
    EXPECT_FALSE(p.Instructions().empty());
    if (!p.Instructions().empty()) {
      EXPECT_NE(p.Instructions().back().op, HighOp::kEmpty);
    }
  };

  // kEmpty alone is idempotent.
  {
    const HighProgram p = stmt({make_empty(a_sc)});
    ASSERT_TRUE(is_single_empty(p));
    EXPECT_NE(p.Explain().find("LambIR revision=0 "), std::string::npos);
    EXPECT_EQ(p.Explain().find("empty_fold"), std::string::npos);
  }

  // Unary ops and grouped kReduce over proven-empty fold to kEmpty; kReusable
  // keeps logical operators for subsequent edits.
  {
    LambOp f;
    f.op = HighOp::kFilter;
    f.schema = a_sc;
    f.inputs = {{0, {}, {}}};
    f.predicate =
        BinaryExpressionExp(ColumnValueExp("a.k"), BinaryOperation::kEquals,
                            ConstantValueExp(Value(int64_t{1})));
    const HighProgram reusable = LambEditor({make_empty(a_sc), f}).Finish();
    ASSERT_SUCCESS(reusable.GetStatus());
    EXPECT_EQ(reusable.Instructions().size(), 2U);

    const HighProgram folded = stmt({make_empty(a_sc), f});
    EXPECT_TRUE(is_single_empty(folded));
    EXPECT_NE(folded.Explain().find("empty_fold(rewritten=1)"),
              std::string::npos);

    LambOp m;
    m.op = HighOp::kMap;
    m.schema = Schema("o", {Column("v", ValueType::kInt64)});
    m.inputs = {{0, {}, {}}};
    m.columns = {NamedExpression(
        "v", BinaryExpressionExp(ColumnValueExp("a.x"), BinaryOperation::kAdd,
                                 ConstantValueExp(Value(int64_t{1}))))};
    EXPECT_TRUE(is_single_empty(stmt({make_empty(a_sc), m})));

    LambOp ord;
    ord.op = HighOp::kOrder;
    ord.schema = a_sc;
    ord.inputs = {{0, {}, {}}};
    ord.attrs = LambOrdering{
        {{ColumnValueExp("a.k"), true, true, Collation::kNone}}, 0};
    EXPECT_TRUE(is_single_empty(stmt({make_empty(a_sc), ord})));

    LambOp dist;
    dist.op = HighOp::kDistinct;
    dist.schema = a_sc;
    dist.inputs = {{0, {}, {}}};
    dist.attrs = LambDistinct{};
    EXPECT_TRUE(is_single_empty(stmt({make_empty(a_sc), dist})));

    auto call = std::make_shared<WindowFunctionCallExpression>();
    call->function = "ROW_NUMBER";
    call->order_by.push_back({.expression = ColumnValueExp("a.x")});
    auto wspec = std::make_shared<LambWindow::Spec>();
    wspec->outputs.emplace_back("rn", call);
    LambOp win;
    win.op = HighOp::kWindow;
    win.schema = a_sc + Schema("w", {Column("rn", ValueType::kInt64)});
    win.inputs = {{0, {}, {}}};
    win.attrs = LambWindow{wspec, std::nullopt, false, false};
    EXPECT_TRUE(is_single_empty(stmt({make_empty(a_sc), win})));

    LambOp unnest;
    unnest.op = HighOp::kUnnest;
    unnest.schema = a_sc;
    unnest.inputs = {{0, {}, {}}};
    unnest.attrs = std::make_shared<const HighSource>();
    EXPECT_TRUE(is_single_empty(stmt({make_empty(a_sc), unnest})));

    auto gspec = std::make_shared<LambReduceSpec>();
    gspec->groups.emplace_back("k", ColumnValueExp("a.k"));
    gspec->outputs.emplace_back("c", std::make_shared<AggregateExpression>(
                                         AggregationType::kCount, nullptr));
    LambOp grouped;
    grouped.op = HighOp::kReduce;
    grouped.schema = Schema(
        "g", {Column("k", ValueType::kInt64), Column("c", ValueType::kInt64)});
    grouped.inputs = {{0, {}, {}}};
    grouped.attrs = std::shared_ptr<const LambReduceSpec>(std::move(gspec));
    EXPECT_TRUE(is_single_empty(stmt({make_empty(a_sc), grouped})));

    // LIMIT 0 over pure non-empty input and R3 contradiction fold to kEmpty.
    LambOp lim0;
    lim0.op = HighOp::kSlice;
    lim0.schema = a_sc;
    lim0.inputs = {{0, {}, {}}};
    lim0.attrs = LambSlice{0, 0};
    EXPECT_TRUE(is_single_empty(stmt({a_rows, lim0})));

    LambOp pos = f;
    pos.predicate =
        BinaryExpressionExp(ConstantValueExp(Value(int64_t{0})),
                            BinaryOperation::kLessThan, ColumnValueExp("a.k"));
    LambOp lt1 = f;
    lt1.inputs = {{1, {}, {}}};
    lt1.predicate =
        BinaryExpressionExp(ColumnValueExp("a.k"), BinaryOperation::kLessThan,
                            ConstantValueExp(Value(int64_t{1})));
    EXPECT_TRUE(is_single_empty(stmt({a_rows, pos, lt1})));

    // Ungrouped global aggregate over empty MUST NOT fold (returns 1 row).
    auto sspec = std::make_shared<LambReduceSpec>();
    sspec->outputs.emplace_back("c", std::make_shared<AggregateExpression>(
                                         AggregationType::kCount, nullptr));
    sspec->outputs.emplace_back(
        "s",
        AggregateExpressionExp(AggregationType::kSum, ColumnValueExp("a.x")));
    LambOp global;
    global.op = HighOp::kReduce;
    global.schema = Schema(
        "", {Column("c", ValueType::kInt64), Column("s", ValueType::kInt64)});
    global.inputs = {{1, {}, {}}};
    global.attrs = std::shared_ptr<const LambReduceSpec>(std::move(sspec));
    HighProgram gp = stmt({make_empty(a_sc), f, global});
    ASSERT_SUCCESS(gp.GetStatus());
    ASSERT_EQ(gp.Instructions().size(), 2U);
    EXPECT_EQ(gp.Instructions()[0].op, HighOp::kEmpty);
    EXPECT_EQ(gp.Instructions()[1].op, HighOp::kReduce);
    const auto rows = run_rows(std::move(gp));
    ASSERT_EQ(rows.size(), 1U);
    EXPECT_EQ(rows[0], Row({Value(int64_t{0}), Value()}));
  }

  // Join kinds across (empty, non-empty), (non-empty, empty), (empty, empty).
  for (const JoinKind kind :
       {JoinKind::kInner, JoinKind::kSemi, JoinKind::kAnti,
        JoinKind::kNullAwareAnti, JoinKind::kLeftOuter, JoinKind::kRightOuter,
        JoinKind::kFullOuter, JoinKind::kMark, JoinKind::kSingle}) {
    for (const bool le : {false, true}) {
      for (const bool re : {false, true}) {
        if (!le && !re) continue;
        SCOPED_TRACE(static_cast<int>(kind) * 10 + (le ? 2 : 0) + (re ? 1 : 0));
        auto hj = std::make_shared<HighJoin>();
        hj->kind = kind;
        hj->left_keys = {ColumnName("a", "k")};
        hj->right_keys = {ColumnName("b", "k")};
        LambOp join;
        join.op = HighOp::kJoin;
        join.inputs = {{0, {}, {}}, {1, {}, {}}};
        if (hj->OutputsLeftOnly()) {
          join.schema = a_sc;
        } else if (kind == JoinKind::kMark) {
          Column mk("__mark", ValueType::kInt64);
          mk.SetBool(true);
          join.schema = a_sc + Schema("", {mk});
        } else {
          join.schema = a_sc + b_sc;
        }
        join.attrs = std::shared_ptr<const HighJoin>(std::move(hj));

        HighProgram p = stmt({le ? make_empty(a_sc) : a_rows,
                              re ? make_empty(b_sc) : b_rows, join});
        const bool expect_empty =
            (kind == JoinKind::kInner || kind == JoinKind::kSemi) ? (le || re)
            : kind == JoinKind::kRightOuter                       ? re
            : kind == JoinKind::kFullOuter                        ? (le && re)
                                                                  : le;
        ASSERT_SUCCESS(p.GetStatus());
        EXPECT_EQ(is_single_empty(p), expect_empty);
        if (kind != JoinKind::kMark && kind != JoinKind::kSingle) {
          const auto rows = run_rows(std::move(p));
          EXPECT_EQ(rows.size(), expect_empty ? 0U : 3U);
          if (!expect_empty && (kind == JoinKind::kLeftOuter ||
                                (kind == JoinKind::kFullOuter && re))) {
            EXPECT_TRUE(rows[0][3].IsNull() && rows[0][4].IsNull() &&
                        rows[0][5].IsNull());
          }
          if (!expect_empty && (kind == JoinKind::kRightOuter ||
                                (kind == JoinKind::kFullOuter && le))) {
            EXPECT_TRUE(rows[0][0].IsNull() && rows[0][1].IsNull() &&
                        rows[0][2].IsNull());
          }
        }
      }
    }
  }

  // Set operations across empty/non-empty combinations.
  for (const SetOperationKind op :
       {SetOperationKind::kUnion, SetOperationKind::kUnionAll,
        SetOperationKind::kIntersect, SetOperationKind::kIntersectAll,
        SetOperationKind::kExcept, SetOperationKind::kExceptAll}) {
    for (const bool le : {false, true}) {
      for (const bool re : {false, true}) {
        if (!le && !re) continue;
        LambOp set;
        set.op = HighOp::kSet;
        set.schema = a_sc;
        set.attrs = LambSet{{}, op};
        set.inputs = {{0, {}, {}}, {1, {}, {}}};
        const HighProgram p = stmt({le ? make_empty(a_sc) : a_rows,
                                    re ? make_empty(a_sc) : a_rows, set});
        const bool expect_empty = (op == SetOperationKind::kUnion ||
                                   op == SetOperationKind::kUnionAll)
                                      ? (le && re)
                                  : (op == SetOperationKind::kIntersect ||
                                     op == SetOperationKind::kIntersectAll)
                                      ? (le || re)
                                      : le;
        ASSERT_SUCCESS(p.GetStatus());
        EXPECT_EQ(is_single_empty(p), expect_empty);
      }
    }
  }

  // G4 and soundness guards: never drop error-bearing, volatile, lock_rows,
  // ParameterSlot, shared_cte, kDelta, or unbound-subquery subtrees, and never
  // fold on stats-estimated planned_rows == 0 without a proven upper_bound.
  {
    const Expression div0 =
        BinaryExpressionExp(ColumnValueExp("a.x"), BinaryOperation::kDivide,
                            ConstantValueExp(Value(int64_t{0})));
    LambOp err_map;
    err_map.op = HighOp::kMap;
    err_map.schema = b_sc;
    err_map.inputs = {{0, {}, {}}};
    err_map.columns = {NamedExpression("k", ColumnValueExp("a.k")),
                       NamedExpression("s", ColumnValueExp("a.s")),
                       NamedExpression("x", div0)};

    LambOp lim0;
    lim0.op = HighOp::kSlice;
    lim0.schema = b_sc;
    lim0.inputs = {{1, {}, {}}};
    lim0.attrs = LambSlice{0, 0};
    expect_not_folded(stmt({a_rows, err_map, lim0}));

    LambOp after_lim0;
    after_lim0.op = HighOp::kFilter;
    after_lim0.schema = b_sc;
    after_lim0.inputs = {{2, {}, {}}};
    after_lim0.predicate = ConstantValueExp(Value(true));
    expect_not_folded(stmt({a_rows, err_map, lim0, after_lim0}));

    auto hj = std::make_shared<HighJoin>();
    hj->kind = JoinKind::kInner;
    hj->left_keys = {ColumnName("a", "k")};
    hj->right_keys = {ColumnName("b", "k")};
    LambOp join;
    join.op = HighOp::kJoin;
    join.schema = a_sc + b_sc;
    join.attrs = std::shared_ptr<const HighJoin>(std::move(hj));
    join.inputs = {{2, {}, {}}, {1, {}, {}}};
    expect_not_folded(stmt({a_rows, err_map, make_empty(a_sc), join}));

    // Symmetric: error-bearing non-empty left/probe with empty right/build.
    auto hj_rev = std::make_shared<HighJoin>();
    hj_rev->kind = JoinKind::kInner;
    hj_rev->left_keys = {ColumnName("b", "k")};
    hj_rev->right_keys = {ColumnName("a", "k")};
    LambOp join_rev;
    join_rev.op = HighOp::kJoin;
    join_rev.schema = b_sc + a_sc;
    join_rev.attrs = std::shared_ptr<const HighJoin>(std::move(hj_rev));
    join_rev.inputs = {{1, {}, {}}, {2, {}, {}}};
    expect_not_folded(stmt({a_rows, err_map, make_empty(a_sc), join_rev}));

    LambOp inter;
    inter.op = HighOp::kSet;
    inter.schema = b_sc;
    inter.attrs = LambSet{{}, SetOperationKind::kIntersect};
    inter.inputs = {{2, {}, {}}, {1, {}, {}}};
    expect_not_folded(stmt({a_rows, err_map, make_empty(b_sc), inter}));

    LambOp vol_map = err_map;
    vol_map.columns[2] = NamedExpression("x", FunctionCallExp("rand", {}));
    expect_not_folded(stmt({a_rows, vol_map, lim0}));

    LambOp top_err;
    top_err.op = HighOp::kTopN;
    top_err.schema = a_sc;
    top_err.inputs = {{0, {}, {}}};
    top_err.attrs =
        LambTopN{{{div0, true, true, Collation::kNone}}, 0, 0, false};
    expect_not_folded(stmt({a_rows, top_err}));

    LambOp param_filter;
    param_filter.op = HighOp::kFilter;
    param_filter.schema = a_sc;
    param_filter.inputs = {{0, {}, {}}};
    param_filter.predicate = BinaryExpressionExp(
        ColumnValueExp("a.k"), BinaryOperation::kEquals,
        std::make_shared<ParameterSlot>(0, Value(int64_t{1})));
    LambOp lim0_a = lim0;
    lim0_a.schema = a_sc;
    expect_not_folded(stmt({a_rows, param_filter, lim0_a}));

    LambOp shared = a_rows;
    shared.shared_cte = 3;
    lim0_a.inputs = {{0, {}, {}}};
    expect_not_folded(stmt({shared, lim0_a}));

    LambOp delta;
    delta.op = HighOp::kDelta;
    delta.label = "rec";
    delta.schema = a_sc;
    expect_not_folded(stmt({delta, lim0_a}));

    LambOp subq_map;
    subq_map.op = HighOp::kMap;
    subq_map.schema = Schema("", {Column("v", ValueType::kInt64)});
    subq_map.inputs = {{0, {}, {}}};
    subq_map.columns = {NamedExpression(
        "v", QueryExpressionExp(std::make_shared<SelectStatement>()))};
    expect_not_folded(stmt({make_empty(a_sc), subq_map}));

    const Table table(a_sc, 1);
    auto locked = std::make_shared<HighScan>();
    locked->table = &table;
    locked->schema = a_sc;
    locked->lock_rows = true;
    LambOp lock_scan;
    lock_scan.op = HighOp::kScan;
    lock_scan.schema = a_sc;
    lock_scan.attrs = std::shared_ptr<const HighScan>(std::move(locked));
    expect_not_folded(stmt({lock_scan, lim0_a}));

    auto plain = std::make_shared<HighScan>();
    plain->table = &table;
    plain->schema = a_sc;
    LambOp est_zero_scan;
    est_zero_scan.op = HighOp::kScan;
    est_zero_scan.schema = a_sc;
    est_zero_scan.planned_rows = 0;
    est_zero_scan.attrs = std::shared_ptr<const HighScan>(std::move(plain));
    expect_not_folded(stmt({est_zero_scan}));
    EXPECT_TRUE(is_single_empty(stmt({est_zero_scan, lim0_a})));
  }
}

TEST(HighProgramTest, ReduceWorkingSetMatchesBoundedScalarAggregate) {
  const Schema in_sc(
      "t", {Column("v", ValueType::kInt64), Column("s", ValueType::kVarChar)});
  LambOp values;
  values.op = HighOp::kValues;
  values.schema = in_sc;
  values.attrs = std::make_shared<const std::vector<Row>>(
      std::vector<Row>{Row({Value(int64_t{1}), Value("a")}),
                       Row({Value(int64_t{2}), Value("b")})});

  const auto working_set = [&](Expression agg_expr, ValueType out_type) {
    auto spec = std::make_shared<LambReduceSpec>();
    spec->outputs.emplace_back("out", std::move(agg_expr));
    LambOp reduce;
    reduce.op = HighOp::kReduce;
    reduce.schema = Schema("g", {Column("out", out_type)});
    reduce.inputs = {{0, {}, {}}};
    reduce.attrs = std::move(spec);
    const HighProgram prog({values, reduce});
    EXPECT_TRUE(prog.GetStatus().ok()) << prog.GetStatus().GetMessage();
    return prog.Instructions().back().working_set_bytes;
  };

  EXPECT_EQ(working_set(AggregateExpressionExp(AggregationType::kCount,
                                               ColumnValueExp("*")),
                        ValueType::kInt64),
            0U);
  EXPECT_EQ(working_set(AggregateExpressionExp(AggregationType::kSum,
                                               ColumnValueExp("t.v")),
                        ValueType::kInt64),
            0U);
  EXPECT_EQ(working_set(AggregateExpressionExp(AggregationType::kAnyValue,
                                               ColumnValueExp("t.v")),
                        ValueType::kInt64),
            0U);

  constexpr size_t kMinFloor = size_t{4} << 20;
  EXPECT_GE(working_set(std::make_shared<AggregateExpression>(
                            AggregationType::kCount, ColumnValueExp("t.v"),
                            /*distinct=*/true),
                        ValueType::kInt64),
            kMinFloor);
  EXPECT_GE(working_set(AggregateExpressionExp(AggregationType::kArrayAgg,
                                               ColumnValueExp("t.v")),
                        ValueType::kArray),
            kMinFloor);
  EXPECT_GE(working_set(AggregateExpressionExp(AggregationType::kStringAgg,
                                               ColumnValueExp("t.s")),
                        ValueType::kVarChar),
            kMinFloor);
}

TEST(HighProgramTest, ReduceWorkingSetBoundsSmallGroupsNotInputRows) {
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create("reduce_ws_" + RandomString()));
  const ScopeExit cleanup([&] { db->DeleteAll(); });
  const Schema sc(
      "t", {Column("k", ValueType::kInt64), Column("v1", ValueType::kInt64),
            Column("v2", ValueType::kInt64), Column("v3", ValueType::kInt64),
            Column("v4", ValueType::kInt64), Column("v5", ValueType::kInt64),
            Column("v6", ValueType::kInt64)});
  {
    auto w = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->CreateTable(w, sc));
    ASSERT_SUCCESS(w.PreCommit());
  }
  auto ro = db->BeginReadOnlyContext();
  ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->GetTable(ro, "t"));
  auto hs = std::make_shared<HighScan>();
  hs->table = &tbl;
  hs->schema = sc;
  hs->stats_rows = 10000000;
  hs->stats_measured = true;
  hs->generation = tbl.LayoutGeneration();
  LambOp scan;
  scan.op = HighOp::kScan;
  scan.schema = sc;
  scan.planned_rows = 10000000;
  scan.access_rows = 10000000;
  scan.attrs = std::shared_ptr<const HighScan>(std::move(hs));

  auto rspec = std::make_shared<LambReduceSpec>();
  rspec->groups.emplace_back("k", ColumnValueExp("t.k"));
  rspec->group_domain = 100;
  rspec->outputs.emplace_back(
      "s",
      AggregateExpressionExp(AggregationType::kSum, ColumnValueExp("t.v1")));
  LambOp reduce;
  reduce.op = HighOp::kReduce;
  reduce.schema = Schema(
      "g", {Column("k", ValueType::kInt64), Column("s", ValueType::kInt64)});
  reduce.planned_rows = 100;
  reduce.inputs = {{0, {}, {}}};
  reduce.attrs = std::shared_ptr<const LambReduceSpec>(std::move(rspec));

  const HighProgram prog({scan, reduce});
  ASSERT_SUCCESS(prog.GetStatus());
  // Previously 10M * 7 * 24 = 1.68 GiB; now bounded by groups_upper and
  // dop * kPerWorkerFloor.
  const size_t dop = std::max<size_t>(1, ParallelWorkerCount(10000000 / 4096));
  EXPECT_LE(prog.Instructions().back().working_set_bytes,
            std::max(size_t{4} << 20, dop * (size_t{2} << 20)));
  EXPECT_GE(prog.Instructions().back().working_set_bytes, size_t{4} << 20);
  ASSERT_SUCCESS(ro.Abort());
}

TEST(HighProgramTest, DistinctReduceWorkingSetUsesDistinctColumnAndNdv) {
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create("distinct_ws_" + RandomString()));
  const ScopeExit cleanup([&] { db->DeleteAll(); });
  const Schema sc(
      "t", {Column("q", ValueType::kInt64), Column("p", ValueType::kDouble),
            Column("c", ValueType::kDouble), Column("w", ValueType::kDouble)});
  {
    auto tx = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->CreateTable(tx, sc));
    ASSERT_SUCCESS(tx.PreCommit());
  }
  auto ro = db->BeginReadOnlyContext();
  ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->GetTable(ro, "t"));

  auto hs = std::make_shared<HighScan>();
  hs->table = &tbl;
  hs->schema = sc;
  hs->stats_rows = 300000;
  hs->stats_measured = true;
  hs->generation = tbl.LayoutGeneration();
  hs->column_ndv = {100, 10000, 5000, 5000};
  LambOp scan;
  scan.op = HighOp::kScan;
  scan.schema = sc;
  scan.planned_rows = 300000;
  scan.access_rows = 300000;
  scan.attrs = std::shared_ptr<const HighScan>(std::move(hs));

  LambOp filter;
  filter.op = HighOp::kFilter;
  filter.schema = sc;
  filter.planned_rows = 75000;
  filter.access_rows = 300000;
  filter.inputs = {{0, {}, {}}};
  filter.predicate =
      BinaryExpressionExp(ColumnValueExp("t.q"), BinaryOperation::kLessThan,
                          ConstantValueExp(Value(int64_t{10})));

  auto make_reduce = [&](Expression agg_expr, ValueType out_type,
                         size_t filter_rows) {
    LambOp f = filter;
    f.planned_rows = filter_rows;
    auto rspec = std::make_shared<LambReduceSpec>();
    rspec->outputs.emplace_back("out", std::move(agg_expr));
    LambOp reduce;
    reduce.op = HighOp::kReduce;
    reduce.schema = Schema("g", {Column("out", out_type)});
    reduce.planned_rows = 1;
    reduce.inputs = {{1, {}, {}}};
    reduce.attrs = std::shared_ptr<const LambReduceSpec>(std::move(rspec));
    const HighProgram prog({scan, f, reduce});
    EXPECT_TRUE(prog.GetStatus().ok()) << prog.GetStatus().GetMessage();
    return prog.Instructions().back().working_set_bytes;
  };

  const ScopedEnvVar one_t("TINYLAMB_MAX_THREADS", "1");
  const size_t ws_distinct =
      make_reduce(std::make_shared<AggregateExpression>(AggregationType::kCount,
                                                        ColumnValueExp("t.p"),
                                                        /*distinct=*/true),
                  ValueType::kInt64, 75000);
  const size_t ws_array = make_reduce(
      AggregateExpressionExp(AggregationType::kArrayAgg, ColumnValueExp("t.p")),
      ValueType::kArray, 75000);
  // Bounded by column_ndv (10k * 32 * 4 = 1.28 MB) -> 4 MiB floor instead of
  // 75k * 4 cols * 128 * 4 (~115 MB) charged for full-row collection aggs.
  EXPECT_EQ(ws_distinct, size_t{4} << 20);
  EXPECT_GT(ws_array, size_t{64} << 20);

  // Even for an expression without direct column NDV, DISTINCT only scales by
  // its own input rows and single entry width, not access/2 * all cols.
  const size_t ws_expr = make_reduce(
      std::make_shared<AggregateExpression>(
          AggregationType::kCount,
          BinaryExpressionExp(ColumnValueExp("t.p"), BinaryOperation::kAdd,
                              ConstantValueExp(Value(1.0))),
          /*distinct=*/true),
      ValueType::kInt64, 1);
  EXPECT_EQ(ws_expr, size_t{4} << 20);
  ASSERT_SUCCESS(ro.Abort());
}

TEST(HighProgramTest, PackedDecimalInputTransitionsAcrossJitStages) {
  if (!StageEvalEnabled() || !JitInt64Kernels::Available()) GTEST_SKIP();
  const ScopedEnvVar sync_jit("TINYLAMB_JIT_SYNC", "1");
  const ScopedEnvVar clear_disable("TINYLAMB_DISABLE_STAGE_JIT", nullptr);
  const ScopedEnvVar eager_jit("TINYLAMB_JIT_THRESHOLD_ROWS", "1");

  const Schema schema("t", {Column("x", ValueType::kNumeric)});
  Column decl_x("x", ValueType::kNumeric);
  decl_x.SetDeclaredNumericKind(DeclaredNumericKind::kNumeric);
  decl_x.SetNumericParameters(10, 2);
  const Schema declared_schema("t", {decl_x});

  auto make_chunk = [&](const std::vector<Value>& vals) {
    DataChunk c(schema, vals.size());
    for (const Value& v : vals) c.Append(Row({v}));
    return c;
  };
  ASSIGN_OR_ASSERT_FAIL(Numeric128, wide_pos,
                        Numeric128::Parse("12345678901234567890.1234", 38, 4));
  ASSIGN_OR_ASSERT_FAIL(Numeric128, wide_neg,
                        Numeric128::Parse("-12345678901234567890.0001", 38, 4));
  ASSIGN_OR_ASSERT_FAIL(Numeric128, hi_pos,
                        Numeric128::Parse("1.000000000005", 38, 12));
  ASSIGN_OR_ASSERT_FAIL(Numeric128, hi_neg,
                        Numeric128::Parse("-3.000000000001", 38, 12));

  // kDec64(s=2, 64 rows for dense SIMD) -> kDec64(s=4, 64 rows) ->
  // kDec128(s=4) -> kNone(boxed, mixed/s=12) -> kNone(all-NULL) ->
  // kDec64(s=2, selected).
  auto repeat16 = [](std::initializer_list<Value> pat) {
    std::vector<Value> out;
    out.reserve(pat.size() * 16);
    for (int i = 0; i < 16; ++i) out.insert(out.end(), pat.begin(), pat.end());
    return out;
  };
  std::vector<DataChunk> chunks;
  chunks.push_back(
      make_chunk(repeat16({Value::Numeric(Decimal64ToNumeric(125, 2)), Value{},
                           Value::Numeric(Decimal64ToNumeric(-250, 2)),
                           Value::Numeric(Decimal64ToNumeric(1000, 2))})));
  chunks.push_back(make_chunk(
      repeat16({Value::Numeric(Decimal64ToNumeric(12500, 4)),
                Value::Numeric(Decimal64ToNumeric(30005, 4)), Value{},
                Value::Numeric(Decimal64ToNumeric(-5000, 4))})));
  chunks.push_back(
      make_chunk({Value::Numeric(wide_pos), Value{}, Value::Numeric(wide_neg),
                  Value::Numeric(Decimal64ToNumeric(50000, 4))}));
  chunks.push_back(make_chunk({Value::Numeric(hi_pos),
                               Value::Numeric(Decimal64ToNumeric(250, 2)),
                               Value{}, Value::Numeric(hi_neg)}));
  chunks.push_back(make_chunk({Value{}, Value{}, Value{}}));
  chunks.push_back(
      make_chunk({Value::Numeric(Decimal64ToNumeric(125, 2)), Value{},
                  Value::Numeric(Decimal64ToNumeric(-250, 2)),
                  Value::Numeric(Decimal64ToNumeric(1000, 2))}));
  chunks.back().SetSelection(std::array<uint32_t, 3>{3, 1, 0});

  ASSERT_EQ(chunks[0].ColumnAt(0).GetDecimalLayout(), DecimalLayout::kDec64);
  ASSERT_EQ(chunks[0].ColumnAt(0).DecimalScale(), 2U);
  ASSERT_EQ(chunks[1].ColumnAt(0).GetDecimalLayout(), DecimalLayout::kDec64);
  ASSERT_EQ(chunks[1].ColumnAt(0).DecimalScale(), 4U);
  ASSERT_EQ(chunks[2].ColumnAt(0).GetDecimalLayout(), DecimalLayout::kDec128);
  ASSERT_EQ(chunks[2].ColumnAt(0).DecimalScale(), 4U);
  ASSERT_EQ(chunks[3].ColumnAt(0).GetDecimalLayout(), DecimalLayout::kNone);
  ASSERT_EQ(chunks[3].ColumnAt(0).NestedData().size(), 4U);
  ASSERT_EQ(chunks[4].ColumnAt(0).GetDecimalLayout(), DecimalLayout::kNone);
  ASSERT_TRUE(chunks[4].ColumnAt(0).NestedData().empty());
  ASSERT_EQ(chunks[5].ColumnAt(0).GetDecimalLayout(), DecimalLayout::kDec64);

  auto expect_exact = [](const Value& actual, const Value& expected) {
    ASSERT_EQ(actual.type, expected.type);
    EXPECT_EQ(actual, expected);
    if (expected.type == ValueType::kNumeric) {
      EXPECT_EQ(actual.AsNumeric().RawHi(), expected.AsNumeric().RawHi());
      EXPECT_EQ(actual.AsNumeric().RawLo(), expected.AsNumeric().RawLo());
      EXPECT_EQ(actual.AsNumeric().Scale(), expected.AsNumeric().Scale());
    }
  };

  const auto x = ColumnValueExp("t.x");
  const auto pred = BinaryExpressionExp(
      x, BinaryOperation::kGreaterThan,
      ConstantValueExp(Value::Numeric(Decimal64ToNumeric(100, 2))));
  const auto p1 = BinaryExpressionExp(x, BinaryOperation::kAdd, x);
  const auto p2 = BinaryExpressionExp(
      x, BinaryOperation::kSubtract,
      ConstantValueExp(Value::Numeric(Decimal64ToNumeric(50, 2))));

  auto expected_selected = [&](const DataChunk& c) {
    std::vector<uint32_t> out;
    for (size_t i = 0; i < c.Size(); ++i) {
      auto v = pred->TryEvaluate(c.RowAt(i), schema);
      EXPECT_SUCCESS(v.GetStatus());
      if (v.HasValue() && !v.Value().IsNull() && v.Value().Truthy())
        out.push_back(static_cast<uint32_t>(i));
    }
    return out;
  };

  // 1. SelectStageRows (+ R4b cache-hit lookup across packed layouts).
  {
    LambLiteralFrame flits;
    auto fstage = LambFilterStage::Match(pred, schema, &flits);
    ASSERT_TRUE(fstage && fstage->predicate);
    LambProjectionStage::Bound fbound{*fstage->predicate, std::move(flits),
                                      std::nullopt};
    LambSelectionKernel binding;
    PipelineContext ctx(nullptr, QueryMemoryGrant{});
    for (size_t ci = 0; ci < chunks.size(); ++ci) {
      SCOPED_TRACE(ci);
      std::vector<uint32_t> rows;
      ASSIGN_OR_ASSERT_FAIL(bool, used_jit,
                            TestSelectStageRows(&ctx, chunks[ci], schema,
                                                fbound, binding, 1, rows));
      EXPECT_TRUE(used_jit);
      EXPECT_EQ(rows, expected_selected(chunks[ci]));
    }
    EXPECT_EQ(ctx.lamb_select_jit_batches.load(), chunks.size());

    LambSelectionKernel cold_binding;
    for (size_t ci : {size_t{0}, size_t{2}, size_t{4}}) {
      SCOPED_TRACE(ci);
      std::vector<uint32_t> rows;
      ASSIGN_OR_ASSERT_FAIL(
          bool, used_jit,
          TestSelectStageRows(&ctx, chunks[ci], schema, fbound, cold_binding,
                              100000, rows));
      EXPECT_TRUE(used_jit);
      EXPECT_EQ(rows, expected_selected(chunks[ci]));
    }
  }

  // 2. Direct Bound::Evaluate (both without and with shared decimal_kernels).
  for (bool with_cache : {false, true}) {
    SCOPED_TRACE(with_cache);
    LambLiteralFrame lits;
    auto item = LambProjectionStage::Match(0, p1, schema, &lits);
    ASSERT_TRUE(item);
    LambProjectionStage::Bound bound{*item, std::move(lits), std::nullopt};
    if (with_cache) {
      std::vector<LambScalar::DecimalInput> dec;
      ASSERT_TRUE(AppendDeclaredStageDecimals(declared_schema, *item, dec));
      const std::span<const LambScalar::DecimalInput> frame(dec);
      bound.kernel = JitInt64Kernels::CompileStage(
          item->program, nullptr, LambScalar::DecimalInputs(&frame, 1));
      bound.kernel_decimals = std::move(dec);
      bound.decimal_kernels = std::make_shared<LambDecimalKernelCache>();
    } else {
      bound.kernel = JitInt64Kernels::CompileStage(item->program);
    }
    ASSERT_TRUE(bound.kernel);
    for (size_t ci = 0; ci < chunks.size(); ++ci) {
      SCOPED_TRACE(ci);
      bool attempted = false;
      ASSIGN_OR_ASSERT_FAIL(
          ColumnVector, out,
          TestEvalBound(bound, chunks[ci], schema, &attempted));
      EXPECT_TRUE(attempted);
      ASSERT_EQ(out.Size(), chunks[ci].Size());
      for (size_t r = 0; r < chunks[ci].Size(); ++r) {
        ASSIGN_OR_ASSERT_FAIL(Value, ast,
                              p1->TryEvaluate(chunks[ci].RowAt(r), schema));
        expect_exact(out.ValueAt(r), ast);
      }
    }
  }

  // 3. Single-output and wide multi-output ProjectOp (declared NUMERIC(10, 2)).
  {
    ProjectOp single({{"y", p1}}, declared_schema);
    ProjectOp wide({{"y", p1}, {"z", p2}}, declared_schema);
    PipelineContext sctx(nullptr, QueryMemoryGrant{});
    PipelineContext wctx(nullptr, QueryMemoryGrant{});
    ASSERT_SUCCESS(single.Open(&sctx));
    ASSERT_SUCCESS(wide.Open(&wctx));
    for (size_t ci = 0; ci < chunks.size(); ++ci) {
      SCOPED_TRACE(ci);
      DataChunk sout, wout;
      bool exhausted = false;
      ASSERT_SUCCESS(
          TestProcessChunk(single, &sctx, chunks[ci], &sout, &exhausted));
      ASSERT_SUCCESS(
          TestProcessChunk(wide, &wctx, chunks[ci], &wout, &exhausted));
      ASSERT_EQ(sout.Size(), chunks[ci].Size());
      ASSERT_EQ(wout.Size(), chunks[ci].Size());
      for (size_t r = 0; r < chunks[ci].Size(); ++r) {
        ASSIGN_OR_ASSERT_FAIL(Value, e1,
                              p1->TryEvaluate(chunks[ci].RowAt(r), schema));
        ASSIGN_OR_ASSERT_FAIL(Value, e2,
                              p2->TryEvaluate(chunks[ci].RowAt(r), schema));
        expect_exact(sout.ColumnAt(0).ValueAt(r), e1);
        expect_exact(wout.ColumnAt(0).ValueAt(r), e1);
        expect_exact(wout.ColumnAt(1).ValueAt(r), e2);
      }
    }
    EXPECT_EQ(wctx.lamb_project_jit_batches.load(), chunks.size());
  }

  // 4. Fused ProjectOp::TryRunFusedStage (+ R4b lookup across transitions).
  {
    const auto fstage = LambFilterStage::Match(pred, schema);
    const auto pitem = LambProjectionStage::Match(0, p1, schema);
    ASSERT_TRUE(fstage && fstage->predicate && pitem);
    constexpr LambOrigin kOrigin{19, 4};
    auto pstage = std::make_shared<LambProjectionStage>();
    pstage->items = {*pitem};
    pstage->stage_program = pstage->BuildStageProgram(&*fstage->predicate);
    auto check_fused = [&](const char* limit, std::span<const size_t> order) {
      const ScopedEnvVar env("TINYLAMB_JIT_THRESHOLD_ROWS", limit);
      FilterOp filter(pred, schema, fstage, FilterOp::Estimate{kOrigin, 4, 2});
      ProjectOp project({{"y", p1}}, schema, pstage);
      PipelineContext ctx(nullptr, QueryMemoryGrant{});
      for (size_t ci : order) {
        SCOPED_TRACE(ci);
        DataChunk out;
        ASSIGN_OR_ASSERT_FAIL(
            bool, ran,
            RunFusedStageChunk(project, &ctx, chunks[ci], filter, &out));
        ASSERT_TRUE(ran);
        const auto sel = expected_selected(chunks[ci]);
        ASSERT_EQ(out.Size(), sel.size());
        for (size_t i = 0; i < sel.size(); ++i) {
          ASSIGN_OR_ASSERT_FAIL(
              Value, e1, p1->TryEvaluate(chunks[ci].RowAt(sel[i]), schema));
          expect_exact(out.ColumnAt(0).ValueAt(i), e1);
        }
      }
      EXPECT_EQ(ctx.lamb_fused_jit_batches.load(), order.size());
    };
    const std::array<size_t, 6> all{0, 1, 2, 3, 4, 5};
    check_fused("1", all);
    const std::array<size_t, 4> r4b{0, 2, 3, 4};
    check_fused("100000", r4b);
  }

  // 5. BatchExpression promotion, transitions, and R4b lookup on kDec128.
  {
    BatchExpression expr(p2, schema, 0);
    size_t jit_batches = 0;
    for (size_t ci = 0; ci < chunks.size(); ++ci) {
      SCOPED_TRACE(ci);
      ASSIGN_OR_ASSERT_FAIL(
          ColumnVector, out,
          expr.Evaluate(chunks[ci], schema, 1, 1, jit_batches));
      ASSERT_EQ(out.Size(), chunks[ci].Size());
      for (size_t r = 0; r < chunks[ci].Size(); ++r) {
        ASSIGN_OR_ASSERT_FAIL(Value, e2,
                              p2->TryEvaluate(chunks[ci].RowAt(r), schema));
        expect_exact(out.ValueAt(r), e2);
      }
    }
    EXPECT_EQ(jit_batches, chunks.size());

    BatchExpression cold(p2, schema, 0);
    size_t cold_jit = 0;
    ASSIGN_OR_ASSERT_FAIL(
        ColumnVector, cold_out,
        cold.Evaluate(chunks[2], schema, 100000, 100000, cold_jit));
    EXPECT_EQ(cold_jit, 1U);
    ASSERT_EQ(cold_out.Size(), chunks[2].Size());
    for (size_t r = 0; r < chunks[2].Size(); ++r) {
      ASSIGN_OR_ASSERT_FAIL(Value, e2,
                            p2->TryEvaluate(chunks[2].RowAt(r), schema));
      expect_exact(cold_out.ValueAt(r), e2);
    }
  }

  // 6. OocGroupAggSink ChildStages (single child and 2-child merged DAG).
  for (size_t width : {size_t{1}, size_t{2}}) {
    SCOPED_TRACE(width);
    std::vector<Expression> aggs;
    std::vector<LambProjectionStage::Item> stages;
    std::vector<Column> out_cols;
    const std::array<Expression, 2> children{p1, p2};
    for (size_t i = 0; i < width; ++i) {
      auto item = LambProjectionStage::Match(i, children[i], declared_schema);
      ASSERT_TRUE(item);
      stages.push_back(*item);
      aggs.push_back(
          AggregateExpressionExp(AggregationType::kSum, children[i]));
      out_cols.emplace_back(i == 0 ? "s1" : "s2", ValueType::kNumeric);
    }
    const Schema out_schema("o", out_cols);
    auto run_agg = [&](bool disable_jit, size_t* attempts) -> Row {
      const ScopedEnvVar no_jit("TINYLAMB_DISABLE_STAGE_JIT",
                                disable_jit ? "1" : nullptr);
      auto grant = QueryMemoryCoordinator::Global().AcquireGrant(1 << 20, 0);
      EXPECT_SUCCESS(grant.GetStatus());
      PipelineContext ctx(nullptr, grant.MoveValue());
      OocGroupAggSink sink(declared_schema, {}, aggs, out_schema);
      sink.BindReduction({0}, {0}, nullptr, stages);
      EXPECT_SUCCESS(sink.Init(&ctx, 1));
      for (const DataChunk& c : chunks) {
        EXPECT_SUCCESS(TestConsumeChunk(sink, &ctx, 0, c));
      }
      EXPECT_SUCCESS(sink.Combine(&ctx));
      auto src = sink.Finalize(&ctx);
      EXPECT_SUCCESS(src.GetStatus());
      EXPECT_SUCCESS(src.Value()->Open(&ctx));
      DataChunk res;
      auto got = TestNextChunk(*src.Value(), &ctx, &res, 16);
      EXPECT_SUCCESS(got.GetStatus());
      EXPECT_TRUE(got.Value());
      EXPECT_EQ(res.Size(), 1U);
      *attempts = ctx.lamb_agg_jit_attempts.load();
      return res.RowAt(0);
    };
    size_t jit_attempts = 0, ref_attempts = 0;
    const Row jit_row = run_agg(false, &jit_attempts);
    const Row ref_row = run_agg(true, &ref_attempts);
    EXPECT_EQ(jit_attempts, width * chunks.size());
    EXPECT_EQ(ref_attempts, 0U);
    ASSERT_EQ(jit_row.Count(), width);
    for (size_t i = 0; i < width; ++i) expect_exact(jit_row[i], ref_row[i]);
  }

  for (size_t ci : {size_t{0}, size_t{1}, size_t{2}, size_t{4}, size_t{5}}) {
    EXPECT_TRUE(chunks[ci].ColumnAt(0).NestedData().empty()) << ci;
  }
}

TEST(HighProgramTest, B3MergeLiteralCseEqGroupAndRebindGuard) {
  if (!StageEvalEnabled()) GTEST_SKIP();
  using Op = BinaryOperation;
  using Kind = LambScalar::Kind;
  const Schema schema(
      "t", {Column("x", ValueType::kInt64), Column("y", ValueType::kInt64)});
  auto bind_expr = [&](size_t slot, const Expression& expr) {
    LambProjectionStage::Bound b{};
    auto item = LambProjectionStage::Match(slot, expr, schema, &b.literals);
    EXPECT_TRUE(item);
    if (item) b.stage = std::move(*item);
    return b;
  };

  // Synthetic truthiness check `x != 0` emits static kImm with 0 frame slots.
  {
    LambLiteralFrame f;
    auto cond = LambFilterStage::Match(ColumnValueExp("t.x"), schema, &f);
    ASSERT_TRUE(cond && cond->predicate);
    EXPECT_EQ(cond->predicate->program.num_frame_slots, 0U);
    EXPECT_TRUE(f.words.empty());
    EXPECT_EQ(std::ranges::count(cond->predicate->program.code, Kind::kImm,
                                 &LambScalar::Inst::kind),
              1);
  }

  // `1 - x` and `(1 - x) * y` merge into 1 kFrameSlot and 1 kSubtract.
  {
    auto seven_minus_x = [&] {
      return BinaryExpressionExp(ConstantValueExp(Value(int64_t{7})),
                                 Op::kSubtract, ColumnValueExp("t.x"));
    };
    auto a = bind_expr(0, seven_minus_x());
    auto b = bind_expr(1, BinaryExpressionExp(seven_minus_x(), Op::kMultiply,
                                              ColumnValueExp("t.y")));
    const LambProjectionStage::Bound* items[] = {&a, &b};
    auto dag = LambProjectionStage::Merge(items);
    ASSERT_TRUE(dag);
    EXPECT_EQ(dag->stage.program.num_frame_slots, 1U);
    EXPECT_EQ(std::ranges::count(dag->stage.program.code, Kind::kFrameSlot,
                                 &LambScalar::Inst::kind),
              1);
    EXPECT_EQ(std::ranges::count_if(dag->stage.program.code,
                                    [](const auto& inst) {
                                      return inst.kind == Kind::kBinary &&
                                             inst.op == Op::kSubtract;
                                    }),
              1);
  }

  // eq_group distinguishes distinct doubles, NaN payloads, Numeric128
  // scale (1.0 vs 1.00), and kVarChar vs kBytes (and shares exact matches),
  // while structural 0.0 / -0.0 are distinct kImm entries.
  auto count_slots = [&](const Value& v0, const Value& v1) {
    auto a = bind_expr(0, ConstantValueExp(v0));
    auto b = bind_expr(1, ConstantValueExp(v1));
    const LambProjectionStage::Bound* items[] = {&a, &b};
    auto dag = LambProjectionStage::Merge(items);
    EXPECT_TRUE(dag);
    return dag ? dag->stage.program.num_frame_slots : 0U;
  };
  EXPECT_EQ(count_slots(Value(3.5), Value(-3.5)), 2U);
  EXPECT_EQ(count_slots(Value(-3.5), Value(-3.5)), 1U);
  {
    auto a = bind_expr(0, ConstantValueExp(Value(0.0)));
    auto b = bind_expr(1, ConstantValueExp(Value(-0.0)));
    const LambProjectionStage::Bound* items[] = {&a, &b};
    auto dag = LambProjectionStage::Merge(items);
    ASSERT_TRUE(dag);
    EXPECT_EQ(dag->stage.program.imm_words.size(), 2U);
  }
  const double nan1 = std::bit_cast<double>(uint64_t{0x7ff8000000000001});
  const double nan2 = std::bit_cast<double>(uint64_t{0x7ff8000000000002});
  EXPECT_EQ(count_slots(Value(nan1), Value(nan2)), 2U);
  EXPECT_EQ(count_slots(Value(nan1), Value(nan1)), 1U);
  EXPECT_EQ(count_slots(Value::Numeric(Numeric128::FromRaw(0, 10, 1)),
                        Value::Numeric(Numeric128::FromRaw(0, 100, 2))),
            2U);
  EXPECT_EQ(count_slots(Value::Numeric(Numeric128::FromRaw(0, 10, 1)),
                        Value::Numeric(Numeric128::FromRaw(0, 10, 1))),
            1U);
  EXPECT_EQ(count_slots(Value(std::string("abc")), Value::Bytes("abc")), 2U);
  EXPECT_EQ(count_slots(Value(std::string("abc")), Value(std::string("abc"))),
            1U);

  // ProjectOp rebind guard: (1, 1, 2) -> (5, 5, 9) keeps the shared 5-inst
  // DAG; (1, 2, 2) and (1, 2, 1) both fall back to the single unshared 7-inst
  // DAG (max 2 versions per stage) and compute exact results.
  auto make_outputs = [](int64_t c0, int64_t c1, int64_t c2) {
    auto add = [](int64_t c) {
      return BinaryExpressionExp(ColumnValueExp("t.x"), Op::kAdd,
                                 ConstantValueExp(Value(c)));
    };
    return std::vector<NamedExpression>{
        {"o0", add(c0)}, {"o1", add(c1)}, {"o2", add(c2)}};
  };
  const auto tmpl_high = ImportHigh(std::make_shared<ProjectionPlan>(
      std::make_shared<ValuesPlan>(
          schema,
          std::vector<Row>{Row({Value(int64_t{1}), Value(int64_t{2})})}),
      make_outputs(3, 3, 4)));
  ASSERT_SUCCESS(tmpl_high.GetStatus());
  const auto tmpl_stage = tmpl_high.Instructions().back().ProjectionStage();
  ASSERT_TRUE(tmpl_stage);
  ASSERT_EQ(tmpl_stage->items.size(), 1U);
  EXPECT_EQ(tmpl_stage->items[0].program.code.size(), 5U);

  DataChunk in(schema);
  in.Append(Row({Value(int64_t{10}), Value(int64_t{0})}));
  auto check_rebind = [&](int64_t c0, int64_t c1, int64_t c2,
                          size_t expect_insts) {
    ProjectOp op(make_outputs(c0, c1, c2), schema, tmpl_stage);
    std::ostringstream oss;
    op.DumpExplain(oss, 0);
    EXPECT_NE(oss.str().find("instructions=" + std::to_string(expect_insts)),
              std::string::npos)
        << oss.str();
    DataChunk out;
    bool exhausted = false;
    ASSERT_SUCCESS(TestProcessChunk(op, nullptr, in, &out, &exhausted));
    ASSERT_EQ(out.Size(), 1U);
    EXPECT_EQ(out.RowAt(0)[0], Value(10 + c0));
    EXPECT_EQ(out.RowAt(0)[1], Value(10 + c1));
    EXPECT_EQ(out.RowAt(0)[2], Value(10 + c2));
  };
  check_rebind(5, 5, 9, 5U);
  check_rebind(3, 4, 4, 7U);
  check_rebind(3, 4, 3, 7U);
  check_rebind(1, 2, 3, 7U);
}

TEST(HighProgramTest, B3DerivedFrameMatchMergeAndCopyRelocation) {
  TestTileBindPool tile_bind_pool;
  if (!StageEvalEnabled()) GTEST_SKIP();
  ScopedEnvVar fast("TINYLAMB_DISABLE_FAST_IN", "0");
  using Op = BinaryOperation;
  using Kind = LambScalar::Kind;
  using DK = LambScalar::DerivedKind;
  const Schema schema(
      "t", {Column("s", ValueType::kVarChar), Column("x", ValueType::kInt64)});
  auto bind_expr = [&](size_t slot, const Expression& expr) {
    LambProjectionStage::Bound b{};
    auto item = LambProjectionStage::Match(slot, expr, schema, &b.literals);
    EXPECT_TRUE(item);
    if (item) b.stage = std::move(*item);
    return b;
  };

  // `s = long_lit` and `s < long_lit` merge into 1 kFrameSlot + 1
  // kSliceHeader8, and copying LambLiteralFrame keeps >12B slices valid.
  const std::string long_lit = "shared_relocatable_literal_0123456789";
  auto eq = bind_expr(
      0, BinaryExpressionExp(ColumnValueExp("t.s"), Op::kEquals,
                             ConstantValueExp(Value(std::string(long_lit)))));
  auto lt = bind_expr(
      1, BinaryExpressionExp(ColumnValueExp("t.s"), Op::kLessThan,
                             ConstantValueExp(Value(std::string(long_lit)))));
  auto in_b =
      bind_expr(2, InExpressionExp(ColumnValueExp("t.x"),
                                   {ConstantValueExp(Value(int64_t{10})),
                                    ConstantValueExp(Value(int64_t{20})),
                                    ConstantValueExp(Value(int64_t{30})),
                                    ConstantValueExp(Value(int64_t{40})),
                                    ConstantValueExp(Value(int64_t{50}))}));
  auto like_b = bind_expr(
      3, BinaryExpressionExp(ColumnValueExp("t.s"), Op::kLike,
                             ConstantValueExp(Value(std::string("shared_%")))));
  const LambProjectionStage::Bound* items[] = {&eq, &lt, &in_b, &like_b};
  auto dag = LambProjectionStage::Merge(items);
  ASSERT_TRUE(dag);
  ASSERT_TRUE(dag->stage.program.Valid());
  // 1 kSliceHeader8 (deduped across eq & lt) + 1 kInSetDesc + 1 kLikeDesc.
  EXPECT_EQ(dag->stage.program.num_derived, 3U);
  EXPECT_EQ(std::ranges::count_if(dag->stage.program.code,
                                  [](const auto& inst) {
                                    return inst.kind == Kind::kDerivedFrame &&
                                           inst.GetDerivedKind() ==
                                               DK::kSliceHeader8;
                                  }),
            1);
  // Copy frame and poison original words to verify copy-relocatability.
  LambLiteralFrame relocated = dag->literals;
  std::fill(dag->literals.words.begin(), dag->literals.words.end(), 0);
  dag->literals = std::move(relocated);

  // Match(..., nullptr) and Match(..., &frame) agree on program shape.
  auto eq_unbound = LambProjectionStage::Match(
      0,
      BinaryExpressionExp(ColumnValueExp("t.s"), Op::kEquals,
                          ConstantValueExp(Value(std::string(long_lit)))),
      schema);
  ASSERT_TRUE(eq_unbound);
  EXPECT_EQ(eq_unbound->program, eq.stage.program);

  if (!JitInt64Kernels::Available()) return;
  auto kernel = JitInt64Kernels::CompileStage(dag->stage.program);
  ASSERT_TRUE(kernel);
  DataChunk chunk(schema);
  chunk.Append(Row({Value(std::string(long_lit)), Value(int64_t{30})}));
  chunk.Append(Row({Value(std::string("aaa")), Value(int64_t{99})}));
  std::vector<LambScalar::Input> views;
  ASSERT_TRUE(tile_bind_pool.Bind(chunk, dag->stage, views));
  int64_t ov[4][2]{};
  uint64_t on[4][1]{};
  const LambScalar::Output outs[] = {
      {views.data(), dag->literals.data(), ov[0], on[0]},
      {nullptr, nullptr, ov[1], on[1]},
      {nullptr, nullptr, ov[2], on[2]},
      {nullptr, nullptr, ov[3], on[3]}};
  ASSERT_EQ(kernel->RunStage(outs, nullptr, 2), 2U);
  EXPECT_EQ(ov[0][0], 1);
  EXPECT_EQ(ov[0][1], 0);
  EXPECT_EQ(ov[1][0], 0);
  EXPECT_EQ(ov[1][1], 1);
  EXPECT_EQ(ov[2][0], 1);
  EXPECT_EQ(ov[2][1], 0);
  EXPECT_EQ(ov[3][0], 1);
  EXPECT_EQ(ov[3][1], 0);
}

TEST(HighProgramTest, B3StageProgramWiredAcrossFilterMapAndReduce) {
  if (!StageEvalEnabled()) GTEST_SKIP();
  using Op = BinaryOperation;
  const Schema schema(
      "t", {Column("a", ValueType::kInt64), Column("b", ValueType::kInt64),
            Column("s", ValueType::kVarChar)});
  const auto values = std::make_shared<ValuesPlan>(
      schema, std::vector<Row>{Row({Value(int64_t{2}), Value(int64_t{3}),
                                    Value(std::string("hi"))})});
  const auto pred = BinaryExpressionExp(ColumnValueExp("t.a"), Op::kGreaterThan,
                                        ConstantValueExp(Value(int64_t{0})));
  const auto filter =
      std::make_shared<SelectionPlan>(values, pred, values->GetStats());
  const std::vector<NamedExpression> outs{
      {"b", ColumnValueExp("t.b")},
      {"sum", BinaryExpressionExp(ColumnValueExp("t.a"), Op::kAdd,
                                  ConstantValueExp(Value(int64_t{1})))},
      {"diff", BinaryExpressionExp(ColumnValueExp("t.a"), Op::kSubtract,
                                   ConstantValueExp(Value(int64_t{1})))}};
  const auto high = ImportHigh(std::make_shared<ProjectionPlan>(filter, outs));
  ASSERT_SUCCESS(high.GetStatus());
  const auto explain = high.Explain();
  EXPECT_NE(
      explain.find(
          "stage(domains=2,scan=1,filter=1,barrier=post_loop,regime=strict)"),
      std::string::npos)
      << explain;
  EXPECT_NE(explain.find("stage(domains=2,scan=1,filter=1,project=2,pass=1,"
                         "barrier=post_loop,regime=strict)"),
            std::string::npos)
      << explain;

  const auto map_stage = high.Instructions().back().ProjectionStage();
  ASSERT_TRUE(map_stage && map_stage->HasFusedFilter());
  ProjectOp project(outs, schema, map_stage);
  std::ostringstream pex;
  project.DumpExplain(pex, 0);
  EXPECT_NE(pex.str().find("stage(domains=1,scan=1,project=2,pass=1,"
                           "barrier=post_loop,regime=strict)"),
            std::string::npos)
      << pex.str();

  // Reduce child expression stages emit their StageProgram summary too.
  const auto agg_plan = std::make_shared<HashAggregatePlan>(
      values, AggregatePayload{
                  .group_keys = {NamedExpression("b", ColumnValueExp("t.b"))},
                  .aggregates = {NamedExpression(
                      "total", AggregateExpressionExp(
                                   AggregationType::kSum,
                                   BinaryExpressionExp(
                                       ColumnValueExp("t.a"), Op::kAdd,
                                       ConstantValueExp(Value(int64_t{1})))))},
                  .estimated_groups = 1.0});
  const auto agg_high = ImportHigh(agg_plan);
  ASSERT_SUCCESS(agg_high.GetStatus());
  EXPECT_NE(agg_high.Explain().find(
                "lamb_agg_exprs=1 "
                "stage(domains=1,scan=1,project=1,barrier=post_loop,"
                "regime=strict)"),
            std::string::npos)
      << agg_high.Explain();

  // VerifyLamb rejects a forged kPostLoop barrier on an arena-using map.
  const std::vector<NamedExpression> upper_outs{
      {"u", FunctionCallExp("upper", {ColumnValueExp("t.s")})}};
  const auto upper_high =
      ImportHigh(std::make_shared<ProjectionPlan>(values, upper_outs));
  ASSERT_SUCCESS(upper_high.GetStatus());
  EXPECT_NE(upper_high.Explain().find("barrier=per_lane"), std::string::npos)
      << upper_high.Explain();
  std::vector<LambOp> tampered(upper_high.Instructions().begin(),
                               upper_high.Instructions().end());
  auto forged =
      std::make_shared<LambProjectionStage>(*tampered.back().ProjectionStage());
  forged->stage_program.ops.back().aux =
      static_cast<uint32_t>(StageProgram::BarrierMode::kPostLoop);
  tampered.back().attrs =
      LambStage{tampered.back().inputs.front().Rows(), std::move(forged)};
  EXPECT_FALSE(VerifyLamb(tampered, upper_high.Output()).ok());
}

TEST(HighProgramTest, B3MergeDoesNotWidenNestedMaskToRootMask) {
  TestTileBindPool tile_bind_pool;
  using Op = BinaryOperation;
  using UO = UnaryOperation;
  const Schema schema(
      "t", {Column("p", ValueType::kInt64), Column("q", ValueType::kInt64),
            Column("a", ValueType::kInt64), Column("b", ValueType::kInt64),
            Column("s", ValueType::kVarChar)});
  const auto p_nn = UnaryExpressionExp(ColumnValueExp("t.p"), UO::kIsNotNull);
  const auto q_nn = UnaryExpressionExp(ColumnValueExp("t.q"), UO::kIsNotNull);
  const auto heavy = FunctionCallExp(
      "byte_length", {FunctionCallExp("upper", {ColumnValueExp("t.s")})});
  const auto div_ab =
      FunctionCallExp("div", {ColumnValueExp("t.a"), ColumnValueExp("t.b")});
  const auto c0 = ConstantValueExp(Value(int64_t{0}));
  const auto c1 = ConstantValueExp(Value(int64_t{1}));
  const auto c2 = ConstantValueExp(Value(int64_t{2}));
  const auto c3 = ConstantValueExp(Value(int64_t{3}));
  const auto c4 = ConstantValueExp(Value(int64_t{4}));
  const auto c99 = ConstantValueExp(Value(int64_t{99}));

  const std::string big(8192, 'x');
  // Row 0: p=1, q=NULL, a=1, b=0 (all 3 inner heavy ops skipped).
  // Row 1: p=1, q=1,    a=1, b=0 (case 1 & 3 trigger heavy -> OOM).
  // Row 2: p=1, q=1,    a=1, b=1 (case 2 triggers heavy -> OOM).
  DataChunk input(schema);
  input.Append(Row({Value(int64_t{1}), Value(), Value(int64_t{1}),
                    Value(int64_t{0}), Value(big + "Y")}));
  input.Append(Row({Value(int64_t{1}), Value(int64_t{1}), Value(int64_t{1}),
                    Value(int64_t{0}), Value(big + "Y")}));
  input.Append(Row({Value(int64_t{1}), Value(int64_t{1}), Value(int64_t{1}),
                    Value(int64_t{1}), Value(big + "Y")}));

  struct Case {
    const char* name;
    Expression e0;
    Expression e1;
    int64_t skip_v0;
    int64_t skip_v1;
    uint32_t active_row;
  };
  const Case cases[] = {
      {"kIsTrue_under_kIsTrue", FunctionCallExp("if", {p_nn, c1, c2}),
       FunctionCallExp("if",
                       {q_nn, FunctionCallExp("if", {p_nn, heavy, c3}), c4}),
       1, 4, 1U},
      {"kIsTrue_under_kOnOk", FunctionCallExp("if", {p_nn, c1, c2}),
       FunctionCallExp(
           "iferror",
           {BinaryExpressionExp(div_ab, Op::kAdd,
                                FunctionCallExp("if", {p_nn, heavy, c0})),
            c99}),
       1, 99, 2U},
      {"kOnError_under_kIsTrue", FunctionCallExp("iferror", {div_ab, c1}),
       FunctionCallExp("if",
                       {q_nn, FunctionCallExp("iferror", {div_ab, heavy}), c2}),
       1, 2, 1U},
  };

  for (const auto& tc : cases) {
    SCOPED_TRACE(tc.name);
    LambProjectionStage::Bound b0{}, b1{};
    auto m0 = LambProjectionStage::Match(0, tc.e0, schema, &b0.literals);
    auto m1 = LambProjectionStage::Match(1, tc.e1, schema, &b1.literals);
    ASSERT_TRUE(m0 && m1);
    b0.stage = *m0;
    b1.stage = *m1;
    const LambProjectionStage::Bound* items[] = {&b0, &b1};
    auto dag = LambProjectionStage::Merge(items);
    ASSERT_TRUE(dag);
    const auto& prog = dag->stage.program;
    ASSERT_TRUE(prog.Valid());

    // UPPER must stay under a nested kMask (parent != kRootMask).
    bool saw_upper = false;
    for (size_t id = 0; id < prog.code.size(); ++id) {
      if (prog.code[id].kind == LambScalar::Kind::kCallBuiltin &&
          prog.code[id].builtin == ScalarFunctionId::kUpper) {
        saw_upper = true;
        const uint32_t m = prog.MaskOf(static_cast<uint32_t>(id));
        ASSERT_NE(m, LambScalar::kRootMask);
        EXPECT_NE(prog.MaskOf(m - 1U), LambScalar::kRootMask);
      }
    }
    EXPECT_TRUE(saw_upper);

    for (bool native : {false, true}) {
      if (native && !JitInt64Kernels::Available()) continue;
      SCOPED_TRACE(native ? "LLVM" : "C++");
      std::optional<JitInt64Kernels> kernel;
      if (native) {
        kernel = JitInt64Kernels::CompileStage(prog);
        ASSERT_TRUE(kernel);
      }
      ASSIGN_OR_ASSERT_FAIL(
          QueryMemoryGrant, grant,
          QueryMemoryCoordinator::Global().AcquireGrant(4096, 4096));
      OocQueryMetrics metrics;
      OocQueryScope scope(&metrics, &grant);
      for (uint32_t row : {0U, tc.active_row}) {
        input.SetSelection(std::array<uint32_t, 1>{row});
        std::vector<LambScalar::Input> views;
        ASSERT_TRUE(tile_bind_pool.Bind(input, dag->stage, views));
        int64_t ov[2][1]{};
        uint64_t on[2][1]{};
        const LambScalar::Output outs[] = {
            {views.data(), dag->literals.data(), ov[0], on[0]},
            {nullptr, nullptr, ov[1], on[1]}};
        LambStageArena arena(&grant);
        Status st = Status::kSuccess;
        if (native) {
          const uint64_t done =
              kernel->RunStage(outs, input.Selection().data(), 1, nullptr,
                               nullptr, nullptr, &arena);
          if (done == UINT64_MAX) st = arena.GetStatus();
        } else {
          st = TestInterpretNumericRoots(input, *dag, outs, &arena);
        }
        if (row == 0U) {
          ASSERT_SUCCESS(st);
          EXPECT_EQ(on[0][0], 0U);
          EXPECT_EQ(on[1][0], 0U);
          EXPECT_EQ(ov[0][0], tc.skip_v0);
          EXPECT_EQ(ov[1][0], tc.skip_v1);
        } else {
          EXPECT_EQ(st, Status::kMemoryLimitExceeded);
        }
      }
    }
  }
}

TEST(HighProgramTest, C1StageOptWiringPlansRofAndCanonicalizesMergedDag) {
  using Op = BinaryOperation;
  const Schema schema(
      "t", {Column("a", ValueType::kInt64), Column("b", ValueType::kInt64)});
  const auto values = std::make_shared<ValuesPlan>(
      schema, std::vector<Row>{Row({Value(int64_t{5}), Value(int64_t{7})}),
                               Row({Value(int64_t{15}), Value(int64_t{2})})});
  const auto pred = BinaryExpressionExp(
      BinaryExpressionExp(ColumnValueExp("t.a"), Op::kGreaterThanEquals,
                          ConstantValueExp(Value(int64_t{1}))),
      Op::kAnd,
      BinaryExpressionExp(ColumnValueExp("t.a"), Op::kLessThanEquals,
                          ConstantValueExp(Value(int64_t{10}))));
  const auto filter =
      std::make_shared<SelectionPlan>(values, pred, values->GetStats());
  const std::vector<NamedExpression> outs{
      {"ab", BinaryExpressionExp(ColumnValueExp("t.a"), Op::kAdd,
                                 ColumnValueExp("t.b"))},
      {"ba", BinaryExpressionExp(ColumnValueExp("t.b"), Op::kAdd,
                                 ColumnValueExp("t.a"))}};

  const auto high = ImportHigh(std::make_shared<ProjectionPlan>(filter, outs));

  ASSERT_SUCCESS(high.GetStatus());
  const auto map_stage = high.Instructions().back().ProjectionStage();
  ASSERT_TRUE(map_stage && map_stage->HasFusedFilter());
  ASSERT_EQ(map_stage->items.size(), 1U);
  // E1 + E6 canonicalizes `b + a` to `a + b` and shares the single root.
  EXPECT_EQ(map_stage->items.front().program.outputs.size(), 2U);
  EXPECT_EQ(map_stage->items.front().program.outputs[0],
            map_stage->items.front().program.outputs[1]);
  EXPECT_TRUE(map_stage->stage_program.rof_planned);
  EXPECT_FALSE(map_stage->stage_program.regions.empty());

  const auto explain = high.Explain();
  EXPECT_NE(explain.find("rof(regions=1,tile=1024)"), std::string::npos)
      << explain;
  EXPECT_NE(explain.find("stage_opt("), std::string::npos) << explain;
  EXPECT_NE(explain.find("in_range=2"), std::string::npos) << explain;

  // Verify FilterOp still matches its bound stage after ROF planning.
  const auto bound_filter = LambFilterStage::Match(pred, schema);
  ASSERT_TRUE(bound_filter);
  const auto filter_node_stage = high.Instructions()[1].FilterStage();
  ASSERT_TRUE(filter_node_stage);
  EXPECT_TRUE(filter_node_stage->stage_program.rof_planned);
  EXPECT_EQ(*bound_filter, *filter_node_stage);
}

TEST(HighProgramTest, C1StageOptE6ExecutionParityInterpreterAndJit) {
  TestTileBindPool tile_bind_pool;
  using Inst = LambScalar::Inst;
  using Kind = LambScalar::Kind;
  using MO = LambScalar::MaskOp;
  using Op = BinaryOperation;
  using VT = ValueType;

  auto check_parity = [](const char* label, const LambScalar& orig,
                         std::vector<size_t> inputs, const DataChunk& input,
                         size_t expected_commuted, size_t min_gvn,
                         bool expect_exact_zero_gvn) {
    SCOPED_TRACE(label);
    ASSERT_TRUE(orig.Valid());
    ASSERT_EQ(orig.outputs.size(), 2U);
    LambScalar opt = orig;
    const StageOptStats stats = RewriteLambScalar(opt);
    ASSERT_TRUE(opt.Valid());
    EXPECT_EQ(stats.commuted, expected_commuted);
    if (expect_exact_zero_gvn) {
      EXPECT_EQ(stats.gvn_eliminated, 0U);
    } else {
      EXPECT_GE(stats.gvn_eliminated, min_gvn);
    }

    const LambProjectionStage::Bound b_orig{{0, orig, inputs, {}}, {}, {}};
    const LambProjectionStage::Bound b_opt{{0, opt, inputs, {}}, {}, {}};
    DataChunk one = input;
    for (size_t r = 0; r < input.Size(); ++r) {
      SCOPED_TRACE(r);
      one.SetSelection(std::array<uint32_t, 1>{static_cast<uint32_t>(r)});
      TestTileBindPool tile_bind_pool;
      std::vector<LambScalar::Input> v_orig, v_opt;
      ASSERT_TRUE(tile_bind_pool.Bind(one, b_orig.stage, v_orig));
      ASSERT_TRUE(tile_bind_pool.Bind(one, b_opt.stage, v_opt));
      int64_t ov0[2][1]{}, ov1[2][1]{};
      uint64_t on0[2][1]{}, on1[2][1]{};
      const LambScalar::Output outs0[] = {
          {v_orig.data(), nullptr, ov0[0], on0[0]},
          {nullptr, nullptr, ov0[1], on0[1]}};
      const LambScalar::Output outs1[] = {
          {v_opt.data(), nullptr, ov1[0], on1[0]},
          {nullptr, nullptr, ov1[1], on1[1]}};
      LambStageArena a0(nullptr), a1(nullptr);
      const Status s0 = TestInterpretNumericRoots(one, b_orig, outs0, &a0);
      const Status s1 = TestInterpretNumericRoots(one, b_opt, outs1, &a1);
      EXPECT_EQ(s0.GetCode(), s1.GetCode());
      if (s0.ok()) {
        for (int k = 0; k < 2; ++k) {
          EXPECT_EQ(on0[k][0], on1[k][0]);
          if (on0[k][0] == 0U) EXPECT_EQ(ov0[k][0], ov1[k][0]);
        }
      }
      if (JitInt64Kernels::Available()) {
        const auto k0 = JitInt64Kernels::CompileStage(orig);
        const auto k1 = JitInt64Kernels::CompileStage(opt);
        ASSERT_TRUE(k0 && k1);
        int64_t jv0[2][1]{}, jv1[2][1]{};
        uint64_t jn0[2][1]{}, jn1[2][1]{};
        const LambScalar::Output jouts0[] = {
            {v_orig.data(), nullptr, jv0[0], jn0[0]},
            {nullptr, nullptr, jv0[1], jn0[1]}};
        const LambScalar::Output jouts1[] = {
            {v_opt.data(), nullptr, jv1[0], jn1[0]},
            {nullptr, nullptr, jv1[1], jn1[1]}};
        LambStageArena ja0(nullptr), ja1(nullptr);
        const uint64_t d0 = k0->RunStage(jouts0, one.Selection().data(), 1,
                                         nullptr, nullptr, nullptr, &ja0);
        const uint64_t d1 = k1->RunStage(jouts1, one.Selection().data(), 1,
                                         nullptr, nullptr, nullptr, &ja1);
        EXPECT_EQ(d0, d1);
        EXPECT_EQ(d0 == 1U, s0.ok());
        if (d0 == 1U) {
          for (int k = 0; k < 2; ++k) {
            EXPECT_EQ(jn0[k][0], jn1[k][0]);
            EXPECT_EQ(jn0[k][0], on0[k][0]);
            if (jn0[k][0] == 0U) {
              EXPECT_EQ(jv0[k][0], jv1[k][0]);
              EXPECT_EQ(jv0[k][0], ov0[k][0]);
            }
          }
        }
      }
    }
  };

  // 1. E1 + E6 commutative (a + b, b + a) with NULLs and INT64 overflow.
  {
    const Schema sc("t", {Column("a", VT::kInt64), Column("b", VT::kInt64)});
    DataChunk chunk(sc);
    chunk.Append(Row({Value(int64_t{3}), Value(int64_t{5})}));
    chunk.Append(Row({Value(int64_t{-4}), Value()}));
    chunk.Append(Row({Value(), Value()}));
    chunk.Append(Row({Value(INT64_MAX), Value(int64_t{1})}));
    chunk.Append(Row({Value(INT64_MIN), Value(int64_t{-1})}));
    const LambScalar prog{
        {{Kind::kInput, 0},
         {Kind::kInput, 1},
         {Kind::kBinary, 0, 1, Op::kAdd},
         {Kind::kBinary, 1, 0, Op::kAdd}},
        {2, 3},
    };
    check_parity("commutative_add", prog, {0, 1}, chunk, 1U, 1U, false);
  }

  // 2. E6 dominating IFERROR: (IFERROR(a % b, -9), IF(c > 0, a % b, 77)).
  {
    const Schema sc("t", {Column("a", VT::kInt64), Column("b", VT::kInt64),
                          Column("c", VT::kInt64)});
    DataChunk chunk(sc);
    chunk.Append(
        Row({Value(int64_t{10}), Value(int64_t{3}), Value(int64_t{1})}));
    chunk.Append(
        Row({Value(int64_t{10}), Value(int64_t{0}), Value(int64_t{0})}));
    chunk.Append(
        Row({Value(int64_t{10}), Value(int64_t{0}), Value(int64_t{1})}));
    chunk.Append(Row({Value(int64_t{10}), Value(int64_t{0}), Value()}));
    chunk.Append(Row({Value(), Value(int64_t{0}), Value(int64_t{1})}));
    chunk.Append(
        Row({Value(INT64_MIN), Value(int64_t{-1}), Value(int64_t{0})}));
    chunk.Append(
        Row({Value(INT64_MIN), Value(int64_t{-1}), Value(int64_t{1})}));
    const LambScalar prog{
        {{Kind::kInput, 0},
         {Kind::kInput, 1},
         {Kind::kInput, 2},
         {Kind::kImm, 0},                          // 3: 0
         {Kind::kImm, 1},                          // 4: -9
         {Kind::kImm, 2},                          // 5: 77
         {Kind::kBinary, 0, 1, Op::kModulo},       // 6: a % b (root)
         {Kind::kIfError, 6, 4},                   // 7: IFERROR(a % b, -9)
         {Kind::kBinary, 2, 3, Op::kGreaterThan},  // 8: c > 0
         Inst::MakeMask(MO::kIsTrue, 8),           // 9: mask id 10
         {Kind::kBinary, 0, 1, Op::kModulo},       // 10: duplicate a % b
         {Kind::kSelect, 8, 0}},                   // 11: IF(c > 0, dup, 77)
        {7, 11},
        {0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 10, 0},
        {10, 5},
        {0, -9, 77},
    };
    check_parity("dominating_iferror", prog, {0, 1, 2}, chunk, 0U, 1U, false);
  }

  // 3. E6 nested masks must NOT widen p % q out of q > 0.
  {
    const Schema sc("t", {Column("p", VT::kInt64), Column("q", VT::kInt64)});
    DataChunk chunk(sc);
    chunk.Append(Row({Value(int64_t{5}), Value(int64_t{2})}));
    chunk.Append(Row({Value(int64_t{5}), Value(int64_t{0})}));
    chunk.Append(Row({Value(int64_t{0}), Value(int64_t{0})}));
    chunk.Append(Row({Value(), Value(int64_t{0})}));
    chunk.Append(Row({Value(int64_t{5}), Value()}));
    const LambScalar prog{
        {{Kind::kInput, 0},
         {Kind::kInput, 1},
         {Kind::kImm, 0},
         {Kind::kImm, 1},
         {Kind::kBinary, 0, 2, Op::kGreaterThan},
         {Kind::kBinary, 1, 2, Op::kGreaterThan},
         Inst::MakeMask(MO::kIsTrue, 4),
         {Kind::kBinary, 0, 3, Op::kAdd},
         {Kind::kSelect, 4, 0},
         Inst::MakeMask(MO::kIsTrue, 5),
         Inst::MakeMask(MO::kIsTrue, 4),
         {Kind::kBinary, 0, 1, Op::kModulo},
         {Kind::kSelect, 4, 2},
         {Kind::kSelect, 5, 4}},
        {8, 13},
        {0, 0, 0, 0, 0, 0, 0, 7, 0, 0, 10, 11, 10, 0},
        {7, 2, 11, 2, 12, 2},
        {0, 1},
    };
    check_parity("nested_masks", prog, {0, 1}, chunk, 0U, 0U, true);
  }
}

TEST(HighProgramTest, StageResultDirectWriteOwnsSlicesAndZerosTrailingNulls) {
  // 0-row outputs.
  {
    const ColumnVector empty_i =
        StageResult(ValueType::kInt64, nullptr, nullptr, 0);
    EXPECT_EQ(empty_i.Size(), 0U);
    const ColumnVector empty_s =
        StageResult(ValueType::kVarChar, nullptr, nullptr, 0);
    EXPECT_EQ(empty_s.Size(), 0U);
  }

  // 65 rows (non-multiple of 64) for INT64, DOUBLE (-0.0/NaN), and
  // VARCHAR/BYTES (inline <=12B + out-of-line >12B owned after source dies).
  constexpr size_t kRows = 65;
  std::vector<int64_t> int_bits(kRows);
  std::vector<int64_t> dbl_bits(kRows);
  std::vector<uint64_t> nulls((kRows + 63U) / 64U, 0);
  for (size_t i = 0; i < kRows; ++i) {
    int_bits[i] = static_cast<int64_t>(i * 3) - 20;
    const double d = i == 1   ? -0.0
                     : i == 2 ? std::numeric_limits<double>::quiet_NaN()
                              : static_cast<double>(i) * 0.25;
    dbl_bits[i] = std::bit_cast<int64_t>(d);
    if (i == 0 || i == 63 || i == 64) nulls[i >> 6] |= uint64_t{1} << (i & 63U);
  }
  const ColumnVector ints =
      StageResult(ValueType::kInt64, int_bits.data(), nulls.data(), kRows);
  const ColumnVector dbls =
      StageResult(ValueType::kDouble, dbl_bits.data(), nulls.data(), kRows);
  ASSERT_EQ(ints.Size(), kRows);
  ASSERT_EQ(dbls.Size(), kRows);
  ASSERT_EQ(ints.NullBitmap().size(), 2U);
  EXPECT_EQ(ints.NullBitmap()[1], 1ULL);  // Only bit 0 (row 64) set.
  EXPECT_TRUE(ints.IsNull(0));
  EXPECT_TRUE(ints.IsNull(63));
  EXPECT_TRUE(ints.IsNull(64));
  EXPECT_EQ(ints.ValueAt(10).AsInt64(), 10);
  EXPECT_EQ(std::bit_cast<uint64_t>(dbls.DoubleData()[1]),
            std::bit_cast<uint64_t>(-0.0));
  EXPECT_TRUE(std::isnan(dbls.DoubleData()[2]));

  // All non-null drops the bitmap completely.
  std::vector<uint64_t> no_nulls((kRows + 63U) / 64U, 0);
  const ColumnVector dense =
      StageResult(ValueType::kInt64, int_bits.data(), no_nulls.data(), kRows);
  EXPECT_TRUE(dense.NullBitmap().empty());

  // STRING/BYTES slices outlive the temporary backing buffer.
  for (const ValueType vt : {ValueType::kVarChar, ValueType::kBytes}) {
    std::vector<std::string> storage;
    std::vector<StringSlice> slices(kRows);
    std::vector<int64_t> ptr_bits(kRows);
    {
      for (size_t i = 0; i < kRows; ++i) {
        storage.push_back(i % 2 == 0 ? "short" + std::to_string(i)
                                     : "long-direct-write-payload-" +
                                           std::to_string(i));
        slices[i] = storage.back().size() <= StringSlice::kInlineLimit
                        ? StringSlice::MakeInline(storage.back())
                        : StringSlice::MakePointer(
                              storage.back().data(),
                              static_cast<uint32_t>(storage.back().size()));
        ptr_bits[i] = std::bit_cast<int64_t>(&slices[i]);
      }
      const ColumnVector out =
          StageResult(vt, ptr_bits.data(), nulls.data(), kRows);
      // Poison source strings before reading back to prove arena ownership.
      for (auto& s : storage) std::fill(s.begin(), s.end(), 'X');
      ASSERT_EQ(out.Size(), kRows);
      ASSERT_EQ(out.NullBitmap().size(), 2U);
      EXPECT_EQ(out.NullBitmap()[1], 1ULL);
      EXPECT_TRUE(out.IsNull(0));
      EXPECT_TRUE(out.IsNull(63));
      EXPECT_TRUE(out.IsNull(64));
      EXPECT_EQ(out.StringViewAt(2), "short2");
      EXPECT_EQ(out.StringViewAt(3), "long-direct-write-payload-3");
      EXPECT_EQ(out.ValueAt(3).type, vt);
    }
  }
}

TEST(HighProgramTest, AmacProbeAndInlineLinkBucketMatchExactJoinSemantics) {
  using Index = PipelineJoinHashIndex;
  // Cover inline LinkInt64Inline and Bucket loops for both INT64 and BYTES.
  {
    Index int_idx;
    int_idx.Init(Index::KeyMode::kInt64, 8);
    for (int64_t k = 0; k < 64; ++k) {
      int_idx.Insert(Index::HashInt64(k), k, {}, static_cast<size_t>(k));
    }
    int_idx.Insert(Index::HashInt64(7), 7, {}, 100);
    const size_t e7 = int_idx.Find(Index::HashInt64(7), 7, {});
    ASSERT_NE(e7, Index::kNil);
    EXPECT_EQ(int_idx.RowIndex(e7), 100U);
    ASSERT_NE(int_idx.ChainNext(e7), Index::kNil);
    EXPECT_EQ(int_idx.RowIndex(int_idx.ChainNext(e7)), 7U);
    EXPECT_EQ(int_idx.Find(Index::HashInt64(999), 999, {}), Index::kNil);

    Index byte_idx;
    byte_idx.Init(Index::KeyMode::kBytes, 8);
    std::vector<std::string> bkeys;
    bkeys.reserve(40);
    for (int i = 0; i < 40; ++i) {
      bkeys.push_back("k-" + std::to_string(i));
      byte_idx.Insert(Index::HashBytes(bkeys.back()), 0, bkeys.back(),
                      static_cast<size_t>(i));
    }
    for (int i = 0; i < 40; ++i) {
      const size_t e = byte_idx.Find(Index::HashBytes(bkeys[i]), 0, bkeys[i]);
      ASSERT_NE(e, Index::kNil);
      EXPECT_EQ(byte_idx.RowIndex(e), static_cast<size_t>(i));
    }
    EXPECT_EQ(byte_idx.Find(Index::HashBytes("missing"), 0, "missing"),
              Index::kNil);
  }

  // Build > 4 MiB INT64 hash table so TryProbeInt64Batch takes ProbeInt64Amac.
  constexpr size_t kBuildRows = 140000;
  const Schema schema("t", {Column("key", ValueType::kInt64)});
  auto build_chunk = std::make_shared<DataChunk>(schema);
  for (size_t i = 0; i < kBuildRows; ++i) {
    int64_t k = static_cast<int64_t>(i * 20);
    if (i == 10 || i == 20 || i == 30) k = 7;
    build_chunk->Append(Row({Value(k)}));
  }
  TileArena build_arena(nullptr, TileArenaBilling::kExternallyAccounted);
  TileView build_tile;
  ASSERT_SUCCESS(TileViewFromDataChunk(*build_chunk, build_arena, &build_tile));
  ASSIGN_OR_ASSERT_FAIL(BufferPin, build_pin, build_arena.FreezeToPin());
  if (build_pin) build_tile.AddPin(std::move(build_pin));
  auto make_join = [&](JoinKind kind, bool with_rf,
                       bool build_has_null = false) {
    OocHashJoinSpec spec;
    spec.left_schema = spec.right_schema = schema;
    spec.left_cols = spec.right_cols = {0};
    spec.kind = kind;
    auto join = std::make_shared<OocHashJoinContext>(std::move(spec));
    join->build_tile = build_tile;
    join->key_mode = Index::KeyMode::kInt64;
    join->int_key_type = ValueType::kInt64;
    join->build_total_rows = kBuildRows;
    join->build_has_null_key = build_has_null;
    join->finalized = true;
    EXPECT_SUCCESS(
        join->hash_index.BuildInt64Parallel(*join->build_tile, 0, 1, nullptr));
    if (with_rf) {
      join->runtime_filter = RuntimeFilterBuilder::FromKeys({7, 100, 1000});
    }
    return join;
  };

  auto probe_all = [&](const std::shared_ptr<OocHashJoinContext>& join,
                       DataChunk probe_chunk, size_t max_rows) {
    std::vector<DataChunk> chunks;
    chunks.push_back(std::move(probe_chunk));
    OocAdaptiveHashProbeSource source(
        join, MakeTestTileSource(std::move(chunks), "Probe"), {});
    PipelineContext ctx(nullptr, QueryMemoryGrant(), 1);
    std::vector<int64_t> out_keys;
    std::vector<bool> out_nulls;
    EXPECT_SUCCESS(source.Open(&ctx));
    while (true) {
      DataChunk out;
      auto has = TestNextChunk(source, &ctx, &out, max_rows);
      EXPECT_SUCCESS(has.GetStatus());
      if (!has.HasValue() || !has.Value()) break;
      for (size_t r = 0; r < out.Size(); ++r) {
        const Value v = out.RowAt(r)[0];
        out_nulls.push_back(v.IsNull());
        out_keys.push_back(v.IsNull() ? 0 : v.AsInt64());
      }
    }
    return std::pair{out_keys, out_nulls};
  };

  // Dense non-NULL probe chunk (hits !may_skip branch of TryProbeInt64Batch).
  DataChunk dense_probe(schema);
  for (int64_t i = 0; i < 120; ++i) {
    dense_probe.Append(Row({Value(i == 5 ? 7 : i * 1000 + 1)}));
  }
  dense_probe.Append(Row({Value(100)}));
  dense_probe.Append(Row({Value(1000)}));
  dense_probe.Append(Row({Value(7)}));

  // Probe with NULLs and selection vector (hits compacted may_skip branch).
  DataChunk sel_probe(schema);
  sel_probe.Append(Row({Value()}));
  sel_probe.Append(Row({Value(7)}));
  sel_probe.Append(Row({Value(100)}));
  sel_probe.Append(Row({Value(101)}));
  sel_probe.Append(Row({Value(1000)}));
  sel_probe.Append(Row({Value(50001)}));
  sel_probe.SetSelection(std::array<uint32_t, 8>{0, 1, 3, 2, 0, 5, 4, 1});

  auto inner = make_join(JoinKind::kInner, false);
  ASSERT_GT(inner->hash_index.AllocatedBytes(), size_t{4} << 20);
  {
    auto [keys, nulls] = probe_all(inner, dense_probe, 7);
    EXPECT_EQ(keys, (std::vector<int64_t>{7, 7, 7, 100, 1000, 7, 7, 7}));
    EXPECT_EQ(nulls, std::vector<bool>(8, false));
  }
  {
    auto inner_rf = make_join(JoinKind::kInner, true);
    auto [keys, nulls] = probe_all(inner_rf, sel_probe, 5);
    EXPECT_EQ(keys, (std::vector<int64_t>{7, 7, 7, 100, 1000, 7, 7, 7}));
    EXPECT_EQ(nulls, std::vector<bool>(8, false));
  }
  {
    auto semi = make_join(JoinKind::kSemi, true);
    auto [keys, nulls] = probe_all(semi, sel_probe, 4);
    EXPECT_EQ(keys, (std::vector<int64_t>{7, 100, 1000, 7}));
    EXPECT_EQ(nulls, std::vector<bool>(4, false));
  }
  {
    auto anti = make_join(JoinKind::kAnti, true);
    auto [keys, nulls] = probe_all(anti, sel_probe, 4);
    EXPECT_EQ(keys, (std::vector<int64_t>{0, 101, 0, 50001}));
    EXPECT_EQ(nulls, (std::vector<bool>{true, false, true, false}));
  }
  {
    auto na_anti = make_join(JoinKind::kNullAwareAnti, false, false);
    auto [keys, nulls] = probe_all(na_anti, sel_probe, 4);
    EXPECT_EQ(keys, (std::vector<int64_t>{101, 50001}));
    EXPECT_EQ(nulls, std::vector<bool>(2, false));
  }
}

TEST(HighProgramTest, RebindProjectionDoesNotCopyStaleFusedStageProgram) {
  const Schema schema(
      "t", {Column("k", ValueType::kInt64), Column("s", ValueType::kVarChar)});
  auto source = std::make_shared<ValuesPlan>(
      schema, std::vector<Row>{Row({Value(2), Value("str")})});
  const auto key = ColumnValueExp("t.k");
  const auto zero = ConstantValueExp(Value(int64_t{0}));
  auto filter = std::make_shared<SelectionPlan>(
      source, BinaryExpressionExp(key, BinaryOperation::kGreaterThan, zero),
      source->GetStats());
  std::vector<NamedExpression> columns{
      {"a", BinaryExpressionExp(key, BinaryOperation::kSubtract, zero)},
      {"s", ColumnValueExp("t.s")},
      {"b", BinaryExpressionExp(key, BinaryOperation::kMultiply, key)}};

  auto high = ImportHigh(std::make_shared<ProjectionPlan>(filter, columns));
  ASSERT_SUCCESS(high.GetStatus());
  const auto& map_op = high.Instructions().back();
  const auto stage = map_op.ProjectionStage();
  ASSERT_TRUE(stage && stage->HasFusedFilter());

  auto same = map_op.RebindProjection(columns, schema);
  ASSERT_TRUE(same);
  EXPECT_TRUE(same->HasFusedFilter());

  std::vector<NamedExpression> narrowed{columns[0], columns[1]};
  auto rebound = map_op.RebindProjection(narrowed, schema);
  ASSERT_TRUE(rebound);
  EXPECT_FALSE(rebound->HasFusedFilter());
  EXPECT_EQ(rebound->items.size(), 1U);
  EXPECT_EQ(rebound->stage_program.output_slots.size(), 1U);
}

TEST(HighProgramTest, R11DisjunctiveBranchMasksInnerLeftOuterAndGuards) {
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create("high_r11_" + RandomString()));
  auto ctx = db->BeginReadOnlyContext();
  const Schema lschema("l", {Column(ColumnName("l", "a"), ValueType::kInt64),
                             Column(ColumnName("l", "c"), ValueType::kInt64)});
  const Schema rschema("r", {Column(ColumnName("r", "b"), ValueType::kInt64),
                             Column(ColumnName("r", "d"), ValueType::kInt64)});
  auto make_values = [](const Schema& sc, std::vector<Row> rows) {
    LambOp op;
    op.op = HighOp::kValues;
    op.schema = sc;
    op.attrs = std::make_shared<const std::vector<Row>>(std::move(rows));
    return op;
  };
  auto build_join = [&](std::vector<Row> lrows, std::vector<Row> rrows,
                        JoinKind kind, Expression pred,
                        LambBinding binding = LambBinding::kStatement) {
    HighProgram::Tail code;
    code.push_back(make_values(lschema, std::move(lrows)));
    code.push_back(make_values(rschema, std::move(rrows)));
    LambOp join;
    join.op = HighOp::kJoin;
    join.schema = lschema + rschema;
    join.inputs = {{0, {}, {}}, {1, {}, {}}};
    join.predicate = std::move(pred);
    auto meta = std::make_shared<HighJoin>();
    meta->kind = kind;
    meta->nested_loop = true;
    join.attrs = std::move(meta);
    code.push_back(std::move(join));
    return LambEditor(std::move(code), {}, binding).Finish();
  };
  auto has_label = [](const HighProgram& p, std::string_view label) {
    return std::ranges::any_of(
        p.Instructions(), [&](const LambOp& op) { return op.label == label; });
  };
  auto run_rows = [&](HighProgram prog) {
    HighQuery query{std::move(prog), {}, {}};
    PipelineGraph graph;
    EXPECT_SUCCESS(PipelineLowering::LowerHigh(query, ctx, &graph));
    PipelineExecutor exec(&ctx, std::move(graph));
    DataChunk batch;
    std::vector<Row> out;
    while (exec.NextBatch(&batch)) {
      for (size_t i = 0; i < batch.Size(); ++i) out.push_back(batch.RowAt(i));
    }
    EXPECT_SUCCESS(exec.GetStatus());
    std::ranges::sort(out, [](const Row& a, const Row& b) {
      std::ostringstream sa, sb;
      sa << a;
      sb << b;
      return sa.str() < sb.str();
    });
    return out;
  };
  auto eq = [](const char* col, int64_t v) {
    return BinaryExpressionExp(ColumnValueExp(col), BinaryOperation::kEquals,
                               ConstantValueExp(Value(v)));
  };
  auto and_e = [](Expression a, Expression b) {
    return BinaryExpressionExp(std::move(a), BinaryOperation::kAnd,
                               std::move(b));
  };
  auto or_e = [](Expression a, Expression b) {
    return BinaryExpressionExp(std::move(a), BinaryOperation::kOr,
                               std::move(b));
  };

  // 1. Inner join: pushes masks and non-zero filters on both sides.
  {
    const std::vector<Row> lrows{
        Row({Value(int64_t{1}), Value(int64_t{1})}),
        Row({Value(int64_t{2}), Value(int64_t{40})}),
        Row({Value(int64_t{2}), Value(int64_t{5})}),
        Row({Value(int64_t{3}), Value(int64_t{0})}),
        Row({Value(), Value(int64_t{0})}),
    };
    const std::vector<Row> rrows{
        Row({Value(int64_t{10}), Value(int64_t{10})}),
        Row({Value(int64_t{20}), Value(int64_t{40})}),
        Row({Value(int64_t{30}), Value(int64_t{0})}),
        Row({Value(), Value(int64_t{0})}),
    };
    auto pred = or_e(and_e(eq("l.a", 1), eq("r.b", 10)),
                     and_e(and_e(eq("l.a", 2), eq("r.b", 20)),
                           BinaryExpressionExp(ColumnValueExp("l.c"),
                                               BinaryOperation::kEquals,
                                               ColumnValueExp("r.d"))));
    auto prog = build_join(lrows, rrows, JoinKind::kInner, pred);
    ASSERT_SUCCESS(prog.GetStatus());
    EXPECT_TRUE(has_label(prog, "DisjunctiveMaskL"));
    EXPECT_TRUE(has_label(prog, "DisjunctiveMaskR"));
    EXPECT_TRUE(has_label(prog, "DisjunctivePreFilterL"));
    EXPECT_TRUE(has_label(prog, "DisjunctivePreFilterR"));
    EXPECT_TRUE(has_label(prog, "DisjunctiveUnmask"));
    auto rows = run_rows(std::move(prog));
    ASSERT_EQ(rows.size(), 2U);
    EXPECT_EQ(rows[0], Row({Value(int64_t{1}), Value(int64_t{1}),
                            Value(int64_t{10}), Value(int64_t{10})}));
    EXPECT_EQ(rows[1], Row({Value(int64_t{2}), Value(int64_t{40}),
                            Value(int64_t{20}), Value(int64_t{40})}));
  }

  // 2. Left outer join: filters right side only; preserves l_mask == 0 rows
  // NULL-padded.
  {
    const std::vector<Row> lrows{
        Row({Value(int64_t{1}), Value(int64_t{0})}),
        Row({Value(int64_t{3}), Value(int64_t{7})}),
        Row({Value(), Value(int64_t{9})}),
    };
    const std::vector<Row> rrows{
        Row({Value(int64_t{10}), Value(int64_t{100})}),
        Row({Value(int64_t{30}), Value(int64_t{300})}),
    };
    auto pred = or_e(and_e(eq("l.a", 1), eq("r.b", 10)),
                     and_e(eq("l.a", 2), eq("r.b", 20)));
    auto prog = build_join(lrows, rrows, JoinKind::kLeftOuter, pred);
    ASSERT_SUCCESS(prog.GetStatus());
    EXPECT_TRUE(has_label(prog, "DisjunctiveMaskL"));
    EXPECT_TRUE(has_label(prog, "DisjunctiveMaskR"));
    EXPECT_FALSE(has_label(prog, "DisjunctivePreFilterL"));
    EXPECT_TRUE(has_label(prog, "DisjunctivePreFilterR"));
    auto rows = run_rows(std::move(prog));
    ASSERT_EQ(rows.size(), 3U);
    EXPECT_EQ(rows[0], Row({Value(int64_t{1}), Value(int64_t{0}),
                            Value(int64_t{10}), Value(int64_t{100})}));
    EXPECT_EQ(rows[1],
              Row({Value(int64_t{3}), Value(int64_t{7}), Value(), Value()}));
    EXPECT_EQ(rows[2], Row({Value(), Value(int64_t{9}), Value(), Value()}));
  }

  // 3. Throwing residual Ci is guarded by branch bit (does not throw when bit
  // is 0 on either side).
  {
    const std::vector<Row> lrows{
        Row({Value(int64_t{1}), Value(int64_t{1})}),
        Row({Value(int64_t{2}), Value(int64_t{0})}),
    };
    const std::vector<Row> rrows{
        Row({Value(int64_t{10}), Value(int64_t{1})}),
        Row({Value(int64_t{20}), Value(int64_t{2})}),
    };
    auto div_check = BinaryExpressionExp(
        BinaryExpressionExp(ConstantValueExp(Value(int64_t{1})),
                            BinaryOperation::kDivide, ColumnValueExp("l.c")),
        BinaryOperation::kEquals, ConstantValueExp(Value(int64_t{1})));
    auto pred = or_e(and_e(and_e(eq("l.a", 1), eq("r.b", 10)), div_check),
                     and_e(eq("l.a", 2), eq("r.b", 20)));
    auto prog = build_join(lrows, rrows, JoinKind::kInner, pred);
    ASSERT_SUCCESS(prog.GetStatus());
    EXPECT_TRUE(has_label(prog, "DisjunctiveMaskL"));
    auto rows = run_rows(std::move(prog));
    ASSERT_EQ(rows.size(), 2U);
    EXPECT_EQ(rows[0], Row({Value(int64_t{1}), Value(int64_t{1}),
                            Value(int64_t{10}), Value(int64_t{1})}));
    EXPECT_EQ(rows[1], Row({Value(int64_t{2}), Value(int64_t{0}),
                            Value(int64_t{20}), Value(int64_t{2})}));
  }

  // 4. Exclusions: ParameterSlot, non-total-only branches, and kReusable.
  {
    auto pred = or_e(and_e(eq("l.a", 1), eq("r.b", 10)),
                     and_e(eq("l.a", 2), eq("r.b", 20)));
    auto reusable =
        build_join({}, {}, JoinKind::kInner, pred, LambBinding::kReusable);
    ASSERT_SUCCESS(reusable.GetStatus());
    EXPECT_FALSE(has_label(reusable, "DisjunctiveMaskL"));

    auto with_param =
        or_e(and_e(BinaryExpressionExp(
                       ColumnValueExp("l.a"), BinaryOperation::kEquals,
                       std::make_shared<ParameterSlot>(0, Value(int64_t{1}))),
                   eq("r.b", 10)),
             and_e(eq("l.a", 2), eq("r.b", 20)));
    auto param_prog = build_join({}, {}, JoinKind::kInner, with_param);
    ASSERT_SUCCESS(param_prog.GetStatus());
    EXPECT_FALSE(has_label(param_prog, "DisjunctiveMaskL"));

    auto div_l = BinaryExpressionExp(
        BinaryExpressionExp(ConstantValueExp(Value(int64_t{1})),
                            BinaryOperation::kDivide, ColumnValueExp("l.c")),
        BinaryOperation::kEquals, ConstantValueExp(Value(int64_t{1})));
    auto div_r = BinaryExpressionExp(
        BinaryExpressionExp(ConstantValueExp(Value(int64_t{1})),
                            BinaryOperation::kDivide, ColumnValueExp("r.d")),
        BinaryOperation::kEquals, ConstantValueExp(Value(int64_t{1})));
    auto non_total = or_e(div_l, div_r);
    auto non_total_prog = build_join({}, {}, JoinKind::kInner, non_total);
    ASSERT_SUCCESS(non_total_prog.GetStatus());
    EXPECT_FALSE(has_label(non_total_prog, "DisjunctiveMaskL"));
    EXPECT_FALSE(has_label(non_total_prog, "DisjunctiveMaskR"));
  }
}

TEST(HighProgramTest, R11PreservesOrAndErrorOrdering) {
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create("high_r11_order_" + RandomString()));
  auto ctx = db->BeginReadOnlyContext();
  const Schema lschema("l", {Column(ColumnName("l", "a"), ValueType::kInt64),
                             Column(ColumnName("l", "c"), ValueType::kInt64)});
  const Schema rschema("r", {Column(ColumnName("r", "b"), ValueType::kInt64),
                             Column(ColumnName("r", "d"), ValueType::kInt64)});
  auto make_values = [](const Schema& sc, std::vector<Row> rows) {
    LambOp op;
    op.op = HighOp::kValues;
    op.schema = sc;
    op.attrs = std::make_shared<const std::vector<Row>>(std::move(rows));
    return op;
  };
  auto build_join = [&](std::vector<Row> lrows, std::vector<Row> rrows,
                        JoinKind kind, Expression pred) {
    HighProgram::Tail code;
    code.push_back(make_values(lschema, std::move(lrows)));
    code.push_back(make_values(rschema, std::move(rrows)));
    LambOp join;
    join.op = HighOp::kJoin;
    join.schema = lschema + rschema;
    join.inputs = {{0, {}, {}}, {1, {}, {}}};
    join.predicate = std::move(pred);
    auto meta = std::make_shared<HighJoin>();
    meta->kind = kind;
    meta->nested_loop = true;
    join.attrs = std::move(meta);
    code.push_back(std::move(join));
    return LambEditor(std::move(code), {}, LambBinding::kStatement).Finish();
  };
  auto has_label = [](const HighProgram& p, std::string_view label) {
    return std::ranges::any_of(
        p.Instructions(), [&](const LambOp& op) { return op.label == label; });
  };
  auto find_join = [](const HighProgram& p) -> const LambOp* {
    for (const LambOp& op : p.Instructions()) {
      if (op.op == HighOp::kJoin) return &op;
    }
    return nullptr;
  };
  auto split_or = [](const Expression& expr) {
    std::vector<Expression> out;
    std::vector<Expression> stack{expr};
    while (!stack.empty()) {
      Expression cur = std::move(stack.back());
      stack.pop_back();
      if (cur && cur->Type() == TypeTag::kBinaryExp &&
          cur->AsBinaryExpression().Op() == BinaryOperation::kOr) {
        stack.push_back(cur->AsBinaryExpression().Right());
        stack.push_back(cur->AsBinaryExpression().Left());
        continue;
      }
      out.push_back(std::move(cur));
    }
    return out;
  };
  auto run_exec = [&](HighProgram prog, std::vector<Row>* out) -> Status {
    HighQuery query{std::move(prog), {}, {}};
    PipelineGraph graph;
    RETURN_IF_FAIL(PipelineLowering::LowerHigh(query, ctx, &graph));
    PipelineExecutor exec(&ctx, std::move(graph));
    DataChunk batch;
    while (exec.NextBatch(&batch) > 0) {
      for (size_t i = 0; i < batch.Size(); ++i) out->push_back(batch.RowAt(i));
    }
    return exec.GetStatus();
  };
  auto eq = [](const char* col, int64_t v) {
    return BinaryExpressionExp(ColumnValueExp(col), BinaryOperation::kEquals,
                               ConstantValueExp(Value(v)));
  };
  auto and_e = [](Expression a, Expression b) {
    return BinaryExpressionExp(std::move(a), BinaryOperation::kAnd,
                               std::move(b));
  };
  auto or_e = [](Expression a, Expression b) {
    return BinaryExpressionExp(std::move(a), BinaryOperation::kOr,
                               std::move(b));
  };
  const Expression div_zero_l = BinaryExpressionExp(
      BinaryExpressionExp(ConstantValueExp(Value(int64_t{1})),
                          BinaryOperation::kDivide, ColumnValueExp("l.c")),
      BinaryOperation::kEquals, ConstantValueExp(Value(int64_t{1})));

  // (a) Throwing branch before pure branch in OR: throwing term stays first and
  // is not bypassed when the pure branch matches.
  {
    const Expression case_div = BinaryExpressionExp(
        ColumnValueExp("l.a"), BinaryOperation::kEquals,
        CaseExpressionExp(
            {{BinaryExpressionExp(ColumnValueExp("r.d"),
                                  BinaryOperation::kGreaterThan,
                                  ConstantValueExp(Value(int64_t{0}))),
              BinaryExpressionExp(ConstantValueExp(Value(int64_t{1})),
                                  BinaryOperation::kDivide,
                                  ConstantValueExp(Value(int64_t{0})))}},
            ConstantValueExp(Value(int64_t{1}))));
    const Expression pred = or_e(case_div, eq("l.c", 1));

    auto throw_prog = build_join({Row({Value(int64_t{2}), Value(int64_t{1})})},
                                 {Row({Value(int64_t{10}), Value(int64_t{1})})},
                                 JoinKind::kInner, pred);
    ASSERT_SUCCESS(throw_prog.GetStatus());
    EXPECT_TRUE(has_label(throw_prog, "DisjunctiveMaskL"));
    EXPECT_FALSE(has_label(throw_prog, "DisjunctivePreFilterL"));
    const LambOp* join_op = find_join(throw_prog);
    ASSERT_NE(join_op, nullptr);
    const auto disj = split_or(join_op->predicate);
    ASSERT_EQ(disj.size(), 2U);
    EXPECT_EQ(disj[0]->ToString(), case_div->ToString());

    std::vector<Row> out;
    const Status st = run_exec(std::move(throw_prog), &out);
    ASSERT_FALSE(st.ok());
    EXPECT_NE(st.GetMessage().find("zero"), std::string::npos)
        << st.GetMessage();

    auto ok_prog = build_join({Row({Value(int64_t{2}), Value(int64_t{1})}),
                               Row({Value(), Value(int64_t{1})})},
                              {Row({Value(int64_t{10}), Value(int64_t{0})})},
                              JoinKind::kInner, pred);
    ASSERT_SUCCESS(ok_prog.GetStatus());
    out.clear();
    ASSERT_SUCCESS(run_exec(std::move(ok_prog), &out));
    EXPECT_EQ(out.size(), 2U);
  }

  // (b) Consecutive pure runs before and after a throwing barrier merge within
  // each run without crossing the barrier.
  {
    const Expression pred = or_e(
        or_e(or_e(or_e(eq("l.a", 1), eq("l.a", 2)), div_zero_l), eq("l.a", 3)),
        eq("l.a", 4));

    auto short_prog = build_join({Row({Value(int64_t{1}), Value(int64_t{0})}),
                                  Row({Value(int64_t{2}), Value(int64_t{0})})},
                                 {Row({Value(int64_t{10}), Value(int64_t{0})})},
                                 JoinKind::kInner, pred);
    ASSERT_SUCCESS(short_prog.GetStatus());
    EXPECT_TRUE(has_label(short_prog, "DisjunctiveMaskL"));
    EXPECT_FALSE(has_label(short_prog, "DisjunctivePreFilterL"));
    const LambOp* join_op = find_join(short_prog);
    ASSERT_NE(join_op, nullptr);
    const auto disj = split_or(join_op->predicate);
    ASSERT_EQ(disj.size(), 3U);
    EXPECT_NE(disj[0]->ToString().find("3"), std::string::npos)
        << disj[0]->ToString();
    EXPECT_EQ(disj[1]->ToString(), div_zero_l->ToString());
    EXPECT_NE(disj[2]->ToString().find("24"), std::string::npos)
        << disj[2]->ToString();

    std::vector<Row> out;
    ASSERT_SUCCESS(run_exec(std::move(short_prog), &out));
    EXPECT_EQ(out.size(), 2U);

    auto throw_after_prog = build_join(
        {Row({Value(int64_t{3}), Value(int64_t{0})})},
        {Row({Value(int64_t{10}), Value(int64_t{0})})}, JoinKind::kInner, pred);
    ASSERT_SUCCESS(throw_after_prog.GetStatus());
    out.clear();
    const Status throw_st = run_exec(std::move(throw_after_prog), &out);
    ASSERT_FALSE(throw_st.ok());
    EXPECT_NE(throw_st.GetMessage().find("zero"), std::string::npos)
        << throw_st.GetMessage();

    auto match_after_prog = build_join(
        {Row({Value(int64_t{3}), Value(int64_t{2})}),
         Row({Value(), Value(int64_t{2})})},
        {Row({Value(int64_t{10}), Value(int64_t{0})})}, JoinKind::kInner, pred);
    ASSERT_SUCCESS(match_after_prog.GetStatus());
    out.clear();
    ASSERT_SUCCESS(run_exec(std::move(match_after_prog), &out));
    ASSERT_EQ(out.size(), 1U);
    EXPECT_EQ(out[0][0].value.int_value, 3);
  }

  // (c) Non-CanDiscard conjunct inside a branch skips single-side extraction
  // so NULL AND (1/0) and (1/0) AND FALSE still throw rather than collapsing.
  {
    const Expression left_then_div =
        or_e(and_e(eq("l.a", 1), div_zero_l), eq("l.a", 2));
    auto null_and_throw =
        build_join({Row({Value(), Value(int64_t{0})})},
                   {Row({Value(int64_t{10}), Value(int64_t{0})})},
                   JoinKind::kInner, left_then_div);
    ASSERT_SUCCESS(null_and_throw.GetStatus());
    EXPECT_FALSE(has_label(null_and_throw, "DisjunctivePreFilterL"));
    std::vector<Row> out;
    Status st = run_exec(std::move(null_and_throw), &out);
    ASSERT_FALSE(st.ok());
    EXPECT_NE(st.GetMessage().find("zero"), std::string::npos)
        << st.GetMessage();

    auto false_short =
        build_join({Row({Value(int64_t{2}), Value(int64_t{0})})},
                   {Row({Value(int64_t{10}), Value(int64_t{0})})},
                   JoinKind::kInner, left_then_div);
    ASSERT_SUCCESS(false_short.GetStatus());
    out.clear();
    ASSERT_SUCCESS(run_exec(std::move(false_short), &out));
    EXPECT_EQ(out.size(), 1U);

    const Expression div_then_left =
        or_e(and_e(div_zero_l, eq("l.a", 1)), eq("l.a", 2));
    auto throw_then_false =
        build_join({Row({Value(int64_t{2}), Value(int64_t{0})})},
                   {Row({Value(int64_t{10}), Value(int64_t{0})})},
                   JoinKind::kInner, div_then_left);
    ASSERT_SUCCESS(throw_then_false.GetStatus());
    EXPECT_FALSE(has_label(throw_then_false, "DisjunctivePreFilterL"));
    out.clear();
    st = run_exec(std::move(throw_then_false), &out);
    ASSERT_FALSE(st.ok());
    EXPECT_NE(st.GetMessage().find("zero"), std::string::npos)
        << st.GetMessage();

    // Right-side guard must not be extracted ahead of a throwing left term.
    const Expression div_then_right = or_e(and_e(div_zero_l, eq("r.b", 10)),
                                           and_e(eq("l.a", 2), eq("r.b", 20)));
    auto right_after_throw =
        build_join({Row({Value(int64_t{2}), Value(int64_t{0})})},
                   {Row({Value(int64_t{20}), Value(int64_t{0})})},
                   JoinKind::kInner, div_then_right);
    ASSERT_SUCCESS(right_after_throw.GetStatus());
    EXPECT_FALSE(has_label(right_after_throw, "DisjunctivePreFilterR"));
    out.clear();
    st = run_exec(std::move(right_after_throw), &out);
    ASSERT_FALSE(st.ok());
    EXPECT_NE(st.GetMessage().find("zero"), std::string::npos)
        << st.GetMessage();

    const Expression right_then_div = or_e(and_e(eq("r.b", 10), div_zero_l),
                                           and_e(eq("l.a", 2), eq("r.b", 20)));
    auto right_null_throw = build_join(
        {Row({Value(int64_t{2}), Value(int64_t{0})})},
        {Row({Value(), Value(int64_t{0})})}, JoinKind::kInner, right_then_div);
    ASSERT_SUCCESS(right_null_throw.GetStatus());
    EXPECT_FALSE(has_label(right_null_throw, "DisjunctivePreFilterR"));
    out.clear();
    st = run_exec(std::move(right_null_throw), &out);
    ASSERT_FALSE(st.ok());
    EXPECT_NE(st.GetMessage().find("zero"), std::string::npos)
        << st.GetMessage();

    // Throwing cross-side INT64 addition must not pre-filter NULL guard rows.
    const Expression overflow_branch = or_e(
        and_e(eq("l.a", 1), eq("r.b", 10)),
        and_e(and_e(eq("l.a", 2), eq("r.b", 20)),
              BinaryExpressionExp(BinaryExpressionExp(ColumnValueExp("l.c"),
                                                      BinaryOperation::kAdd,
                                                      ColumnValueExp("r.d")),
                                  BinaryOperation::kEquals,
                                  ConstantValueExp(Value(int64_t{100})))));
    auto ovf_prog =
        build_join({Row({Value(), Value(std::numeric_limits<int64_t>::max())})},
                   {Row({Value(int64_t{20}), Value(int64_t{1})})},
                   JoinKind::kInner, overflow_branch);
    ASSERT_SUCCESS(ovf_prog.GetStatus());
    EXPECT_FALSE(has_label(ovf_prog, "DisjunctivePreFilterL"));
    EXPECT_FALSE(has_label(ovf_prog, "DisjunctivePreFilterR"));
    out.clear();
    st = run_exec(std::move(ovf_prog), &out);
    ASSERT_FALSE(st.ok());
  }

  // (d) Pure cross-side residual and total q58-like safe_add residuals (modeled
  // in ResolveFnSB by ea7973cd6) both emit masks and pre-filters safely, even
  // when safe_add overflows on a surviving or pre-filtered row.
  {
    const Expression pure_cross =
        or_e(and_e(eq("l.a", 1), eq("r.b", 10)),
             and_e(and_e(eq("l.a", 2), eq("r.b", 20)),
                   BinaryExpressionExp(ColumnValueExp("l.c"),
                                       BinaryOperation::kLessThanEquals,
                                       ColumnValueExp("r.d"))));
    auto pure_prog = build_join({Row({Value(int64_t{1}), Value(int64_t{5})}),
                                 Row({Value(int64_t{2}), Value(int64_t{8})})},
                                {Row({Value(int64_t{10}), Value(int64_t{1})}),
                                 Row({Value(int64_t{20}), Value(int64_t{9})})},
                                JoinKind::kInner, pure_cross);
    ASSERT_SUCCESS(pure_prog.GetStatus());
    EXPECT_NE(pure_prog.Explain().find("lamb:R11=1"), std::string::npos)
        << pure_prog.Explain();
    EXPECT_TRUE(has_label(pure_prog, "DisjunctiveMaskL"));
    EXPECT_TRUE(has_label(pure_prog, "DisjunctiveMaskR"));
    EXPECT_TRUE(has_label(pure_prog, "DisjunctivePreFilterL"));
    EXPECT_TRUE(has_label(pure_prog, "DisjunctivePreFilterR"));
    EXPECT_TRUE(has_label(pure_prog, "DisjunctiveUnmask"));
    std::vector<Row> out;
    ASSERT_SUCCESS(run_exec(std::move(pure_prog), &out));
    EXPECT_EQ(out.size(), 2U);

    constexpr int64_t kMaxI = std::numeric_limits<int64_t>::max();
    const Expression safe_cmp = BinaryExpressionExp(
        ColumnValueExp("l.c"), BinaryOperation::kLessThanEquals,
        FunctionCallExp("safe_add", {ColumnValueExp("r.d"),
                                     ConstantValueExp(Value(int64_t{2}))}));
    const Expression safe_or =
        or_e(BinaryExpressionExp(ColumnValueExp("l.c"),
                                 BinaryOperation::kGreaterThan,
                                 ConstantValueExp(Value(kMaxI - 2))),
             safe_cmp);
    const Expression pred =
        or_e(and_e(eq("l.a", 1), eq("r.b", 10)),
             and_e(and_e(eq("l.a", 2), eq("r.b", 20)), safe_or));
    auto prog = build_join({Row({Value(), Value(int64_t{5})}),
                            Row({Value(int64_t{1}), Value(int64_t{5})}),
                            Row({Value(int64_t{2}), Value(int64_t{10})})},
                           {Row({Value(int64_t{10}), Value(int64_t{1})}),
                            Row({Value(int64_t{20}), Value(int64_t{9})}),
                            Row({Value(int64_t{20}), Value(kMaxI)})},
                           JoinKind::kInner, pred);
    ASSERT_SUCCESS(prog.GetStatus());
    EXPECT_NE(prog.Explain().find("lamb:R11=1"), std::string::npos)
        << prog.Explain();
    EXPECT_TRUE(has_label(prog, "DisjunctiveMaskL"));
    EXPECT_TRUE(has_label(prog, "DisjunctiveMaskR"));
    EXPECT_TRUE(has_label(prog, "DisjunctivePreFilterL"));
    EXPECT_TRUE(has_label(prog, "DisjunctivePreFilterR"));
    EXPECT_TRUE(has_label(prog, "DisjunctiveUnmask"));
    out.clear();
    ASSERT_SUCCESS(run_exec(std::move(prog), &out));
    EXPECT_EQ(out.size(), 2U);
  }
}

TEST(HighProgramTest, R3ExtBoundsNullnessLengthAndLeftToRightAnd) {
  const Schema schema("t", {Column(ColumnName("t", "i"), ValueType::kInt64),
                            Column(ColumnName("t", "d"), ValueType::kDate),
                            Column(ColumnName("t", "f"), ValueType::kDouble),
                            Column(ColumnName("t", "n"), ValueType::kNumeric),
                            Column(ColumnName("t", "s"), ValueType::kVarChar),
                            Column(ColumnName("t", "tm"), ValueType::kTime)});
  auto make_prog = [&](std::vector<Expression> filters) {
    HighProgram::Tail code;
    LambOp src;
    src.op = HighOp::kValues;
    src.schema = schema;
    src.attrs = std::make_shared<const std::vector<Row>>();
    code.push_back(std::move(src));
    for (auto& pred : filters) {
      LambOp f;
      f.op = HighOp::kFilter;
      f.schema = schema;
      f.predicate = std::move(pred);
      f.inputs = {{code.size() - 1, {}, {}}};
      code.push_back(std::move(f));
    }
    return HighProgram(std::move(code));
  };
  auto cmp = [](const char* col, BinaryOperation op, Value v) {
    return BinaryExpressionExp(ColumnValueExp(col), op, ConstantValueExp(v));
  };
  using Op = BinaryOperation;

  // DATE & TIME closed bounds + IS NOT NULL implied.
  {
    const auto p =
        make_prog({cmp("t.d", Op::kGreaterThanEquals, Value::DateFromDays(100)),
                   cmp("t.d", Op::kGreaterThanEquals, Value::DateFromDays(50)),
                   cmp("t.tm", Op::kEquals, Value::TimeFromNanos(500)),
                   UnaryExpressionExp(ColumnValueExp("t.tm"),
                                      UnaryOperation::kIsNotNull)});
    ASSERT_SUCCESS(p.GetStatus());
    EXPECT_NE(p.Explain().find("R3=removed"), std::string::npos) << p.Explain();
    EXPECT_TRUE(p.Instructions()[2].reduced_filter);
    EXPECT_FALSE(p.Instructions()[2].predicate);
    EXPECT_TRUE(p.Instructions()[4].reduced_filter);
    EXPECT_FALSE(p.Instructions()[4].predicate);
  }

  // DOUBLE finite bounds with -0.0 == +0.0 and NaN ignored.
  {
    const auto p = make_prog({cmp("t.f", Op::kGreaterThanEquals, Value(-0.0)),
                              cmp("t.f", Op::kGreaterThanEquals, Value(0.0))});
    ASSERT_SUCCESS(p.GetStatus());
    EXPECT_TRUE(p.Instructions()[2].reduced_filter);
    EXPECT_FALSE(p.Instructions()[2].predicate);

    const auto nan_p =
        make_prog({cmp("t.f", Op::kEquals,
                       Value(std::numeric_limits<double>::quiet_NaN())),
                   cmp("t.f", Op::kGreaterThan, Value(0.0))});
    ASSERT_SUCCESS(nan_p.GetStatus());
    EXPECT_FALSE(nan_p.Instructions()[2].reduced_filter);

    const auto contra = make_prog({cmp("t.f", Op::kEquals, Value(0.0)),
                                   cmp("t.f", Op::kGreaterThan, Value(0.0))});
    ASSERT_SUCCESS(contra.GetStatus());
    ASSERT_TRUE(contra.Instructions()[2].reduced_filter);
    EXPECT_TRUE(contra.Instructions()[2].reduced_filter->contradiction);
  }

  // NUMERIC exact bounds across scales.
  {
    const auto p = make_prog({cmp("t.n", Op::kGreaterThan,
                                  Value::Numeric(Numeric128::FromInt64(10))),
                              cmp("t.n", Op::kGreaterThanEquals,
                                  Value::Numeric(Numeric128::FromInt64(5)))});
    ASSERT_SUCCESS(p.GetStatus());
    EXPECT_TRUE(p.Instructions()[2].reduced_filter);
    EXPECT_FALSE(p.Instructions()[2].predicate);
  }

  // String length bounds (byte_length vs char_length stay separate).
  {
    auto blen = [](const char* col) {
      return FunctionCallExp("byte_length", {ColumnValueExp(col)});
    };
    auto clen = [](const char* col) {
      return FunctionCallExp("char_length", {ColumnValueExp(col)});
    };
    const auto same =
        make_prog({BinaryExpressionExp(blen("t.s"), Op::kGreaterThanEquals,
                                       ConstantValueExp(Value(int64_t{8}))),
                   BinaryExpressionExp(blen("t.s"), Op::kGreaterThan,
                                       ConstantValueExp(Value(int64_t{3})))});
    ASSERT_SUCCESS(same.GetStatus());
    EXPECT_TRUE(same.Instructions()[2].reduced_filter);
    EXPECT_FALSE(same.Instructions()[2].predicate);

    const auto diff =
        make_prog({BinaryExpressionExp(blen("t.s"), Op::kGreaterThanEquals,
                                       ConstantValueExp(Value(int64_t{8}))),
                   BinaryExpressionExp(clen("t.s"), Op::kGreaterThan,
                                       ConstantValueExp(Value(int64_t{3})))});
    ASSERT_SUCCESS(diff.GetStatus());
    EXPECT_FALSE(diff.Instructions()[2].reduced_filter);
  }

  // Left-to-right within AND: drops redundant trailing conjunct; preserves
  // prior throwing conjunct on contradiction.
  {
    const auto l2r = make_prog({BinaryExpressionExp(
        cmp("t.i", Op::kGreaterThan, Value(int64_t{10})), Op::kAnd,
        cmp("t.i", Op::kGreaterThan, Value(int64_t{5})))});
    ASSERT_SUCCESS(l2r.GetStatus());
    ASSERT_TRUE(l2r.Instructions()[1].reduced_filter);
    EXPECT_FALSE(l2r.Instructions()[1].reduced_filter->contradiction);
    EXPECT_NE(l2r.Explain().find("R3=partial"), std::string::npos)
        << l2r.Explain();

    auto throwing = BinaryExpressionExp(
        BinaryExpressionExp(ConstantValueExp(Value(int64_t{1})), Op::kDivide,
                            ColumnValueExp("t.i")),
        Op::kEquals, ConstantValueExp(Value(int64_t{1})));
    const auto keep_err = make_prog({BinaryExpressionExp(
        throwing, Op::kAnd,
        BinaryExpressionExp(cmp("t.i", Op::kGreaterThan, Value(int64_t{10})),
                            Op::kAnd,
                            cmp("t.i", Op::kLessThan, Value(int64_t{5}))))});
    ASSERT_SUCCESS(keep_err.GetStatus());
    EXPECT_FALSE(keep_err.Instructions()[1].reduced_filter &&
                 keep_err.Instructions()[1].reduced_filter->contradiction);
  }

  // Nullable byte_length(s) != -1 must NOT drop (NULL rows evaluate to NULL),
  // whereas s IS NOT NULL AND byte_length(s) != -1 may drop the length check.
  {
    auto blen_ne_neg = BinaryExpressionExp(
        FunctionCallExp("byte_length", {ColumnValueExp("t.s")}), Op::kNotEquals,
        ConstantValueExp(Value(int64_t{-1})));
    const auto nullable = make_prog({blen_ne_neg});
    ASSERT_SUCCESS(nullable.GetStatus());
    EXPECT_FALSE(nullable.Instructions()[1].reduced_filter);

    const auto non_null = make_prog({BinaryExpressionExp(
        UnaryExpressionExp(ColumnValueExp("t.s"), UnaryOperation::kIsNotNull),
        Op::kAnd, blen_ne_neg)});
    ASSERT_SUCCESS(non_null.GetStatus());
    ASSERT_TRUE(non_null.Instructions()[1].reduced_filter);
    EXPECT_FALSE(non_null.Instructions()[1].reduced_filter->contradiction);
    EXPECT_NE(non_null.Explain().find("R3=partial"), std::string::npos)
        << non_null.Explain();
  }

  // ParameterSlot placeholders must never leak into R3 bounds/prior.
  {
    auto param_gt = BinaryExpressionExp(
        ColumnValueExp("t.i"), Op::kGreaterThan,
        std::make_shared<ParameterSlot>(0, Value(int64_t{0})));
    const auto p = make_prog({BinaryExpressionExp(
        param_gt, Op::kAnd, cmp("t.i", Op::kGreaterThan, Value(int64_t{-1})))});
    ASSERT_SUCCESS(p.GetStatus());
    EXPECT_FALSE(p.Instructions()[1].reduced_filter);
  }
}

TEST(HighProgramTest, R2ElidesExactConstantsAndPreservesOuterAndSpecialTypes) {
  const Schema schema("t", {Column(ColumnName("t", "i"), ValueType::kInt64),
                            Column(ColumnName("t", "d"), ValueType::kDate),
                            Column(ColumnName("t", "tm"), ValueType::kTime),
                            Column(ColumnName("t", "f"), ValueType::kDouble),
                            Column(ColumnName("t", "s"), ValueType::kVarChar)});
  const std::vector<Row> rows{
      Row({Value(int64_t{7}), Value::DateFromDays(10), Value::TimeFromNanos(5),
           Value(-0.0), Value("Abc")}),
      Row({Value(int64_t{8}), Value::DateFromDays(10), Value::TimeFromNanos(5),
           Value(1.0), Value("xyz")}),
  };
  auto eq = [](const char* col, Value v) {
    return BinaryExpressionExp(ColumnValueExp(col), BinaryOperation::kEquals,
                               ConstantValueExp(std::move(v)));
  };
  auto make_stmt = [&](Expression pred,
                       LambBinding binding = LambBinding::kStatement) {
    HighProgram::Tail code;
    LambOp src;
    src.op = HighOp::kValues;
    src.schema = schema;
    src.attrs = std::make_shared<const std::vector<Row>>(rows);
    code.push_back(std::move(src));
    LambOp flt;
    flt.op = HighOp::kFilter;
    flt.schema = schema;
    flt.predicate = std::move(pred);
    flt.inputs = {{0, {}, {}}};
    code.push_back(std::move(flt));
    LambOp map;
    map.op = HighOp::kMap;
    map.schema = Schema(
        "out",
        {Column("a", ValueType::kInt64), Column("b", ValueType::kInt64),
         Column("d", ValueType::kDate), Column("tm", ValueType::kTime),
         Column("f", ValueType::kDouble), Column("s", ValueType::kVarChar)});
    map.columns = {
        {"a", ColumnValueExp("t.i")},
        {"b", BinaryExpressionExp(ColumnValueExp("t.i"), BinaryOperation::kAdd,
                                  ConstantValueExp(Value(int64_t{1})))},
        {"d", ColumnValueExp("t.d")},
        {"tm", ColumnValueExp("t.tm")},
        {"f", ColumnValueExp("t.f")},
        {"s", ColumnValueExp("t.s")}};
    map.inputs = {{1, {}, {}}};
    code.push_back(std::move(map));
    return LambEditor(std::move(code), {}, binding).Finish();
  };

  auto pred = BinaryExpressionExp(
      BinaryExpressionExp(
          BinaryExpressionExp(eq("t.i", Value(int64_t{7})),
                              BinaryOperation::kAnd,
                              eq("t.d", Value::DateFromDays(10))),
          BinaryOperation::kAnd,
          BinaryExpressionExp(eq("t.tm", Value::TimeFromNanos(5)),
                              BinaryOperation::kAnd, eq("t.f", Value(0.0)))),
      BinaryOperation::kAnd, eq("t.s", Value("Abc")));
  auto prog = make_stmt(pred);
  ASSERT_SUCCESS(prog.GetStatus());
  const auto& map_op = prog.Instructions()[2];
  ASSERT_EQ(map_op.columns[0].expression->Type(), TypeTag::kConstantValue);
  EXPECT_EQ(map_op.columns[0].expression->AsConstantValue().GetValue(),
            Value(int64_t{7}));
  ASSERT_EQ(map_op.columns[2].expression->Type(), TypeTag::kConstantValue);
  ASSERT_EQ(map_op.columns[3].expression->Type(), TypeTag::kConstantValue);
  // DOUBLE (-0.0/+0.0) and VARCHAR (collation case) must stay column reads.
  EXPECT_EQ(map_op.columns[4].expression->Type(), TypeTag::kColumnValue);
  EXPECT_EQ(map_op.columns[5].expression->Type(), TypeTag::kColumnValue);
  // Upstream t.i/t.d/t.tm are no longer required by the kMap edge.
  EXPECT_EQ(map_op.inputs[0].required[0], 0U);
  EXPECT_EQ(map_op.inputs[0].required[1], 0U);
  EXPECT_EQ(map_op.inputs[0].required[2], 0U);
  EXPECT_NE(map_op.inputs[0].required[3], 0U);
  EXPECT_NE(map_op.inputs[0].required[4], 0U);

  // Reusable imports are preserved untouched.
  auto reusable = make_stmt(pred, LambBinding::kReusable);
  ASSERT_SUCCESS(reusable.GetStatus());
  EXPECT_EQ(reusable.Instructions()[2].columns[0].expression->Type(),
            TypeTag::kColumnValue);

  // Execute rewritten statement program and verify exact output row.
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create("high_r2_" + RandomString()));
  auto ctx = db->BeginReadOnlyContext();
  HighQuery query{std::move(prog), {}, {}};
  PipelineGraph graph;
  ASSERT_SUCCESS(PipelineLowering::LowerHigh(query, ctx, &graph));
  PipelineExecutor exec(&ctx, std::move(graph));
  DataChunk batch;
  std::vector<Row> out;
  while (exec.NextBatch(&batch)) {
    for (size_t r = 0; r < batch.Size(); ++r) out.push_back(batch.RowAt(r));
  }
  ASSERT_SUCCESS(exec.GetStatus());
  ASSERT_EQ(out.size(), 1U);
  EXPECT_EQ(out[0][0], Value(int64_t{7}));
  EXPECT_EQ(out[0][1], Value(int64_t{8}));
  EXPECT_EQ(out[0][2], Value::DateFromDays(10));
  EXPECT_EQ(out[0][3], Value::TimeFromNanos(5));
  EXPECT_TRUE(std::signbit(out[0][4].value.double_value));
}

TEST(HighProgramTest,
     ResidualCallTileEmissionCoversCategoriesAndValidatesContract) {
  const Schema schema(
      "t",
      {Column("x", ValueType::kInt64), Column("s", ValueType::kVarChar),
       Column("d", ValueType::kDate), Column("origin", ValueType::kDate),
       Column("ts", ValueType::kTimestamp), Column("j", ValueType::kVarChar),
       Column("a", ValueType::kArray), Column("pat", ValueType::kVarChar)});
  const auto x = ColumnValueExp("t.x");
  const auto s = ColumnValueExp("t.s");
  const auto d = ColumnValueExp("t.d");
  const auto origin = ColumnValueExp("t.origin");
  const auto ts = ColumnValueExp("t.ts");
  const auto j = ColumnValueExp("t.j");
  const auto a = ColumnValueExp("t.a");
  const auto pat = ColumnValueExp("t.pat");
  const std::vector<NamedExpression> columns{
      {"sha", FunctionCallExp("sha256", {s})},
      {"u64", FunctionCallExp("bit_cast_to_uint64", {x})},
      {"col_ci",
       FunctionCallExp("collate", {s, ConstantValueExp(Value("und:ci"))})},
      {"pi_v", FunctionCallExp("pi", {})},
      {"um", FunctionCallExp("unix_micros", {ts})},
      {"d_add",
       FunctionCallExp("date_add",
                       {d, std::make_shared<IntervalExpression>(3, "day")})},
      {"d_add_raw",
       FunctionCallExp("date_add", {d, std::make_shared<IntervalExpression>(
                                           0, "day", "3")})},
      {"d_bucket",
       FunctionCallExp(
           "date_bucket",
           {d, std::make_shared<IntervalExpression>(7, "day"), origin})},
      {"wk_mon", FunctionCallExp("extract_week(monday)", {d})},
      {"pj", FunctionCallExp("parse_json", {s})},
      {"j_ext", FunctionCallExp("json_extract_scalar",
                                {j, ConstantValueExp(Value("$.a"))})},
      {"alen", FunctionCallExp("array_length", {a})},
      {"acat", FunctionCallExp("array_concat", {a, a})},
      {"re_all", FunctionCallExp("regexp_extract_all", {s, pat})},
      {"rv", FunctionCallExp("rand", {})},
      {"ev", FunctionCallExp("error", {s})},
  };
  const auto input_plan =
      std::make_shared<ValuesPlan>(schema, std::vector<Row>{});
  const auto proj_plan = std::make_shared<ProjectionPlan>(input_plan, columns);

  auto high = ImportHigh(proj_plan);

  ASSERT_SUCCESS(high.GetStatus());
  const auto code = high.Instructions();
  ASSERT_EQ(code.size(), 2U);
  const auto stage = code[1].ProjectionStage();
  ASSERT_TRUE(stage);
  EXPECT_TRUE(stage->items.empty());
  EXPECT_FALSE(stage->HasFusedFilter());
  ASSERT_EQ(stage->tile_calls.size(), columns.size());
  EXPECT_TRUE(stage->stage_program.Valid());
  EXPECT_TRUE(stage->stage_program.ValidFor(nullptr, {}));
  EXPECT_FALSE(stage->stage_program.CanSinkErrors());
  EXPECT_FALSE(stage->stage_program.regions.empty());

  const auto explain = high.Explain();
  EXPECT_NE(explain.find("call_tile=16"), std::string::npos);
  EXPECT_NE(explain.find("barrier=per_lane"), std::string::npos);
  EXPECT_EQ(explain.find("guard=flat_"), std::string::npos);

  EXPECT_EQ(stage->tile_calls[0].id, ScalarFunctionId::kSha256);
  EXPECT_EQ(stage->tile_calls[0].arity, 1U);
  EXPECT_EQ(stage->tile_calls[0].inputs, (std::vector<size_t>{1}));

  EXPECT_EQ(stage->tile_calls[3].id, ScalarFunctionId::kPi);
  EXPECT_EQ(stage->tile_calls[3].arity, 0U);
  EXPECT_TRUE(stage->tile_calls[3].inputs.empty());

  EXPECT_EQ(stage->tile_calls[5].id, ScalarFunctionId::kDateAdd);
  EXPECT_EQ(stage->tile_calls[5].arity, 1U);
  EXPECT_TRUE(stage->tile_calls[5].const_interval);
  EXPECT_FALSE(stage->tile_calls[5].has_interval_raw_amount);
  EXPECT_EQ(stage->tile_calls[5].interval_unit, "day");
  EXPECT_EQ(stage->tile_calls[5].interval_amount, 3);

  EXPECT_EQ(stage->tile_calls[6].id, ScalarFunctionId::kDateAdd);
  EXPECT_TRUE(stage->tile_calls[6].const_interval);
  EXPECT_TRUE(stage->tile_calls[6].has_interval_raw_amount);
  EXPECT_EQ(stage->tile_calls[6].interval_raw_amount, "3");

  EXPECT_EQ(stage->tile_calls[7].id, ScalarFunctionId::kDateBucket);
  EXPECT_EQ(stage->tile_calls[7].arity, 2U);
  EXPECT_EQ(stage->tile_calls[7].inputs, (std::vector<size_t>{2, 3}));

  EXPECT_EQ(stage->tile_calls[8].id, ScalarFunctionId::kExtractWeekWithParam);
  EXPECT_EQ(stage->tile_calls[8].function_name, "extract_week(monday)");
  EXPECT_EQ(stage->tile_calls[8].arity, 1U);

  EXPECT_EQ(stage->tile_calls[12].id, ScalarFunctionId::kArrayConcat);
  EXPECT_EQ(stage->tile_calls[12].arity, 2U);
  EXPECT_EQ(stage->tile_calls[12].inputs, (std::vector<size_t>{6}));

  EXPECT_EQ(stage->tile_calls[14].id, ScalarFunctionId::kRand);
  EXPECT_EQ(stage->tile_calls[14].arity, 0U);
  EXPECT_EQ(stage->tile_calls[15].id, ScalarFunctionId::kError);
  EXPECT_EQ(stage->tile_calls[15].arity, 1U);

  const auto filter_plan = std::make_shared<SelectionPlan>(
      input_plan,
      BinaryExpressionExp(x, BinaryOperation::kGreaterThan,
                          ConstantValueExp(Value(int64_t{0}))),
      input_plan->GetStats());
  const auto mixed_plan = std::make_shared<ProjectionPlan>(
      filter_plan,
      std::vector<NamedExpression>{
          {"x1", BinaryExpressionExp(x, BinaryOperation::kAdd,
                                     ConstantValueExp(Value(int64_t{1})))},
          {"pj", FunctionCallExp("parse_json", {s})}});
  auto mixed = ImportHigh(mixed_plan);
  ASSERT_SUCCESS(mixed.GetStatus());
  const auto mcode = mixed.Instructions();
  const auto mstage = mcode.back().ProjectionStage();
  ASSERT_TRUE(mstage);
  ASSERT_EQ(mstage->items.size(), 1U);
  ASSERT_EQ(mstage->tile_calls.size(), 1U);
  EXPECT_FALSE(mstage->HasFusedFilter());
  EXPECT_FALSE(mstage->stage_program.CanSinkErrors());
  const LambScalar* projs[] = {&mstage->items[0].program};
  EXPECT_TRUE(mstage->stage_program.ValidFor(nullptr, projs));

  HighProgram::Tail bad_barrier(mcode.begin(), mcode.end());
  auto post_loop = std::make_shared<LambProjectionStage>(*mstage);
  post_loop->stage_program.ops.back().aux =
      static_cast<uint32_t>(StageProgram::BarrierMode::kPostLoop);
  bad_barrier.back().Stage()->attrs = post_loop;
  EXPECT_FALSE(VerifyLamb(bad_barrier, mixed.Output()).ok());

  HighProgram::Tail bad_id(mcode.begin(), mcode.end());
  auto wrong_tile = std::make_shared<LambProjectionStage>(*mstage);
  for (auto& op : wrong_tile->stage_program.ops) {
    if (op.kind == StageProgram::OpKind::kCallTile) {
      op.scalar_id = static_cast<uint32_t>(ScalarFunctionId::kMd5);
    }
  }
  bad_id.back().Stage()->attrs = wrong_tile;
  EXPECT_FALSE(VerifyLamb(bad_id, mixed.Output()).ok());

  HighProgram::Tail bad_desc(mcode.begin(), mcode.end());
  auto dropped = std::make_shared<LambProjectionStage>(*mstage);
  dropped->tile_calls.pop_back();
  bad_desc.back().Stage()->attrs = dropped;
  EXPECT_FALSE(VerifyLamb(bad_desc, mixed.Output()).ok());
}

TEST(HighProgramTest,
     ResidualCallTileRejectsControlStructBetweenNestedAndDynamicArgs) {
  const Schema schema(
      "t", {Column("x", ValueType::kInt64), Column("s", ValueType::kVarChar),
            Column("d", ValueType::kDate)});
  const auto x = ColumnValueExp("t.x");
  const auto s = ColumnValueExp("t.s");
  const auto d = ColumnValueExp("t.d");
  const auto one = ConstantValueExp(Value(int64_t{1}));

  for (const char* name : {"coalesce", "if", "iferror", "ifnull", "iserror",
                           "nullif", "nulliferror"}) {
    EXPECT_FALSE(LambProjectionStage::MatchTileCall(
        0, FunctionCallExp(name, {x}), schema))
        << name;
  }
  EXPECT_FALSE(LambProjectionStage::MatchTileCall(
      0, FunctionCallExp("__row_struct", {ConstantValueExp(Value("r"))}),
      schema));
  EXPECT_FALSE(LambProjectionStage::MatchTileCall(
      0, FunctionCallExp("__between", {x, one, one}), schema));
  EXPECT_FALSE(LambProjectionStage::MatchTileCall(
      0, FunctionCallExp("parse_json", {FunctionCallExp("concat", {s, s})}),
      schema));
  EXPECT_FALSE(LambProjectionStage::MatchTileCall(
      0, FunctionCallExp("date_add", {d, x}), schema));
  EXPECT_FALSE(LambProjectionStage::MatchTileCall(
      0,
      FunctionCallExp("error",
                      {std::make_shared<ParameterSlot>(0, Value("boom"))}),
      schema));
}

TEST(HighProgramTest, ResidualCallTileSpecsMatchAstAndRespectMaskErrorsAndE2E) {
  const Schema schema(
      "t", {Column("x", ValueType::kInt64), Column("s", ValueType::kVarChar),
            Column("d", ValueType::kDate), Column("origin", ValueType::kDate),
            Column("a", ValueType::kArray)});
  const auto x = ColumnValueExp("t.x");
  const auto s = ColumnValueExp("t.s");
  const auto d = ColumnValueExp("t.d");
  const auto origin = ColumnValueExp("t.origin");
  const auto a = ColumnValueExp("t.a");
  const std::vector<NamedExpression> columns{
      {"d_add",
       FunctionCallExp("date_add",
                       {d, std::make_shared<IntervalExpression>(3, "day")})},
      {"d_bucket",
       FunctionCallExp(
           "date_bucket",
           {d, std::make_shared<IntervalExpression>(7, "day"), origin})},
      {"wk_mon", FunctionCallExp("extract_week(monday)", {d})},
      {"sha", FunctionCallExp("sha256", {s})},
      {"u64", FunctionCallExp("bit_cast_to_uint64", {x})},
      {"pj", FunctionCallExp("parse_json", {s})},
      {"alen", FunctionCallExp("array_length", {a})},
      {"ev", FunctionCallExp("error", {s})},
      {"rv", FunctionCallExp("rand", {})},
  };
  const auto plan = std::make_shared<ProjectionPlan>(
      std::make_shared<ValuesPlan>(schema, std::vector<Row>{}), columns);

  auto high = ImportHigh(plan);
  ASSERT_SUCCESS(high.GetStatus());
  const auto stage = high.Instructions().back().ProjectionStage();
  ASSERT_TRUE(stage);
  ASSERT_EQ(stage->tile_calls.size(), columns.size());

  auto spec_from = [](const LambTileCall& tc) {
    TileBuiltinSpec spec{};
    if (!tc.function_name.empty()) {
      spec.function_name = tc.function_name.c_str();
    }
    if (!tc.interval_unit.empty()) {
      spec.interval_unit = tc.interval_unit.c_str();
      if (tc.has_interval_raw_amount) {
        spec.interval_raw_amount = tc.interval_raw_amount.c_str();
      } else if (tc.const_interval) {
        spec.interval_amount = tc.interval_amount;
        spec.flags = kTileSpecConstInterval;
      }
    }
    return spec;
  };

  LambStageArena arena;
  const uint64_t active = 0b101ULL;  // rows 0 and 2 active, row 1 inactive.

  // DATE_ADD (const interval) + trailing bits scrubbed.
  {
    const auto& tc = stage->tile_calls[0];
    const TileBuiltinSpec spec = spec_from(tc);
    std::array<int64_t, 3> days{20'000, 20'001, 20'002};
    uint64_t in_null = 0b100ULL;
    TileColView dv{.data = days.data(),
                   .null_bitmap = &in_null,
                   .type = ValueType::kDate,
                   .encoding = TileColEncoding::kInt64};
    std::array<int64_t, 3> out_days{-1, -1, -1};
    uint64_t out_null = ~uint64_t{0};
    uint64_t err = ~uint64_t{0};
    TileColOut out{.data = out_days.data(),
                   .null_bitmap = &out_null,
                   .type = ValueType::kDate,
                   .encoding = TileColEncoding::kInt64};
    Status first_err = Status::kSuccess;

    ASSERT_EQ(TinylambCallBuiltinTileWithSpec(tc.id, &spec, &dv, tc.arity,
                                              &active, 3, &out, &err, &arena,
                                              nullptr, &first_err),
              kTileBuiltinOk);

    EXPECT_TRUE(first_err.ok());
    EXPECT_EQ(err, 0U);
    EXPECT_EQ(out_null,
              0b110ULL);  // inactive row 1 + NULL row 2; bits>=3 zero.
    auto ast = columns[0].expression->TryEvaluate(
        Row({Value(0), Value(""), Value::DateFromDays(days[0]), Value(),
             Value()}),
        schema);
    ASSERT_TRUE(ast.HasValue());
    EXPECT_EQ(out_days[0], ast.Value().AsDateDays());
  }

  // Lazy malformed const-interval never fails when active_mask == 0.
  {
    const auto& tc = stage->tile_calls[0];
    TileBuiltinSpec bad_spec = spec_from(tc);
    bad_spec.interval_raw_amount = "not-a-number";
    int64_t day = 20'000;
    TileColView dv{.data = &day,
                   .type = ValueType::kDate,
                   .encoding = TileColEncoding::kInt64};
    int64_t out_day = 0;
    uint64_t zero_active = 0;
    uint64_t out_null = 0;
    uint64_t err = 0;
    TileColOut out{.data = &out_day,
                   .null_bitmap = &out_null,
                   .type = ValueType::kDate,
                   .encoding = TileColEncoding::kInt64};

    ASSERT_EQ(TinylambCallBuiltinTileWithSpec(tc.id, &bad_spec, &dv, tc.arity,
                                              &zero_active, 1, &out, &err,
                                              &arena, nullptr, nullptr),
              kTileBuiltinOk);
    EXPECT_EQ(err, 0U);
    EXPECT_EQ(out_null, 1U);
  }

  // EXTRACT_WEEK(MONDAY) and DATE_BUCKET(d, INTERVAL 7 DAY, origin) match AST.
  {
    const auto& b_tc = stage->tile_calls[1];
    const TileBuiltinSpec b_spec = spec_from(b_tc);
    int64_t day = 20'010;
    int64_t orig = 19'723;
    std::array<TileColView, 2> b_args{
        TileColView{.data = &day,
                    .type = ValueType::kDate,
                    .encoding = TileColEncoding::kInt64},
        TileColView{.data = &orig,
                    .type = ValueType::kDate,
                    .encoding = TileColEncoding::kInt64},
    };
    int64_t b_out_val = 0;
    uint64_t out_null = 0, err = 0;
    TileColOut b_out{.data = &b_out_val,
                     .null_bitmap = &out_null,
                     .type = ValueType::kDate,
                     .encoding = TileColEncoding::kInt64};
    ASSERT_EQ(TinylambCallBuiltinTileWithSpec(b_tc.id, &b_spec, b_args.data(),
                                              b_tc.arity, nullptr, 1, &b_out,
                                              &err, &arena, nullptr, nullptr),
              kTileBuiltinOk);
    auto b_ast = columns[1].expression->TryEvaluate(
        Row({Value(0), Value(""), Value::DateFromDays(day),
             Value::DateFromDays(orig), Value()}),
        schema);
    ASSERT_TRUE(b_ast.HasValue());
    EXPECT_EQ(b_out_val, b_ast.Value().AsDateDays());

    const auto& w_tc = stage->tile_calls[2];
    const TileBuiltinSpec w_spec = spec_from(w_tc);
    int64_t w_out_val = 0;
    TileColOut w_out{.data = &w_out_val,
                     .null_bitmap = &out_null,
                     .type = ValueType::kInt64,
                     .encoding = TileColEncoding::kInt64};
    ASSERT_EQ(TinylambCallBuiltinTileWithSpec(w_tc.id, &w_spec, &b_args[0],
                                              w_tc.arity, nullptr, 1, &w_out,
                                              &err, &arena, nullptr, nullptr),
              kTileBuiltinOk);
    auto w_ast = columns[2].expression->TryEvaluate(
        Row({Value(0), Value(""), Value::DateFromDays(day),
             Value::DateFromDays(orig), Value()}),
        schema);
    ASSERT_TRUE(w_ast.HasValue());
    EXPECT_EQ(w_out_val, w_ast.Value().value.int_value);
  }

  // ERROR(msg) records row errors in err_mask/first_error and skips inactive
  // lanes; RAND() skips inactive lanes; PARSE_JSON/BIT_CAST/SHA256/ARRAY_LENGTH
  // match AST and output flags.
  {
    const auto& ev_tc = stage->tile_calls[7];
    std::array<StringSlice, 2> msgs{StringSlice::MakeInline("row0_boom"),
                                    StringSlice::MakeInline("row1_boom")};
    TileColView mv{.data = msgs.data(),
                   .type = ValueType::kVarChar,
                   .encoding = TileColEncoding::kStringSlice};
    std::array<StringSlice, 2> e_res{};
    uint64_t out_null = 0, err = 0;
    uint64_t only_row1 = 0b10ULL;
    TileColOut e_out{.data = e_res.data(),
                     .null_bitmap = &out_null,
                     .type = ValueType::kVarChar,
                     .encoding = TileColEncoding::kStringSlice};
    Status first_err = Status::kSuccess;
    ASSERT_EQ(TinylambCallBuiltinTileWithSpec(
                  ev_tc.id, nullptr, &mv, ev_tc.arity, &only_row1, 2, &e_out,
                  &err, &arena, nullptr, &first_err),
              kTileBuiltinOk);
    EXPECT_FALSE(first_err.ok());
    EXPECT_NE(first_err.GetMessage().find("row1_boom"), std::string::npos);
    EXPECT_EQ(err, 0b10ULL);
    EXPECT_EQ(out_null, 0b11ULL);

    const auto& rv_tc = stage->tile_calls[8];
    double r_val = -1.0;
    uint64_t zero_active = 0;
    TileColOut r_out{.data = &r_val,
                     .null_bitmap = &out_null,
                     .type = ValueType::kDouble,
                     .encoding = TileColEncoding::kDouble};
    ASSERT_EQ(TinylambCallBuiltinTileWithSpec(
                  rv_tc.id, nullptr, nullptr, rv_tc.arity, &zero_active, 1,
                  &r_out, &err, &arena, nullptr, nullptr),
              kTileBuiltinOk);
    EXPECT_EQ(err, 0U);
    EXPECT_EQ(out_null, 1U);

    const auto& sha_tc = stage->tile_calls[3];
    StringSlice hello = StringSlice::MakeInline("hello");
    TileColView hv{.data = &hello,
                   .type = ValueType::kVarChar,
                   .encoding = TileColEncoding::kStringSlice};
    StringSlice sha_val{};
    TileColOut sha_out{.data = &sha_val,
                       .null_bitmap = &out_null,
                       .type = ValueType::kBytes,
                       .encoding = TileColEncoding::kStringSlice};
    ASSERT_EQ(TinylambCallBuiltinTileWithSpec(
                  sha_tc.id, nullptr, &hv, sha_tc.arity, nullptr, 1, &sha_out,
                  &err, &arena, nullptr, nullptr),
              kTileBuiltinOk);
    auto sha_ast = ExecuteFunction("sha256", {Value("hello")});
    ASSERT_TRUE(sha_ast.HasValue());
    EXPECT_EQ(sha_val.View(),
              std::string_view(sha_ast.Value().value.varchar_value));

    const auto& u64_tc = stage->tile_calls[4];
    int64_t neg = -42;
    TileColView nv{.data = &neg,
                   .type = ValueType::kInt64,
                   .encoding = TileColEncoding::kInt64};
    int64_t u_val = 0;
    TileColOut u_out{.data = &u_val,
                     .null_bitmap = &out_null,
                     .type = ValueType::kInt64,
                     .encoding = TileColEncoding::kInt64,
                     .flags = kTileColFlagUnsigned};
    ASSERT_EQ(TinylambCallBuiltinTileWithSpec(u64_tc.id, nullptr, &nv,
                                              u64_tc.arity, nullptr, 1, &u_out,
                                              &err, &arena, nullptr, nullptr),
              kTileBuiltinOk);
    EXPECT_EQ(u_val, -42);

    const auto& pj_tc = stage->tile_calls[5];
    StringSlice jtxt = StringSlice::MakeInline("{\"a\":1}");
    TileColView jv{.data = &jtxt,
                   .type = ValueType::kVarChar,
                   .encoding = TileColEncoding::kStringSlice};
    StringSlice pj_val{};
    TileColOut pj_out{.data = &pj_val,
                      .null_bitmap = &out_null,
                      .type = ValueType::kVarChar,
                      .encoding = TileColEncoding::kStringSlice,
                      .flags = kTileColFlagJson};
    ASSERT_EQ(TinylambCallBuiltinTileWithSpec(pj_tc.id, nullptr, &jv,
                                              pj_tc.arity, nullptr, 1, &pj_out,
                                              &err, &arena, nullptr, nullptr),
              kTileBuiltinOk);
    EXPECT_EQ(pj_val.View(), "{\"a\":1}");

    const auto& al_tc = stage->tile_calls[6];
    Value arr = Value::Array(
        {Value(int64_t{1}), Value(int64_t{2}), Value(int64_t{3})}, "INT64");
    TileColView av{.data = &arr,
                   .type = ValueType::kArray,
                   .encoding = TileColEncoding::kValue};
    int64_t al_val = -1;
    TileColOut al_out{.data = &al_val,
                      .null_bitmap = &out_null,
                      .type = ValueType::kInt64,
                      .encoding = TileColEncoding::kInt64};
    ASSERT_EQ(TinylambCallBuiltinTileWithSpec(al_tc.id, nullptr, &av,
                                              al_tc.arity, nullptr, 1, &al_out,
                                              &err, &arena, nullptr, nullptr),
              kTileBuiltinOk);
    EXPECT_EQ(al_val, 3);
  }

  // End-to-end PipelineLowering::LowerHigh + PipelineExecutor executes residual
  // kCallTile projections cleanly via ProjectOp fallback.
  {
    ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                          Database::Create("high_kcalltile_" + RandomString()));
    auto ctx = db->BeginReadOnlyContext();
    const Schema e2e_schema("e", {Column("x", ValueType::kInt64),
                                  Column("s", ValueType::kVarChar)});
    auto values = std::make_shared<ValuesPlan>(
        e2e_schema, std::vector<Row>{Row({Value(int64_t{-1}), Value("hi")})});
    auto e2e_plan = std::make_shared<ProjectionPlan>(
        values, std::vector<NamedExpression>{
                    {"x1", BinaryExpressionExp(
                               ColumnValueExp("e.x"), BinaryOperation::kAdd,
                               ConstantValueExp(Value(int64_t{2})))},
                    {"u64", FunctionCallExp("bit_cast_to_uint64",
                                            {ColumnValueExp("e.x")})}});
    auto e2e_high = ImportHigh(e2e_plan);
    ASSERT_SUCCESS(e2e_high.GetStatus());
    const auto e2e_stage = e2e_high.Instructions().back().ProjectionStage();
    ASSERT_TRUE(e2e_stage);
    EXPECT_EQ(e2e_stage->items.size(), 1U);
    EXPECT_EQ(e2e_stage->tile_calls.size(), 1U);

    HighQuery query{std::move(e2e_high), {}, {}};
    PipelineGraph graph;
    ASSERT_SUCCESS(PipelineLowering::LowerHigh(query, ctx, &graph));
    PipelineExecutor exec(&ctx, std::move(graph));
    DataChunk batch;
    std::vector<Row> out;
    while (exec.NextBatch(&batch)) {
      for (size_t r = 0; r < batch.Size(); ++r) out.push_back(batch.RowAt(r));
    }
    ASSERT_SUCCESS(exec.GetStatus());
    ASSERT_EQ(out.size(), 1U);
    EXPECT_EQ(out[0][0], Value(int64_t{1}));
    EXPECT_EQ(out[0][1].value.int_value, -1);
    EXPECT_TRUE(out[0][1].IsUnsigned());
  }
}

TEST(HighProgramTest, L12PartitionChainBindsVerifiesAndExplains) {
  const Schema base(
      "t", {Column("k", ValueType::kInt64), Column("v", ValueType::kInt64)});
  const auto values = std::make_shared<ValuesPlan>(base, std::vector<Row>{});

  auto make_reduce = [&](const Schema& in_schema, bool ordered, bool stream_agg,
                         bool case_insensitive) {
    LambOp r;
    r.op = HighOp::kReduce;
    r.schema = Schema(
        "r", {Column("k", ValueType::kInt64), Column("s", ValueType::kInt64)});
    auto spec = std::make_shared<LambReduceSpec>();
    spec->groups.emplace_back("k", ColumnValueExp("k"));
    spec->outputs.emplace_back(
        "s",
        AggregateExpressionExp(AggregationType::kSum, ColumnValueExp("v")));
    spec->ordered = ordered;
    spec->stream_aggregate = stream_agg;
    spec->case_insensitive = case_insensitive;
    r.attrs = std::move(spec);
    (void)in_schema;
    return r;
  };
  auto make_window = [&](const Schema& in_schema, bool partition_ordered) {
    LambOp w;
    w.op = HighOp::kWindow;
    w.schema = in_schema + Schema("w", {Column("rn", ValueType::kInt64)});
    auto call = std::make_shared<WindowFunctionCallExpression>();
    call->function = "ROW_NUMBER";
    call->partition_by.push_back(ColumnValueExp("k"));
    auto spec = std::make_shared<LambWindow::Spec>();
    spec->outputs.emplace_back("rn", call);
    auto& lw = w.attrs.emplace<LambWindow>();
    lw.spec = std::move(spec);
    lw.partition_ordered = partition_ordered;
    return w;
  };
  auto make_distinct = [&](const Schema& in_schema, bool ordered,
                           slot_t slot = 0) {
    LambOp d;
    d.op = HighOp::kDistinct;
    d.schema = in_schema;
    auto& ld = d.attrs.emplace<LambDistinct>();
    ld.keys = LambDistinct::Slots{slot};
    ld.ordered = ordered;
    return d;
  };

  auto r = make_reduce(base, false, false, false);
  auto w = make_window(r.schema, false);
  auto d = make_distinct(w.schema, false, 0);
  auto high = ImportHigh(values, {r, w, d});

  ASSERT_SUCCESS(high.GetStatus());
  const auto code = high.Instructions();
  ASSERT_EQ(code.size(), 4U);
  for (size_t idx = 1; idx <= 3; ++idx) {
    ASSERT_TRUE(code[idx].partition_chain.has_value()) << "node " << idx;
    EXPECT_EQ(code[idx].partition_chain->chain_id, 0U);
    EXPECT_EQ(code[idx].partition_chain->stage_index,
              static_cast<uint32_t>(idx - 1));
    EXPECT_EQ(code[idx].partition_chain->chain_length, 3U);
    EXPECT_EQ(code[idx].partition_chain->spec.keys.size(), 1U);
    EXPECT_EQ(code[idx].partition_chain->spec.keys[0].type, ValueType::kInt64);
  }
  const std::string explain = high.Explain();
  EXPECT_NE(explain.find("l12_chain=0[0/3](keys=1)"), std::string::npos);
  EXPECT_NE(explain.find("l12_chain=0[1/3](keys=1)"), std::string::npos);
  EXPECT_NE(explain.find("l12_chain=0[2/3](keys=1)"), std::string::npos);

  // VerifyLamb rejects broken chain_id, wrong collation, and multi-user edge.
  {
    HighProgram::Tail bad_id(code.begin(), code.end());
    bad_id[2].partition_chain->chain_id = 7U;
    EXPECT_FALSE(VerifyLamb(bad_id, high.Output()).ok());
  }
  {
    HighProgram::Tail bad_coll(code.begin(), code.end());
    bad_coll[2].partition_chain->spec.keys[0].collation =
        Collation::kCaseInsensitive;
    EXPECT_FALSE(VerifyLamb(bad_coll, high.Output()).ok());
  }
  {
    HighProgram::Tail bad_idx(code.begin(), code.end());
    bad_idx[3].partition_chain->stage_index = 0U;
    EXPECT_FALSE(VerifyLamb(bad_idx, high.Output()).ok());
  }

  // Negative eligibility: ordered reduce, stream_agg, ordered distinct,
  // mismatched key slot, and mismatched collation must NOT chain.
  EXPECT_FALSE(ImportHigh(values, {make_reduce(base, true, false, false), w})
                   .Instructions()
                   .back()
                   .partition_chain.has_value());
  EXPECT_FALSE(ImportHigh(values, {make_reduce(base, false, true, false), w})
                   .Instructions()
                   .back()
                   .partition_chain.has_value());
  {
    LambOp sort;
    sort.op = HighOp::kOrder;
    sort.schema = r.schema;
    sort.attrs.emplace<LambOrdering>().keys.push_back(
        {ColumnValueExp("k"), true, std::nullopt, Collation::kNone, 0});
    auto ord_dist =
        ImportHigh(values, {r, sort, make_distinct(r.schema, true, 0)});
    ASSERT_SUCCESS(ord_dist.GetStatus());
    EXPECT_TRUE(ord_dist.Instructions().back().Distinct()->ordered);
    EXPECT_FALSE(ord_dist.Instructions().back().partition_chain.has_value());
  }
  EXPECT_FALSE(ImportHigh(values, {r, make_distinct(r.schema, false, 1)})
                   .Instructions()
                   .back()
                   .partition_chain.has_value());
  EXPECT_FALSE(ImportHigh(values, {make_reduce(base, false, false, true), w})
                   .Instructions()
                   .back()
                   .partition_chain.has_value());
  // Shared CTE producer cannot enter an L12 chain.
  {
    auto shared_r = r;
    shared_r.shared_cte = 1;
    auto shared_high = ImportHigh(values, {shared_r, w});
    ASSERT_SUCCESS(shared_high.GetStatus());
    EXPECT_FALSE(shared_high.Instructions()[1].partition_chain.has_value());
    EXPECT_FALSE(shared_high.Instructions()[2].partition_chain.has_value());
  }
  // Malformed kReduce schemas (groups.size() + outputs.size() != column count)
  // fail closed, while key-only GROUP BY (empty outputs) chains normally.
  {
    LambOp mismatched;
    mismatched.op = HighOp::kReduce;
    mismatched.schema = Schema(
        "rr", {Column("s", ValueType::kInt64), Column("k", ValueType::kInt64)});
    auto rspec = std::make_shared<LambReduceSpec>();
    rspec->groups.emplace_back("k", ColumnValueExp("k"));
    rspec->outputs.emplace_back(
        "s",
        AggregateExpressionExp(AggregationType::kSum, ColumnValueExp("v")));
    rspec->outputs.emplace_back("k", ColumnValueExp("k"));
    mismatched.attrs = std::move(rspec);
    auto bad_width = ImportHigh(
        values, {mismatched, make_distinct(mismatched.schema, false, 1)});
    ASSERT_SUCCESS(bad_width.GetStatus());
    EXPECT_FALSE(bad_width.Instructions()[1].partition_chain.has_value());

    LambOp key_only;
    key_only.op = HighOp::kReduce;
    key_only.schema = Schema("rk", {Column("k", ValueType::kInt64)});
    auto kspec = std::make_shared<LambReduceSpec>();
    kspec->groups.emplace_back("k", ColumnValueExp("k"));
    key_only.attrs = std::move(kspec);
    auto key_only_high = ImportHigh(
        values, {key_only, make_distinct(key_only.schema, false, 0)});
    ASSERT_SUCCESS(key_only_high.GetStatus());
    ASSERT_TRUE(key_only_high.Instructions()[1].partition_chain.has_value());
    EXPECT_TRUE(key_only_high.Instructions()[2].partition_chain.has_value());

    LambOp omitted;
    omitted.op = HighOp::kReduce;
    omitted.schema = Schema("ro", {Column("s", ValueType::kInt64)});
    auto ospec = std::make_shared<LambReduceSpec>();
    ospec->groups.emplace_back("k", ColumnValueExp("k"));
    ospec->outputs.emplace_back(
        "s",
        AggregateExpressionExp(AggregationType::kSum, ColumnValueExp("v")));
    omitted.attrs = std::move(ospec);
    auto omitted_high =
        ImportHigh(values, {omitted, make_distinct(omitted.schema, false, 0)});
    ASSERT_SUCCESS(omitted_high.GetStatus());
    EXPECT_FALSE(omitted_high.Instructions()[1].partition_chain.has_value());
  }
}

TEST(HighProgramTest,
     L12PartitionWiseChainExecutesPerPartitionReleasesR10AndHandlesSpillSkew) {
  const Schema in_schema(
      "t", {Column("k", ValueType::kInt64), Column("v", ValueType::kInt64)});
  const Schema agg_schema(
      "a", {Column("k", ValueType::kInt64), Column("sv", ValueType::kInt64)});
  const Schema out_schema(
      "o", {Column("k", ValueType::kInt64), Column("sv2", ValueType::kInt64)});

  // Wraps a PipelineSink to assert R10 releases partition p's sink before
  // partition p + 1 is constructed, and records OnSpillRequested calls.
  struct TrackingSink final : public PipelineSink {
    std::shared_ptr<PipelineSink> inner;
    std::shared_ptr<std::atomic<int64_t>> live;
    std::shared_ptr<std::atomic<uint64_t>> spill_calls;
    TrackingSink(std::shared_ptr<PipelineSink> in,
                 std::shared_ptr<std::atomic<int64_t>> l,
                 std::shared_ptr<std::atomic<uint64_t>> sp)
        : inner(std::move(in)), live(std::move(l)), spill_calls(std::move(sp)) {
      live->fetch_add(1, std::memory_order_relaxed);
    }
    ~TrackingSink() override { live->fetch_sub(1, std::memory_order_relaxed); }
    Status Init(PipelineContext* ctx, size_t w) override {
      return inner->Init(ctx, w);
    }
    Status ConsumeTile(PipelineContext* ctx, size_t w,
                       const TileView& in) override {
      return inner->ConsumeTile(ctx, w, in);
    }
    Status Combine(PipelineContext* ctx) override {
      return inner->Combine(ctx);
    }
    Status OnSpillRequested(PipelineContext* ctx) override {
      if (spill_calls) spill_calls->fetch_add(1, std::memory_order_relaxed);
      return inner->OnSpillRequested(ctx);
    }
    StatusOr<std::shared_ptr<PipelineSource>> Finalize(
        PipelineContext* ctx) override {
      return inner->Finalize(ctx);
    }
    [[nodiscard]] std::string Describe() const override {
      return inner->Describe();
    }
  };

  auto sorted_rows = [](std::vector<Row> rows) {
    std::vector<std::string> out;
    out.reserve(rows.size());
    for (const Row& r : rows) {
      std::ostringstream os;
      os << r;
      out.push_back(os.str());
    }
    std::ranges::sort(out);
    return out;
  };

  auto run_chained = [&](const std::vector<Row>& rows, bool force_spill,
                         size_t budget_bytes, uint32_t max_depth,
                         std::shared_ptr<PipelinePartitionChain::Telemetry> tel,
                         std::shared_ptr<std::atomic<uint64_t>> spill_calls,
                         std::string* explain_out =
                             nullptr) -> StatusOr<std::vector<Row>> {
    ASSIGN_OR_RETURN(std::unique_ptr<Database>, db,
                     Database::Create("high_l12_" + RandomString()));
    auto ctx = db->BeginReadOnlyContext();
    auto live0 = std::make_shared<std::atomic<int64_t>>(0);
    auto live1 = std::make_shared<std::atomic<int64_t>>(0);
    bool r10_violated = false;

    auto chain = std::make_shared<PipelinePartitionChain>();
    chain->stage_begin = 0;
    chain->stage_end = 2;
    chain->input_schema = in_schema;
    chain->key_spec = {
        PartitionKeyColumn{0, ValueType::kInt64, false, Collation::kNone}};
    chain->partition_budget_bytes = budget_bytes;
    chain->max_depth = max_depth;
    chain->force_spill = force_spill;
    chain->telemetry = tel;
    chain->stage_sinks.push_back(
        [&](PipelineContext*, size_t,
            bool) -> StatusOr<std::shared_ptr<PipelineSink>> {
          if (live0->load(std::memory_order_relaxed) != 0) r10_violated = true;
          auto inner = std::make_shared<OocGroupAggSink>(
              in_schema, std::vector<Expression>{ColumnValueExp("k")},
              std::vector<Expression>{AggregateExpressionExp(
                  AggregationType::kSum, ColumnValueExp("v"))},
              agg_schema);
          return std::shared_ptr<PipelineSink>(
              std::make_shared<TrackingSink>(inner, live0, spill_calls));
        });
    chain->stage_sinks.push_back(
        [&](PipelineContext*, size_t,
            bool) -> StatusOr<std::shared_ptr<PipelineSink>> {
          if (live1->load(std::memory_order_relaxed) != 0) r10_violated = true;
          auto inner = std::make_shared<OocGroupAggSink>(
              agg_schema, std::vector<Expression>{ColumnValueExp("k")},
              std::vector<Expression>{AggregateExpressionExp(
                  AggregationType::kSum, ColumnValueExp("sv"))},
              out_schema);
          return std::shared_ptr<PipelineSink>(
              std::make_shared<TrackingSink>(inner, live1, spill_calls));
        });

    PipelineGraph graph;
    graph.output_schema = out_schema;
    graph.requested_dop = 1;
    graph.stages.reserve(2);
    auto s0_out = std::make_shared<DeferredPipelineSource>("s0");
    auto& s0 = graph.stages.emplace_back();
    s0.id = 0;
    s0.source = std::make_shared<RowVectorSource>(rows);
    s0.output_binding = s0_out;
    auto& s1 = graph.stages.emplace_back();
    s1.id = 1;
    s1.source = std::move(s0_out);
    graph.partition_chains.push_back(chain);
    RETURN_IF_FAIL(graph.Verify());

    PipelineExecutor exec(&ctx, std::move(graph));
    DataChunk batch;
    std::vector<Row> out;
    while (exec.NextBatch(&batch)) {
      for (size_t r = 0; r < batch.Size(); ++r) out.push_back(batch.RowAt(r));
    }
    RETURN_IF_FAIL(exec.GetStatus());
    if (explain_out) {
      std::ostringstream ex;
      exec.Explain(ex, 0);
      *explain_out = ex.str();
    }
    EXPECT_FALSE(r10_violated);
    EXPECT_EQ(live0->load(std::memory_order_relaxed), 0);
    EXPECT_EQ(live1->load(std::memory_order_relaxed), 0);
    return out;
  };

  // 1. Multi-partition normal run + NULL key + R10 verification.
  std::vector<Row> multi_rows;
  for (int64_t i = 0; i < 400; ++i) {
    const Value k = (i % 50 == 0) ? Value() : Value(i % 64);
    multi_rows.push_back(Row({k, Value(i)}));
  }
  std::vector<Row> ref_rows;
  {
    ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                          Database::Create("high_l12_ref_" + RandomString()));
    auto ctx = db->BeginReadOnlyContext();
    auto sink = std::make_shared<OocGroupAggSink>(
        in_schema, std::vector<Expression>{ColumnValueExp("k")},
        std::vector<Expression>{
            AggregateExpressionExp(AggregationType::kSum, ColumnValueExp("v"))},
        out_schema);
    PipelineGraph g;
    g.output_schema = out_schema;
    auto& st = g.stages.emplace_back();
    st.id = 0;
    st.source = std::make_shared<RowVectorSource>(multi_rows);
    st.sink = sink;
    PipelineExecutor exec(&ctx, std::move(g));
    DataChunk batch;
    while (exec.NextBatch(&batch)) {
      for (size_t r = 0; r < batch.Size(); ++r)
        ref_rows.push_back(batch.RowAt(r));
    }
    ASSERT_SUCCESS(exec.GetStatus());
  }

  {
    auto tel = std::make_shared<PipelinePartitionChain::Telemetry>();
    auto spills = std::make_shared<std::atomic<uint64_t>>(0);
    std::string explain;
    ASSIGN_OR_ASSERT_FAIL(std::vector<Row>, got,
                          run_chained(multi_rows, /*force_spill=*/false, 4096,
                                      8, tel, spills, &explain));
    EXPECT_EQ(sorted_rows(got), sorted_rows(ref_rows));
    EXPECT_GE(tel->partitions_executed.load(), 2U);
    EXPECT_EQ(tel->partitions_released.load(), tel->partitions_executed.load());
    EXPECT_EQ(tel->peak_live_partitions.load(), 1U);
    EXPECT_NE(explain.find("PartitionWiseChain(stages=[0,2),keys=1"),
              std::string::npos);
  }

  // 2. Forced spill run preserves exact results and releases all leaves.
  {
    auto tel = std::make_shared<PipelinePartitionChain::Telemetry>();
    auto spills = std::make_shared<std::atomic<uint64_t>>(0);
    ASSIGN_OR_ASSERT_FAIL(
        std::vector<Row>, got,
        run_chained(multi_rows, /*force_spill=*/true, 4096, 8, tel, spills));
    EXPECT_EQ(sorted_rows(got), sorted_rows(ref_rows));
    EXPECT_GE(tel->partitions_executed.load(), 2U);
    EXPECT_EQ(tel->partitions_released.load(), tel->partitions_executed.load());
    EXPECT_EQ(tel->peak_live_partitions.load(), 1U);
  }

  // 3. Skewed hot key triggers recursive split ceiling + skew fallback.
  {
    std::vector<Row> skew_rows;
    int64_t total = 0;
    for (int64_t i = 0; i < 600; ++i) {
      skew_rows.push_back(Row({Value(int64_t{42}), Value(i)}));
      total += i;
    }
    auto tel = std::make_shared<PipelinePartitionChain::Telemetry>();
    auto spills = std::make_shared<std::atomic<uint64_t>>(0);
    ASSIGN_OR_ASSERT_FAIL(std::vector<Row>, got,
                          run_chained(skew_rows, /*force_spill=*/true, 1024,
                                      /*max_depth=*/2, tel, spills));
    ASSERT_EQ(got.size(), 1U);
    EXPECT_EQ(got[0][0], Value(int64_t{42}));
    EXPECT_EQ(got[0][1], Value(total));
    EXPECT_GE(tel->skew_fallbacks.load(), 1U);
    EXPECT_GE(spills->load(), 1U);
    EXPECT_EQ(tel->partitions_released.load(), tel->partitions_executed.load());
  }

  // 4. PipelineGraph::Verify rejects invalid L12 chains fail-closed.
  {
    auto make_graph = [&]() {
      PipelineGraph g;
      g.output_schema = out_schema;
      g.stages.reserve(2);
      auto s0_out = std::make_shared<DeferredPipelineSource>("s0");
      auto& s0 = g.stages.emplace_back();
      s0.id = 0;
      s0.source = std::make_shared<RowVectorSource>(std::vector<Row>{});
      s0.output_binding = s0_out;
      auto& s1 = g.stages.emplace_back();
      s1.id = 1;
      s1.source = std::move(s0_out);
      auto c = std::make_shared<PipelinePartitionChain>();
      c->stage_begin = 0;
      c->stage_end = 2;
      c->input_schema = in_schema;
      c->key_spec = {
          PartitionKeyColumn{0, ValueType::kInt64, false, Collation::kNone}};
      auto dummy_factory = [](PipelineContext*, size_t,
                              bool) -> StatusOr<std::shared_ptr<PipelineSink>> {
        return std::shared_ptr<PipelineSink>{};
      };
      c->stage_sinks = {dummy_factory, dummy_factory};
      g.partition_chains.push_back(c);
      return g;
    };
    EXPECT_TRUE(make_graph().Verify().ok());

    auto bad_chain = [&](auto&& mutate) {
      auto g = make_graph();
      auto copy =
          std::make_shared<PipelinePartitionChain>(*g.partition_chains[0]);
      mutate(*copy);
      g.partition_chains[0] = std::move(copy);
      return g;
    };

    EXPECT_FALSE(bad_chain([](PipelinePartitionChain& c) {
                   c.requires_global_order = true;
                 })
                     .Verify()
                     .ok());
    EXPECT_FALSE(
        bad_chain([](PipelinePartitionChain& c) { c.inputs_sealed = false; })
            .Verify()
            .ok());
    EXPECT_FALSE(
        bad_chain([](PipelinePartitionChain& c) { c.key_spec.clear(); })
            .Verify()
            .ok());
    EXPECT_FALSE(
        bad_chain([](PipelinePartitionChain& c) { c.key_spec[0].slot = 9; })
            .Verify()
            .ok());
    EXPECT_FALSE(
        bad_chain([](PipelinePartitionChain& c) { c.stage_sinks[1] = nullptr; })
            .Verify()
            .ok());
    EXPECT_FALSE(bad_chain([](PipelinePartitionChain& c) { c.stage_end = 1; })
                     .Verify()
                     .ok());
    {
      auto bad_ops = make_graph();
      bad_ops.stages[1].operators.push_back(
          std::shared_ptr<PipelineOperator>{});
      EXPECT_FALSE(bad_ops.Verify().ok());
    }
    {
      auto bad_ext = make_graph();
      bad_ext.stages[1].output_binding =
          std::make_shared<DeferredPipelineSource>("s1");
      auto& s2 = bad_ext.stages.emplace_back();
      s2.id = 2;
      s2.source = bad_ext.stages[0].output_binding;
      EXPECT_FALSE(bad_ext.Verify().ok());
    }
    {
      auto ok_ready = make_graph();
      ok_ready.stages[0].ready_after = 0;
      ok_ready.stages[1].ready_after = 1;
      EXPECT_TRUE(ok_ready.Verify().ok());

      auto bad_ready0 = make_graph();
      bad_ready0.stages[0].ready_after = 1;
      EXPECT_FALSE(bad_ready0.Verify().ok());

      auto bad_ready1 = make_graph();
      bad_ready1.stages[1].ready_after = 2;
      EXPECT_FALSE(bad_ready1.Verify().ok());

      auto bad_src = make_graph();
      bad_src.stages[1].source =
          std::make_shared<RowVectorSource>(std::vector<Row>{});
      EXPECT_FALSE(bad_src.Verify().ok());

      auto bad_null_src = make_graph();
      bad_null_src.stages[0].output_binding.reset();
      bad_null_src.stages[1].source.reset();
      EXPECT_FALSE(bad_null_src.Verify().ok());
    }
  }
}

TEST(HighProgramTest, L12PartitionChainLowersAndActivatesUnderTightGrant) {
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create("high_l12_lower_" + RandomString()));
  const ScopeExit cleanup([&] { db->DeleteAll(); });
  auto ctx = db->BeginReadOnlyContext();

  const Schema base(
      "t", {Column("k", ValueType::kInt64), Column("v", ValueType::kInt64)});
  std::vector<Row> rows;
  rows.reserve(600);
  for (int64_t i = 0; i < 600; ++i) {
    const Value k = (i % 75 == 0) ? Value() : Value(i % 40);
    rows.push_back(Row({k, Value(i * 3 - 500)}));
  }
  const auto values = std::make_shared<ValuesPlan>(base, rows);

  auto make_window_node = [&](const Schema& in_schema, const char* col_name,
                              bool asc, const char* order_col = "v") {
    LambOp w;
    w.op = HighOp::kWindow;
    w.schema = in_schema + Schema("w", {Column(col_name, ValueType::kInt64)});
    auto call = std::make_shared<WindowFunctionCallExpression>();
    call->function = "ROW_NUMBER";
    call->partition_by.push_back(ColumnValueExp("k"));
    call->order_by.push_back(
        WindowOrderTerm{ColumnValueExp(order_col), asc, std::nullopt});
    auto spec = std::make_shared<LambWindow::Spec>();
    spec->outputs.emplace_back(col_name, call);
    auto& lw = w.attrs.emplace<LambWindow>();
    lw.spec = std::move(spec);
    return w;
  };
  auto w1 = make_window_node(base, "rn_asc", true);
  LambOp agg;
  agg.op = HighOp::kReduce;
  agg.schema = Schema(
      "r", {Column("k", ValueType::kInt64), Column("s", ValueType::kInt64),
            Column("max_rn", ValueType::kInt64)});
  auto rspec = std::make_shared<LambReduceSpec>();
  rspec->groups.emplace_back("k", ColumnValueExp("k"));
  rspec->outputs.emplace_back(
      "s", AggregateExpressionExp(AggregationType::kSum, ColumnValueExp("v")));
  rspec->outputs.emplace_back(
      "max_rn",
      AggregateExpressionExp(AggregationType::kMax, ColumnValueExp("rn_asc")));
  agg.attrs = std::move(rspec);

  auto high = ImportHigh(values, {w1, agg});
  ASSERT_SUCCESS(high.GetStatus());
  HighQuery query{std::move(high), {}, {}};

  auto sorted_strings = [](const std::vector<Row>& in) {
    std::vector<std::string> out;
    out.reserve(in.size());
    for (const Row& r : in) out.push_back(r.ToString());
    std::sort(out.begin(), out.end());
    return out;
  };

  auto run_with_grant =
      [&](std::optional<QueryMemoryGrant> grant,
          std::shared_ptr<PipelinePartitionChain::Telemetry>* tel_out,
          std::string* explain_out) -> StatusOr<std::vector<Row>> {
    PipelineGraph g;
    RETURN_IF_FAIL(PipelineLowering::LowerHigh(query, ctx, &g));
    RETURN_IF_FAIL(g.Verify());
    if (g.partition_chains.size() != 1) {
      return StatusError(StatusCode::kRuntimeError,
                         "expected 1 lowered L12 partition chain");
    }
    const auto& chain = g.partition_chains[0];
    if (!chain->only_when_constrained || chain->stage_begin != 0 ||
        chain->stage_end != 2 || chain->key_spec.size() != 1 ||
        chain->estimated_working_set_bytes == 0) {
      return StatusError(StatusCode::kRuntimeError,
                         "unexpected lowered L12 chain metadata");
    }
    *tel_out = chain->telemetry;
    PipelineExecutor exec(&ctx, std::move(g), std::move(grant));
    DataChunk batch;
    std::vector<Row> out;
    while (exec.NextBatch(&batch) > 0) {
      for (size_t r = 0; r < batch.Size(); ++r) out.push_back(batch.RowAt(r));
    }
    RETURN_IF_FAIL(exec.GetStatus());
    if (explain_out) {
      *explain_out = exec.ExplainPipeline();
    }
    return out;
  };

  std::shared_ptr<PipelinePartitionChain::Telemetry> generous_tel;
  ASSIGN_OR_ASSERT_FAIL(QueryMemoryGrant, generous_grant,
                        QueryMemoryCoordinator::Global().AcquireGrant(
                            size_t{64} << 20, size_t{64} << 10));
  ASSIGN_OR_ASSERT_FAIL(
      std::vector<Row>, baseline,
      run_with_grant(std::move(generous_grant), &generous_tel, nullptr));

  EXPECT_EQ(generous_tel->partitions_executed.load(), 0U);

  PipelineGraph probe_g;
  ASSERT_SUCCESS(PipelineLowering::LowerHigh(query, ctx, &probe_g));
  ASSERT_EQ(probe_g.partition_chains.size(), 1U);
  const size_t tight_bytes = std::max<size_t>(
      size_t{16} << 10,
      probe_g.partition_chains[0]->estimated_working_set_bytes / 2);
  std::shared_ptr<PipelinePartitionChain::Telemetry> tight_tel;
  std::string tight_explain;
  ASSIGN_OR_ASSERT_FAIL(
      QueryMemoryGrant, tight_grant,
      QueryMemoryCoordinator::Global().AcquireGrant(tight_bytes, 0));
  ASSIGN_OR_ASSERT_FAIL(
      std::vector<Row>, constrained,
      run_with_grant(std::move(tight_grant), &tight_tel, &tight_explain));

  EXPECT_EQ(sorted_strings(constrained), sorted_strings(baseline));
  EXPECT_GE(tight_tel->partitions_executed.load(), 1U);
  EXPECT_EQ(tight_tel->partitions_released.load(),
            tight_tel->partitions_executed.load());
  EXPECT_EQ(tight_tel->peak_live_partitions.load(), 1U);
  EXPECT_NE(tight_explain.find("PartitionWiseChain(stages=[0,2),keys=1"),
            std::string::npos);

  PipelineGraph empty_g;
  ASSERT_SUCCESS(PipelineLowering::LowerHigh(query, ctx, &empty_g));
  ASSERT_EQ(empty_g.partition_chains.size(), 1U);
  empty_g.stages[0].source =
      std::make_shared<RowVectorSource>(std::vector<Row>{});
  auto forced_empty =
      std::make_shared<PipelinePartitionChain>(*empty_g.partition_chains[0]);
  forced_empty->force_spill = true;
  empty_g.partition_chains[0] = forced_empty;
  ASSERT_SUCCESS(empty_g.Verify());
  PipelineExecutor empty_exec(&ctx, std::move(empty_g));
  DataChunk empty_batch;
  EXPECT_EQ(empty_exec.NextBatch(&empty_batch), 0U);
  EXPECT_SUCCESS(empty_exec.GetStatus());
  EXPECT_EQ(forced_empty->telemetry->partitions_executed.load(), 0U);

  const Schema dbl_base(
      "td", {Column("k", ValueType::kDouble), Column("v", ValueType::kInt64)});
  std::vector<Row> dbl_rows = {
      Row({Value(-0.0), Value(int64_t{10})}),
      Row({Value(0.0), Value(int64_t{20})}),
      Row({Value(std::numeric_limits<double>::quiet_NaN()), Value(int64_t{3})}),
      Row({Value(-std::numeric_limits<double>::quiet_NaN()),
           Value(int64_t{4})}),
      Row({Value(), Value(int64_t{7})}),
      Row({Value(), Value(int64_t{8})}),
      Row({Value(1.5), Value(int64_t{100})}),
  };
  auto dbl_values = std::make_shared<ValuesPlan>(dbl_base, dbl_rows);
  auto dbl_w = make_window_node(dbl_base, "rn_asc", true);
  LambOp dbl_agg;
  dbl_agg.op = HighOp::kReduce;
  dbl_agg.schema = Schema(
      "rd", {Column("k", ValueType::kDouble), Column("s", ValueType::kInt64)});
  auto drspec = std::make_shared<LambReduceSpec>();
  drspec->groups.emplace_back("k", ColumnValueExp("k"));
  drspec->outputs.emplace_back(
      "s", AggregateExpressionExp(AggregationType::kSum, ColumnValueExp("v")));
  dbl_agg.attrs = std::move(drspec);
  auto dbl_high = ImportHigh(dbl_values, {dbl_w, dbl_agg});
  ASSERT_SUCCESS(dbl_high.GetStatus());
  HighQuery dbl_q{std::move(dbl_high), {}, {}};

  PipelineGraph dbl_ref_g;
  ASSERT_SUCCESS(PipelineLowering::LowerHigh(dbl_q, ctx, &dbl_ref_g));
  dbl_ref_g.partition_chains.clear();
  PipelineExecutor dbl_ref_exec(&ctx, std::move(dbl_ref_g));
  std::vector<Row> dbl_ref;
  DataChunk dbl_chunk;
  while (dbl_ref_exec.NextBatch(&dbl_chunk) > 0) {
    for (size_t r = 0; r < dbl_chunk.Size(); ++r)
      dbl_ref.push_back(dbl_chunk.RowAt(r));
  }
  ASSERT_SUCCESS(dbl_ref_exec.GetStatus());

  PipelineGraph dbl_chain_g;
  ASSERT_SUCCESS(PipelineLowering::LowerHigh(dbl_q, ctx, &dbl_chain_g));
  ASSERT_EQ(dbl_chain_g.partition_chains.size(), 1U);
  auto forced_dbl = std::make_shared<PipelinePartitionChain>(
      *dbl_chain_g.partition_chains[0]);
  forced_dbl->only_when_constrained = false;
  forced_dbl->force_spill = true;
  forced_dbl->partition_budget_bytes = 256;
  dbl_chain_g.partition_chains[0] = forced_dbl;
  PipelineExecutor dbl_chain_exec(&ctx, std::move(dbl_chain_g));
  std::vector<Row> dbl_got;
  while (dbl_chain_exec.NextBatch(&dbl_chunk) > 0) {
    for (size_t r = 0; r < dbl_chunk.Size(); ++r)
      dbl_got.push_back(dbl_chunk.RowAt(r));
  }
  ASSERT_SUCCESS(dbl_chain_exec.GetStatus());

  EXPECT_EQ(sorted_strings(dbl_got), sorted_strings(dbl_ref));
  EXPECT_EQ(forced_dbl->telemetry->partitions_released.load(),
            forced_dbl->telemetry->partitions_executed.load());

  Column ci_col("k", ValueType::kVarChar);
  ci_col.SetCollation(static_cast<uint8_t>(Collation::kCaseInsensitive));
  const Schema ci_base("tci", {ci_col, Column("v", ValueType::kInt64)});
  auto make_ci = [](const char* s) {
    Value v{std::string(s)};
    v.SetCollation(static_cast<uint8_t>(Collation::kCaseInsensitive));
    return v;
  };
  const std::vector<Row> ci_rows = {
      Row({make_ci("Alpha"), Value(int64_t{1})}),
      Row({make_ci("alpha"), Value(int64_t{2})}),
      Row({make_ci("ALPHA"), Value(int64_t{3})}),
      Row({make_ci("Beta"), Value(int64_t{10})}),
      Row({make_ci("beta"), Value(int64_t{20})}),
      Row({Value(), Value(int64_t{5})}),
  };
  const auto ci_values = std::make_shared<ValuesPlan>(ci_base, ci_rows);
  LambOp ci_r;
  ci_r.op = HighOp::kReduce;
  ci_r.schema = Schema("rci", {ci_col, Column("s", ValueType::kInt64)});
  auto ci_rspec = std::make_shared<LambReduceSpec>();
  ci_rspec->groups.emplace_back("k", ColumnValueExp("k"));
  ci_rspec->outputs.emplace_back(
      "s", AggregateExpressionExp(AggregationType::kSum, ColumnValueExp("v")));
  ci_rspec->case_insensitive = true;
  ci_r.attrs = std::move(ci_rspec);
  auto ci_w = make_window_node(ci_r.schema, "rn", true, "s");
  LambOp ci_d;
  ci_d.op = HighOp::kDistinct;
  ci_d.schema = ci_w.schema;
  auto& ci_ld = ci_d.attrs.emplace<LambDistinct>();
  ci_ld.keys = LambDistinct::Slots{0};
  auto ci_high = ImportHigh(ci_values, {ci_r, ci_w, ci_d});
  ASSERT_SUCCESS(ci_high.GetStatus());
  HighQuery ci_q{std::move(ci_high), {}, {}};

  PipelineGraph ci_g;
  ASSERT_SUCCESS(PipelineLowering::LowerHigh(ci_q, ctx, &ci_g));
  ASSERT_SUCCESS(ci_g.Verify());
  ASSERT_EQ(ci_g.partition_chains.size(), 1U);
  EXPECT_EQ(ci_g.partition_chains[0]->stage_begin, 0U);
  EXPECT_EQ(ci_g.partition_chains[0]->stage_end, 3U);
  EXPECT_EQ(ci_g.partition_chains[0]->key_spec[0].collation,
            Collation::kCaseInsensitive);
  auto forced_ci =
      std::make_shared<PipelinePartitionChain>(*ci_g.partition_chains[0]);
  forced_ci->only_when_constrained = false;
  forced_ci->force_spill = true;
  forced_ci->partition_budget_bytes = 256;
  ci_g.partition_chains[0] = forced_ci;
  PipelineExecutor ci_exec(&ctx, std::move(ci_g));
  std::vector<int64_t> ci_sums;
  DataChunk ci_chunk;
  while (ci_exec.NextBatch(&ci_chunk) > 0) {
    for (size_t r = 0; r < ci_chunk.Size(); ++r) {
      ci_sums.push_back(ci_chunk.RowAt(r)[1].value.int_value);
    }
  }
  ASSERT_SUCCESS(ci_exec.GetStatus());
  std::sort(ci_sums.begin(), ci_sums.end());
  EXPECT_EQ(ci_sums, (std::vector<int64_t>{5, 6, 30}));

  PipelineGraph wave_g;
  wave_g.output_schema = base;
  wave_g.requested_dop = 2;
  auto noop_sink = std::make_shared<OocGroupAggSink>(
      base, std::vector<Expression>{ColumnValueExp("k")},
      std::vector<Expression>{},
      Schema("nk", {Column("k", ValueType::kInt64)}));
  auto& ws0 = wave_g.stages.emplace_back();
  ws0.id = 0;
  ws0.ready_after = 0;
  ws0.source = std::make_shared<RowVectorSource>(std::vector<Row>{});
  ws0.sink = noop_sink;
  auto ws1_out = std::make_shared<DeferredPipelineSource>("ws1");
  auto ws2_out = std::make_shared<DeferredPipelineSource>("ws2");
  auto& ws1 = wave_g.stages.emplace_back();
  ws1.id = 1;
  ws1.ready_after = 0;
  ws1.source = std::make_shared<RowVectorSource>(rows);
  ws1.output_binding = ws1_out;
  auto& ws2 = wave_g.stages.emplace_back();
  ws2.id = 2;
  ws2.ready_after = 2;
  ws2.source = ws1_out;
  ws2.output_binding = ws2_out;
  auto& ws3 = wave_g.stages.emplace_back();
  ws3.id = 3;
  ws3.source = ws2_out;
  auto wave_tel = std::make_shared<PipelinePartitionChain::Telemetry>();
  auto wave_chain = std::make_shared<PipelinePartitionChain>();
  wave_chain->stage_begin = 1;
  wave_chain->stage_end = 3;
  wave_chain->input_schema = base;
  wave_chain->key_spec = {
      PartitionKeyColumn{0, ValueType::kInt64, false, Collation::kNone}};
  wave_chain->partition_budget_bytes = 2048;
  wave_chain->force_spill = true;
  wave_chain->telemetry = wave_tel;
  const Schema agg_sc(
      "wa", {Column("k", ValueType::kInt64), Column("s", ValueType::kInt64)});
  wave_chain->stage_sinks = {
      [&](PipelineContext*, size_t,
          bool) -> StatusOr<std::shared_ptr<PipelineSink>> {
        return std::shared_ptr<PipelineSink>(std::make_shared<OocGroupAggSink>(
            base, std::vector<Expression>{ColumnValueExp("k")},
            std::vector<Expression>{AggregateExpressionExp(
                AggregationType::kSum, ColumnValueExp("v"))},
            agg_sc));
      },
      [&](PipelineContext*, size_t,
          bool) -> StatusOr<std::shared_ptr<PipelineSink>> {
        return std::shared_ptr<PipelineSink>(std::make_shared<OocGroupAggSink>(
            agg_sc, std::vector<Expression>{ColumnValueExp("k")},
            std::vector<Expression>{AggregateExpressionExp(
                AggregationType::kSum, ColumnValueExp("s"))},
            agg_sc));
      },
  };
  wave_g.partition_chains.push_back(wave_chain);
  ASSERT_SUCCESS(wave_g.Verify());
  PipelineExecutor wave_exec(&ctx, std::move(wave_g));
  size_t wave_rows = 0;
  DataChunk wave_chunk;
  while (wave_exec.NextBatch(&wave_chunk) > 0) wave_rows += wave_chunk.Size();
  ASSERT_SUCCESS(wave_exec.GetStatus());
  EXPECT_EQ(wave_rows, 41U);
  EXPECT_GE(wave_tel->partitions_executed.load(), 2U);
  EXPECT_EQ(wave_tel->partitions_released.load(),
            wave_tel->partitions_executed.load());

  {
    LambOp vol_map;
    vol_map.op = HighOp::kMap;
    vol_map.schema =
        w1.schema + Schema("vm", {Column("r", ValueType::kDouble)});
    for (size_t c = 0; c < w1.schema.ColumnCount(); ++c) {
      const auto& col = w1.schema.GetColumn(c);
      vol_map.columns.emplace_back(col.Name().name, ColumnValueExp(col.Name()));
    }
    vol_map.columns.emplace_back("r", FunctionCallExp("rand", {}));
    auto vol_high = ImportHigh(values, {w1, vol_map, agg});
    ASSERT_SUCCESS(vol_high.GetStatus());
    EXPECT_FALSE(vol_high.Instructions().back().partition_chain.has_value());
  }

  {
    struct TripSpillSink final : public PipelineSink {
      ProcessMemoryBudget* budget;
      bool* tripped;
      std::shared_ptr<PipelineSink> inner;
      Status Init(PipelineContext* pctx, size_t w) override {
        return inner->Init(pctx, w);
      }
      Status ConsumeTile(PipelineContext* pctx, size_t w,
                         const TileView& in) override {
        return inner->ConsumeTile(pctx, w, in);
      }
      Status Combine(PipelineContext* pctx) override {
        RETURN_IF_FAIL(inner->Combine(pctx));
        QueryMemoryGrant::LocalBatchCache grant_pin(&pctx->grant, 0);
        const size_t slack =
            pctx->grant.GrantedBytes() > pctx->grant.UsedBytes()
                ? (pctx->grant.GrantedBytes() - pctx->grant.UsedBytes())
                : 0;
        if (slack > 0) (void)grant_pin.Reserve(slack);
        Status failure;
        (void)budget->TryReserveWithReclaim(MemoryPoolKind::kQuery, 512U << 10,
                                            &failure);
        *tripped = pctx->grant.SpillRequested();
        grant_pin.ReleaseAll();
        return Status::kSuccess;
      }
      StatusOr<std::shared_ptr<PipelineSource>> Finalize(
          PipelineContext* pctx) override {
        return inner->Finalize(pctx);
      }
      [[nodiscard]] std::string Describe() const override {
        return "TripSpillSink";
      }
    };

    auto& budget = ProcessMemoryBudget::Global();
    budget.ResetForTest(4U << 20, 0, 0, false);
    const ScopeExit restore_budget([&] {
      budget.ApplyConfigForTest(ProcessMemoryBudget::ComputeConfigFromEnv(),
                                true);
    });
    QueryMemoryCoordinator coord(&budget);
    constexpr size_t kGrant = 2U << 20;
    ASSIGN_OR_ASSERT_FAIL(QueryMemoryGrant, grant,
                          coord.AcquireGrant(kGrant, kGrant, 50));
    const size_t rest = budget.SoftLimit() - kGrant;
    ASSIGN_OR_ASSERT_FAIL(QueryMemoryGrant, peer,
                          coord.AcquireGrant(rest, rest, 50));
    QueryMemoryGrant::LocalBatchCache peer_pin(&peer, 0);
    ASSERT_TRUE(peer_pin.Reserve(rest));
    ASSERT_FALSE(grant.SpillRequested());

    struct ResettableRowsSource final : public PipelineSource {
      std::vector<Row> data;
      std::unique_ptr<RowVectorSource> inner;
      explicit ResettableRowsSource(std::vector<Row> d) : data(std::move(d)) {}
      [[nodiscard]] bool CanReset() const noexcept override { return true; }
      Status Open(PipelineContext* pctx) override {
        inner = std::make_unique<RowVectorSource>(data);
        return inner->Open(pctx);
      }
      Status Reset(PipelineContext* pctx) override { return Open(pctx); }
      StatusOr<bool> NextTile(PipelineContext* pctx, TileArena& arena,
                              TileView* out, size_t max_rows) override {
        return inner->NextTile(pctx, arena, out, max_rows);
      }
      [[nodiscard]] std::string Describe() const override {
        return "ResettableRows";
      }
    };
    bool tripped = false;
    auto shared_src = std::make_shared<ResettableRowsSource>(rows);
    ASSERT_TRUE(shared_src->CanReset());
    ASSERT_FALSE(shared_src->SupportsParallelPull());
    auto make_s1_sink = [&]() {
      return std::make_shared<OocGroupAggSink>(
          base, std::vector<Expression>{ColumnValueExp("k")},
          std::vector<Expression>{AggregateExpressionExp(AggregationType::kSum,
                                                         ColumnValueExp("v"))},
          agg_sc);
    };
    auto make_s2_sink = [&]() {
      return std::make_shared<OocGroupAggSink>(
          agg_sc, std::vector<Expression>{ColumnValueExp("k")},
          std::vector<Expression>{AggregateExpressionExp(AggregationType::kSum,
                                                         ColumnValueExp("s"))},
          agg_sc);
    };

    PipelineGraph snap_g;
    snap_g.output_schema = agg_sc;
    snap_g.requested_dop = 1;
    auto s0_inner = std::make_shared<OocGroupAggSink>(
        base, std::vector<Expression>{ColumnValueExp("k")},
        std::vector<Expression>{},
        Schema("sk", {Column("k", ValueType::kInt64)}));
    auto s0_sink = std::make_shared<TripSpillSink>();
    s0_sink->budget = &budget;
    s0_sink->tripped = &tripped;
    s0_sink->inner = std::move(s0_inner);
    auto& ss0 = snap_g.stages.emplace_back();
    ss0.id = 0;
    ss0.source = shared_src;
    ss0.sink = std::move(s0_sink);

    auto ss1_out = std::make_shared<DeferredPipelineSource>("ss1");
    auto ss2_out = std::make_shared<DeferredPipelineSource>("ss2");
    auto& ss1 = snap_g.stages.emplace_back();
    ss1.id = 1;
    ss1.source = shared_src;
    ss1.sink = make_s1_sink();
    ss1.output_binding = ss1_out;
    auto& ss2 = snap_g.stages.emplace_back();
    ss2.id = 2;
    ss2.source = ss1_out;
    ss2.sink = make_s2_sink();
    ss2.output_binding = ss2_out;
    auto& ss3 = snap_g.stages.emplace_back();
    ss3.id = 3;
    ss3.source = ss2_out;

    auto snap_tel = std::make_shared<PipelinePartitionChain::Telemetry>();
    auto snap_chain = std::make_shared<PipelinePartitionChain>();
    snap_chain->stage_begin = 1;
    snap_chain->stage_end = 3;
    snap_chain->input_schema = base;
    snap_chain->key_spec = {
        PartitionKeyColumn{0, ValueType::kInt64, false, Collation::kNone}};
    snap_chain->only_when_constrained = true;
    snap_chain->estimated_working_set_bytes = 0;
    snap_chain->telemetry = snap_tel;
    snap_chain->stage_sinks = {
        [&](PipelineContext*, size_t,
            bool) -> StatusOr<std::shared_ptr<PipelineSink>> {
          return std::shared_ptr<PipelineSink>(make_s1_sink());
        },
        [&](PipelineContext*, size_t,
            bool) -> StatusOr<std::shared_ptr<PipelineSink>> {
          return std::shared_ptr<PipelineSink>(make_s2_sink());
        },
    };
    snap_g.partition_chains.push_back(snap_chain);
    ASSERT_SUCCESS(snap_g.Verify());

    PipelineExecutor snap_exec(&ctx, std::move(snap_g), std::move(grant));
    size_t snap_rows = 0;
    DataChunk snap_chunk;
    while (snap_exec.NextBatch(&snap_chunk) > 0) snap_rows += snap_chunk.Size();
    ASSERT_SUCCESS(snap_exec.GetStatus());
    EXPECT_TRUE(tripped);
    EXPECT_EQ(snap_tel->partitions_executed.load(), 0U);
    EXPECT_EQ(snap_rows, 41U);
  }
}

TEST(HighProgramTest, LimitZeroAndOffsetOnlyPreserveSemantics) {
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create("lim0_" + RandomString()));
  const ScopeExit cleanup([&] { db->DeleteAll(); });
  auto ctx = db->BeginReadOnlyContext();
  const Schema sc("t", {Column("x", ValueType::kInt64)});
  const Plan src = std::make_shared<ValuesPlan>(
      sc, std::vector<Row>{Row({Value(int64_t{1})}), Row({Value(int64_t{2})}),
                           Row({Value(int64_t{3})}), Row({Value(int64_t{4})})});
  auto run = [&](std::optional<size_t> limit, size_t offset) {
    auto plan = std::make_shared<LimitPlan>(src, limit, offset);
    auto high = ImportHigh(plan);
    EXPECT_SUCCESS(high.GetStatus());
    HighQuery q{std::move(high), {}, {}};
    PipelineGraph g;
    EXPECT_SUCCESS(PipelineLowering::LowerHigh(q, ctx, &g));
    PipelineExecutor exec(&ctx, std::move(g));
    std::vector<int64_t> out;
    DataChunk ch;
    while (exec.NextBatch(&ch) > 0) {
      for (size_t r = 0; r < ch.Size(); ++r) {
        out.push_back(ch.RowAt(r)[0].value.int_value);
      }
    }
    EXPECT_SUCCESS(exec.GetStatus());
    return out;
  };

  const auto zero = run(size_t{0}, 0);
  const auto zero_off = run(size_t{0}, 2);
  const auto off_only = run(std::nullopt, 2);

  EXPECT_TRUE(zero.empty());
  EXPECT_TRUE(zero_off.empty());
  EXPECT_EQ(off_only, (std::vector<int64_t>{3, 4}));
  ASSERT_SUCCESS(ctx.Abort());
}

TEST(HighProgramTest, ImportScanCapturesColumnNdvAndStatsMeasured) {
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create("scan_ndv_" + RandomString()));
  const ScopeExit cleanup([&] { db->DeleteAll(); });
  const Schema sc(
      "t", {Column("a", ValueType::kInt64), Column("b", ValueType::kInt64),
            Column("c", ValueType::kInt64)});
  {
    auto w = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->CreateTable(w, sc));
    for (int64_t i = 0; i < 20; ++i) {
      ASSERT_SUCCESS(
          tbl.Insert(w.txn_, Row({Value(i), Value(i % 4), Value(int64_t{7})}))
              .GetStatus());
    }
    ASSERT_SUCCESS(w.PreCommit());
  }
  auto ro = db->BeginReadOnlyContext();
  ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->GetTable(ro, "t"));
  TableStatistics measured(sc);
  ASSERT_SUCCESS(measured.Update(ro.txn_, tbl));
  ASSERT_TRUE(measured.IsMeasured());

  auto full = std::make_shared<FullScanPlan>(tbl, measured);
  auto proj = std::make_shared<FullScanPlan>(*full, std::vector<slot_t>{1, 2});
  auto unmeasured = std::make_shared<FullScanPlan>(tbl, TableStatistics(sc));
  const auto h_full = ImportHigh(full);
  const auto h_proj = ImportHigh(proj);
  const auto h_unm = ImportHigh(unmeasured);

  ASSERT_SUCCESS(h_full.GetStatus());
  ASSERT_SUCCESS(h_proj.GetStatus());
  ASSERT_SUCCESS(h_unm.GetStatus());
  const auto& sf = h_full.Instructions().front().Scan();
  const auto& sp = h_proj.Instructions().front().Scan();
  const auto& su = h_unm.Instructions().front().Scan();
  ASSERT_TRUE(sf && sp && su);
  EXPECT_TRUE(sf->stats_measured);
  EXPECT_EQ(sf->column_ndv, (std::vector<size_t>{20, 4, 1}));
  EXPECT_TRUE(sp->stats_measured);
  EXPECT_EQ(sp->column_ndv, (std::vector<size_t>{4, 1}));
  EXPECT_FALSE(su->stats_measured);
  EXPECT_TRUE(su->column_ndv.empty());
  ASSERT_SUCCESS(ro.Abort());
}

TEST(HighProgramTest, WorkingSetSizesBitmapWindowVarcharAndMeasuredScans) {
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create("ws_sizing_" + RandomString()));
  const ScopeExit cleanup([&] { db->DeleteAll(); });
  const Schema sc(
      "t", {Column("k", ValueType::kInt64), Column("s", ValueType::kVarChar)});
  const Schema l_sc("l", {Column("k", ValueType::kInt64)});
  {
    auto w = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->CreateTable(w, sc));
    for (int64_t i = 0; i < 10; ++i) {
      ASSERT_SUCCESS(
          tbl.Insert(w.txn_, Row({Value(i), Value(std::string("g"))}))
              .GetStatus());
    }
    ASSERT_SUCCESS(w.PreCommit());
  }
  {
    auto w = db->BeginContext();
    ASSERT_SUCCESS(db->CreateIndex(
        w, "t", IndexSchema("idx_k", {0}, {}, IndexMode::kNonUnique)));
    ASSERT_SUCCESS(w.PreCommit());
  }
  auto ro = db->BeginReadOnlyContext();
  ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->GetTable(ro, "t"));
  const Index& idx = tbl.GetIndex(0);
  const uint64_t fresh_gen = tbl.LayoutGeneration();
  ASSERT_NE(fresh_gen, 0U);

  auto make_scan = [&](HighOp kind, size_t stats_rows, bool measured,
                       uint64_t gen, size_t planned_rows, size_t access_rows,
                       size_t ranges = 0) {
    auto hs = std::make_shared<HighScan>();
    hs->table = &tbl;
    if (kind == HighOp::kIndexScan || kind == HighOp::kIndexOnlyScan) {
      hs->index = &idx;
    }
    hs->schema = sc;
    hs->stats_rows = stats_rows;
    hs->stats_measured = measured;
    hs->generation = gen;
    hs->ranges.resize(ranges);
    for (auto& r : hs->ranges) r.index = &idx;
    LambOp op;
    op.op = kind;
    op.schema = sc;
    op.planned_rows = planned_rows;
    op.access_rows = access_rows;
    op.attrs = std::shared_ptr<const HighScan>(std::move(hs));
    return op;
  };

  // BitmapScan sizes from access_rows (sum of index scans), not output rows,
  // and scales with ranges.size().
  const HighProgram bm1(
      {make_scan(HighOp::kBitmapScan, 100000, true, fresh_gen, 10, 100000, 1)});
  const HighProgram bm2(
      {make_scan(HighOp::kBitmapScan, 100000, true, fresh_gen, 10, 100000, 3)});
  ASSERT_SUCCESS(bm1.GetStatus());
  ASSERT_SUCCESS(bm2.GetStatus());
  const size_t bm_base = high_detail::EstimateRowSetMemoryBytes(100000, 3);
  EXPECT_GE(bm1.Instructions().front().working_set_bytes, bm_base * 2);
  EXPECT_GT(bm2.Instructions().front().working_set_bytes,
            bm1.Instructions().front().working_set_bytes);

  // Window reserves >= 4x row-set bytes to stay above OocWindowSink's B_op/2.
  auto win_call = std::make_shared<WindowFunctionCallExpression>();
  win_call->function = "ROW_NUMBER";
  auto win_spec = std::make_shared<LambWindow::Spec>();
  win_spec->outputs.emplace_back("rn", win_call);
  LambOp win;
  win.op = HighOp::kWindow;
  win.schema = sc + Schema("w", {Column("rn", ValueType::kInt64)});
  win.inputs = {{0, {}, {}}};
  win.attrs = LambWindow{win_spec, std::nullopt, false, false};
  const HighProgram wp(
      {make_scan(HighOp::kScan, 50000, true, fresh_gen, 50000, 50000), win});
  ASSERT_SUCCESS(wp.GetStatus());
  EXPECT_GE(wp.Instructions().back().working_set_bytes,
            high_detail::EstimateRowSetMemoryBytes(50000, 3, 64) * 4);

  // Low-NDV VARCHAR GROUP BY with reliable stats does not reserve 256 MiB;
  // unmeasured/stale stats retain the unknown-cardinality floor.
  auto make_varchar_agg = [&](bool measured, uint64_t gen) {
    auto rspec = std::make_shared<LambReduceSpec>();
    rspec->groups.emplace_back("s", ColumnValueExp("t.s"));
    rspec->group_domain = 8;
    LambOp agg;
    agg.op = HighOp::kReduce;
    agg.schema = Schema("g", {Column("s", ValueType::kVarChar)});
    agg.planned_rows = 8;
    agg.inputs = {{0, {}, {}}};
    agg.attrs = std::shared_ptr<const LambReduceSpec>(std::move(rspec));
    return HighProgram(
        {make_scan(HighOp::kScan, 20000, measured, gen, 20000, 20000), agg});
  };
  const HighProgram vc_ok = make_varchar_agg(true, fresh_gen);
  const HighProgram vc_stale = make_varchar_agg(false, 0);
  ASSERT_SUCCESS(vc_ok.GetStatus());
  ASSERT_SUCCESS(vc_stale.GetStatus());
  EXPECT_LT(vc_ok.Instructions().back().working_set_bytes, size_t{16} << 20);
  EXPECT_GE(vc_stale.Instructions().back().working_set_bytes, size_t{4} << 20);
  EXPECT_LT(vc_stale.Instructions().back().working_set_bytes, size_t{64} << 20);

  // Measured-empty kScan and bounded kIndexScan (gen == 0) are reliable;
  // unmeasured or mismatched-generation kIndexScan are floored.
  auto join_ws = [&](LambOp build_scan) {
    LambOp probe;
    probe.op = HighOp::kValues;
    probe.schema = l_sc;
    probe.attrs = std::make_shared<const std::vector<Row>>(
        std::vector<Row>{Row({Value(int64_t{1})})});
    auto hj = std::make_shared<HighJoin>();
    hj->kind = JoinKind::kInner;
    hj->left_keys = {ColumnName("l", "k")};
    hj->right_keys = {ColumnName("t", "k")};
    LambOp join;
    join.op = HighOp::kJoin;
    join.schema = l_sc + sc;
    join.inputs = {{0, {}, {}}, {1, {}, {}}};
    join.attrs = std::shared_ptr<const HighJoin>(std::move(hj));
    HighProgram p({probe, std::move(build_scan), join});
    EXPECT_SUCCESS(p.GetStatus());
    return p.Instructions().back().working_set_bytes;
  };
  constexpr size_t kMinJoinFloor = size_t{4} << 20;
  constexpr size_t kFloor = size_t{64} << 20;
  EXPECT_LT(join_ws(make_scan(HighOp::kScan, 0, true, fresh_gen, 0, 0)),
            kFloor);
  EXPECT_LT(join_ws(make_scan(HighOp::kIndexScan, 5, true, 0, 5, 5)), kFloor);
  // With TryGrow (MB-3), unmeasured or mismatched-generation small kIndexScan
  // starts at the bounded 4 MiB floor instead of 64 MiB * 4 (R1-1).
  EXPECT_EQ(join_ws(make_scan(HighOp::kIndexScan, 5, false, 0, 5, 5)),
            kMinJoinFloor);
  EXPECT_EQ(
      join_ws(make_scan(HighOp::kIndexScan, 5, true, fresh_gen + 1, 5, 5)),
      kMinJoinFloor);

  // Plain OocBandJoinSource (ie_left_expr2 == nullptr) sizes WorkingSet from
  // 2x right input plus optional matched bitset for RIGHT/FULL outer joins.
  auto band_ws = [&](JoinKind kind, size_t r_rows) {
    auto hj = std::make_shared<HighJoin>();
    hj->kind = kind;
    hj->left_keys = {ColumnName("t", "k")};
    hj->right_keys = {ColumnName("t", "k")};
    hj->comparison = BinaryOperation::kLessThan;
    LambOp band;
    band.op = HighOp::kBandJoin;
    band.schema = sc + sc;
    band.inputs = {{0, {}, {}}, {1, {}, {}}};
    band.attrs = std::shared_ptr<const HighJoin>(std::move(hj));
    HighProgram p(
        {make_scan(HighOp::kScan, r_rows, true, fresh_gen, r_rows, r_rows),
         make_scan(HighOp::kScan, r_rows, true, fresh_gen, r_rows, r_rows),
         band});
    EXPECT_SUCCESS(p.GetStatus());
    return p.Instructions().back().working_set_bytes;
  };
  const size_t r_rows = 1000;
  const size_t inner_ws = band_ws(JoinKind::kInner, r_rows);
  const size_t right_ws = band_ws(JoinKind::kRightOuter, r_rows);
  const size_t full_ws = band_ws(JoinKind::kFullOuter, r_rows);
  EXPECT_GT(inner_ws, 0U);
  EXPECT_EQ(right_ws, inner_ws + (r_rows + 7) / 8);
  EXPECT_EQ(full_ws, inner_ws + (r_rows + 7) / 8);
  ASSERT_SUCCESS(ro.Abort());
}

TEST(HighProgramTest, MatchDedupsInputsSharesLiteralEqGroupsAndEmitsDivMagic) {
  using enum BinaryOperation;
  const Schema sc(
      "t", {Column("a", ValueType::kInt64), Column("b", ValueType::kInt64),
            Column("d", ValueType::kDouble), Column("s", ValueType::kVarChar),
            Column("n", ValueType::kNumeric)});
  const auto a = ColumnValueExp("t.a");
  const auto b = ColumnValueExp("t.b");

  const auto dedup =
      LambProjectionStage::Match(0, BinaryExpressionExp(a, kAdd, a), sc);
  ASSERT_TRUE(dedup);
  ASSERT_TRUE(dedup->program.Valid());
  EXPECT_EQ(dedup->inputs.size(), 1U);
  EXPECT_EQ(dedup->program.num_inputs, 1U);

  // Same INT64 column used both as a boolean predicate arm and as a value.
  const auto bool_mix = LambProjectionStage::Match(
      0,
      FunctionCallExp(
          "if",
          {a, BinaryExpressionExp(a, kAdd, ConstantValueExp(Value(1))), a}),
      sc);
  ASSERT_TRUE(bool_mix);
  EXPECT_TRUE(bool_mix->program.Valid());

  auto frame_eqs = [](const LambScalar& p) {
    std::vector<uint32_t> eqs;
    for (const auto& inst : p.code) {
      if (inst.kind == LambScalar::Kind::kFrameSlot) eqs.push_back(inst.rhs);
    }
    return eqs;
  };
  const auto same_int = LambProjectionStage::Match(
      0,
      BinaryExpressionExp(
          BinaryExpressionExp(a, kAdd, ConstantValueExp(Value(int64_t{7}))),
          kAdd,
          BinaryExpressionExp(b, kAdd, ConstantValueExp(Value(int64_t{7})))),
      sc);
  ASSERT_TRUE(same_int);
  const auto si_eq = frame_eqs(same_int->program);
  ASSERT_FALSE(si_eq.empty());
  for (uint32_t g : si_eq) EXPECT_EQ(g, si_eq.front());

  const auto signed_zero = LambProjectionStage::Match(
      0,
      BinaryExpressionExp(BinaryExpressionExp(ColumnValueExp("t.d"), kAdd,
                                              ConstantValueExp(Value(-0.0))),
                          kAdd,
                          BinaryExpressionExp(ColumnValueExp("t.d"), kAdd,
                                              ConstantValueExp(Value(0.0)))),
      sc);
  ASSERT_TRUE(signed_zero);
  EXPECT_EQ(signed_zero->program.imm_words.size(), 2U);
  EXPECT_NE(signed_zero->program.imm_words[0],
            signed_zero->program.imm_words[1]);
  const auto diff_dbl = LambProjectionStage::Match(
      0,
      BinaryExpressionExp(BinaryExpressionExp(ColumnValueExp("t.d"), kAdd,
                                              ConstantValueExp(Value(-3.5))),
                          kAdd,
                          BinaryExpressionExp(ColumnValueExp("t.d"), kAdd,
                                              ConstantValueExp(Value(3.5)))),
      sc);
  ASSERT_TRUE(diff_dbl);
  const auto dd_eq = frame_eqs(diff_dbl->program);
  ASSERT_EQ(dd_eq.size(), 2U);
  EXPECT_NE(dd_eq[0], dd_eq[1]);

  const auto same_str = LambProjectionStage::Match(
      0,
      BinaryExpressionExp(
          BinaryExpressionExp(ColumnValueExp("t.s"), kEquals,
                              ConstantValueExp(Value(std::string("hi")))),
          kOr,
          BinaryExpressionExp(ColumnValueExp("t.s"), kNotEquals,
                              ConstantValueExp(Value(std::string("hi"))))),
      sc);
  ASSERT_TRUE(same_str);
  const auto ss_eq = frame_eqs(same_str->program);
  ASSERT_FALSE(ss_eq.empty());
  for (uint32_t g : ss_eq) EXPECT_EQ(g, ss_eq.front());

  const Value nv = Value::Numeric(Numeric128::FromInt64(42, 2));
  const auto same_num = LambProjectionStage::Match(
      0,
      BinaryExpressionExp(BinaryExpressionExp(ColumnValueExp("t.n"), kAdd,
                                              ConstantValueExp(nv)),
                          kAdd, ConstantValueExp(nv)),
      sc);
  ASSERT_TRUE(same_num);
  const auto sn_eq = frame_eqs(same_num->program);
  ASSERT_FALSE(sn_eq.empty());
  for (uint32_t g : sn_eq) EXPECT_EQ(g, sn_eq.front());

  const Expression p0 = std::make_shared<ParameterSlot>(0, Value(int64_t{7}));
  const Expression p1 = std::make_shared<ParameterSlot>(1, Value(int64_t{7}));
  const auto params = LambProjectionStage::Match(
      0,
      BinaryExpressionExp(BinaryExpressionExp(a, kAdd, p0), kAdd,
                          BinaryExpressionExp(b, kAdd, p1)),
      sc);
  ASSERT_TRUE(params);
  const auto p_eq = frame_eqs(params->program);
  ASSERT_EQ(p_eq.size(), 2U);
  EXPECT_NE(p_eq[0], p_eq[1]);

  auto has_div_magic = [&](const Expression& e) {
    const auto m = LambProjectionStage::Match(0, e, sc);
    EXPECT_TRUE(m.has_value());
    if (!m) return false;
    EXPECT_TRUE(m->program.Valid());
    return std::ranges::any_of(m->program.code, [](const auto& inst) {
      return inst.kind == LambScalar::Kind::kDerivedFrame &&
             inst.GetDerivedKind() == LambScalar::DerivedKind::kDivMagicI64;
    });
  };
  const auto c3 = ConstantValueExp(Value(int64_t{3}));
  EXPECT_TRUE(has_div_magic(BinaryExpressionExp(a, kModulo, c3)));
  EXPECT_TRUE(has_div_magic(FunctionCallExp("div", {a, c3})));
  EXPECT_TRUE(has_div_magic(FunctionCallExp("mod", {a, c3})));
  EXPECT_FALSE(has_div_magic(BinaryExpressionExp(a, kModulo, b)));
}

TEST(HighProgramTest, UngroupedReduceIsBlockingDomainBoundary) {
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create("red_dom_" + RandomString()));
  const ScopeExit cleanup([&] { db->DeleteAll(); });
  const Schema sc("t", {Column("x", ValueType::kInt64)});
  {
    auto w = db->BeginContext();
    ASSERT_TRUE(db->CreateTable(w, sc).HasValue());
    ASSERT_SUCCESS(w.PreCommit());
  }
  auto ro = db->BeginReadOnlyContext();
  ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->GetTable(ro, "t"));
  const Plan scan = std::make_shared<FullScanPlan>(tbl, TableStatistics(sc));
  const Plan agg = std::make_shared<HashAggregatePlan>(
      scan,
      AggregatePayload{.aggregates = {{"s", AggregateExpressionExp(
                                                AggregationType::kSum,
                                                ColumnValueExp("t.x"))}}});

  const HighProgram prog = ImportHigh(agg);

  ASSERT_SUCCESS(prog.GetStatus());
  const std::string exp = prog.Explain();
  EXPECT_EQ(exp.find(",fused=1"), std::string::npos) << exp;
  ASSERT_SUCCESS(ro.Abort());
}

TEST(HighProgramTest, DisjunctiveBranchMaskRewritesEquiJoins) {
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create("r11_equi_" + RandomString()));
  const ScopeExit cleanup([&] { db->DeleteAll(); });
  auto ctx = db->BeginReadOnlyContext();
  const Schema lsc(
      "l", {Column("k", ValueType::kInt64), Column("a", ValueType::kInt64)});
  const Schema rsc(
      "r", {Column("k", ValueType::kInt64), Column("b", ValueType::kInt64)});
  const std::vector<Row> lrows{
      Row({Value(int64_t{1}), Value(int64_t{1})}),
      Row({Value(int64_t{2}), Value(int64_t{1})}),
      Row({Value(int64_t{3}), Value(int64_t{2})}),
      Row({Value(int64_t{4}), Value(int64_t{9})}),
  };
  const std::vector<Row> rrows{
      Row({Value(int64_t{1}), Value(int64_t{10})}),
      Row({Value(int64_t{2}), Value(int64_t{20})}),
      Row({Value(int64_t{3}), Value(int64_t{20})}),
      Row({Value(int64_t{99}), Value(int64_t{10})}),
  };
  auto eq = [](const char* col, int64_t v) {
    return BinaryExpressionExp(ColumnValueExp(col), BinaryOperation::kEquals,
                               ConstantValueExp(Value(v)));
  };
  const Expression pred = BinaryExpressionExp(
      BinaryExpressionExp(eq("l.a", 1), BinaryOperation::kAnd, eq("r.b", 10)),
      BinaryOperation::kOr,
      BinaryExpressionExp(eq("l.a", 2), BinaryOperation::kAnd, eq("r.b", 20)));
  auto run = [&](JoinKind kind) {
    auto plan = std::make_shared<ProductPlan>(
        std::make_shared<ValuesPlan>(lsc, lrows),
        std::vector<ColumnName>{ColumnName("l", "k")},
        std::make_shared<ValuesPlan>(rsc, rrows),
        std::vector<ColumnName>{ColumnName("r", "k")}, kind);
    plan->SetJoinNotes({false}, pred);
    HighProgram prog = ImportHigh(plan, {}, {}, LambBinding::kStatement);
    EXPECT_SUCCESS(prog.GetStatus());
    auto has_label = [&](std::string_view label) {
      return std::ranges::any_of(prog.Instructions(), [&](const LambOp& op) {
        return op.label == label;
      });
    };
    const std::string exp = prog.Explain();
    EXPECT_TRUE(has_label("DisjunctiveMaskL")) << exp;
    EXPECT_TRUE(has_label("DisjunctiveMaskR")) << exp;
    EXPECT_NE(exp.find("lamb:R11=1"), std::string::npos) << exp;
    HighQuery q{std::move(prog), {}, {}};
    PipelineGraph g;
    EXPECT_SUCCESS(PipelineLowering::LowerHigh(q, ctx, &g));
    PipelineExecutor exec(&ctx, std::move(g));
    std::vector<Row> out;
    DataChunk ch;
    while (exec.NextBatch(&ch) > 0) {
      for (size_t r = 0; r < ch.Size(); ++r) out.push_back(ch.RowAt(r));
    }
    EXPECT_SUCCESS(exec.GetStatus());
    std::ranges::sort(out, [](const Row& a, const Row& b) {
      return a[0].value.int_value < b[0].value.int_value;
    });
    return out;
  };

  const auto inner = run(JoinKind::kInner);
  const auto left = run(JoinKind::kLeftOuter);

  ASSERT_EQ(inner.size(), 2U);
  EXPECT_EQ(inner[0], Row({Value(int64_t{1}), Value(int64_t{1}),
                           Value(int64_t{1}), Value(int64_t{10})}));
  EXPECT_EQ(inner[1], Row({Value(int64_t{3}), Value(int64_t{2}),
                           Value(int64_t{3}), Value(int64_t{20})}));
  ASSERT_EQ(left.size(), 4U);
  EXPECT_EQ(left[0], inner[0]);
  EXPECT_EQ(left[1],
            Row({Value(int64_t{2}), Value(int64_t{1}), Value(), Value()}));
  EXPECT_EQ(left[2], inner[1]);
  EXPECT_EQ(left[3],
            Row({Value(int64_t{4}), Value(int64_t{9}), Value(), Value()}));
  ASSERT_SUCCESS(ctx.Abort());
}

TEST(HighProgramTest, ExplainEmitsRuleCountsDowngradesAndExplainIr) {
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create("exp_obs_" + RandomString()));
  const ScopeExit cleanup([&] { db->DeleteAll(); });
  const Schema sc(
      "t", {Column("k", ValueType::kInt64), Column("v", ValueType::kInt64)});
  {
    auto w = db->BeginContext();
    ASSERT_TRUE(db->CreateTable(w, sc).HasValue());
    ASSERT_SUCCESS(w.PreCommit());
  }
  auto ro = db->BeginReadOnlyContext();
  ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->GetTable(ro, "t"));
  const Plan vals = std::make_shared<ValuesPlan>(
      sc, std::vector<Row>{Row({Value(int64_t{2}), Value(int64_t{1})})});

  const auto stream_unord = ImportHigh(std::make_shared<StreamAggregatePlan>(
      vals, AggregatePayload{.group_keys = {{"k", ColumnValueExp("t.k")}}}));
  ASSERT_SUCCESS(stream_unord.GetStatus());
  EXPECT_NE(stream_unord.Explain().find("downgrade=StreamAgg:order_unproven"),
            std::string::npos)
      << stream_unord.Explain();

  const Plan ci_sorted = std::make_shared<SortPlan>(
      vals, std::vector<SortKey>{{ColumnValueExp("t.k"), true, true,
                                  Collation::kCaseInsensitive}});
  const auto stream_ci = ImportHigh(std::make_shared<StreamAggregatePlan>(
      ci_sorted,
      AggregatePayload{.group_keys = {{"k", ColumnValueExp("t.k")}}}));
  ASSERT_SUCCESS(stream_ci.GetStatus());
  EXPECT_NE(stream_ci.Explain().find("downgrade=StreamAgg:collation_mismatch"),
            std::string::npos)
      << stream_ci.Explain();

  const auto sd_unord = ImportHigh(std::make_shared<SortDistinctPlan>(vals));
  ASSERT_SUCCESS(sd_unord.GetStatus());
  EXPECT_NE(sd_unord.Explain().find("downgrade=SortDistinct:order_unproven"),
            std::string::npos)
      << sd_unord.Explain();

  LambOp vop;
  vop.op = HighOp::kValues;
  vop.schema = sc;
  vop.attrs = std::make_shared<const std::vector<Row>>(
      std::vector<Row>{Row({Value(int64_t{1}), Value(int64_t{2})})});
  LambOp inc;
  inc.op = HighOp::kIncrementalSort;
  inc.schema = sc;
  inc.inputs = {{0, {}, {}}};
  inc.attrs = LambIncrementalSort{
      {{ColumnValueExp("t.k"), true, true, Collation::kNone}},
      {{ColumnValueExp("t.v"), true, true, Collation::kNone}}};
  const HighProgram inc_prog({vop, inc});
  ASSERT_SUCCESS(inc_prog.GetStatus());
  EXPECT_NE(inc_prog.Explain().find(
                "downgrade=IncrementalSort:prefix_order_unproven"),
            std::string::npos)
      << inc_prog.Explain();

  const Plan r3_plan = std::make_shared<SelectionPlan>(
      vals,
      BinaryExpressionExp(
          BinaryExpressionExp(ColumnValueExp("t.k"),
                              BinaryOperation::kGreaterThan,
                              ConstantValueExp(Value(int64_t{10}))),
          BinaryOperation::kAnd,
          BinaryExpressionExp(ColumnValueExp("t.k"), BinaryOperation::kLessThan,
                              ConstantValueExp(Value(int64_t{5})))),
      vals->GetStats());
  PipelineLoweringOptions opts;
  opts.capture_explain = true;
  ASSIGN_OR_ASSERT_FAIL(PipelineGraph, r3_graph,
                        PipelineLowering::Lower(r3_plan, ro, opts));
  const std::string expected_ir = r3_graph.column_flow;
  PipelineExecutor r3_exec(&ro, std::move(r3_graph));
  EXPECT_EQ(r3_exec.ExplainIr(), expected_ir);
  EXPECT_NE(r3_exec.ExplainIr().find("Rules fired:"), std::string::npos)
      << r3_exec.ExplainIr();
  EXPECT_NE(r3_exec.ExplainIr().find("lamb:R3=1"), std::string::npos)
      << r3_exec.ExplainIr();

  auto hs = std::make_shared<HighScan>();
  hs->table = &tbl;
  hs->schema = sc;
  hs->where = BinaryExpressionExp(
      ColumnValueExp("t.k"), BinaryOperation::kEquals,
      std::make_shared<ParameterSlot>(0, Value(int64_t{1})));
  LambOp bm;
  bm.op = HighOp::kBitmapScan;
  bm.schema = sc;
  bm.attrs = std::shared_ptr<const HighScan>(std::move(hs));
  HighQuery bmq{HighProgram({bm}), {}, {}};
  ASSERT_SUCCESS(bmq.program.GetStatus());
  PipelineGraph bmg;
  bmg.capture_explain = true;
  ASSERT_SUCCESS(PipelineLowering::LowerHigh(bmq, ro, &bmg));
  EXPECT_NE(bmg.column_flow.find("downgrade=BitmapScan:parameter_slot"),
            std::string::npos)
      << bmg.column_flow;
  ASSERT_SUCCESS(ro.Abort());
}

TEST(HighProgramTest, FilterPushdownKeepsOnlyResidualSuffixInFilterOp) {
  if (!StageEvalEnabled()) GTEST_SKIP();
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create("filt_suf_" + RandomString()));
  const ScopeExit cleanup([&] { db->DeleteAll(); });
  const Schema sc(
      "t", {Column("a", ValueType::kInt64), Column("b", ValueType::kInt64)});
  {
    auto w = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->CreateTable(w, sc));
    for (int64_t i = 0; i < 20; ++i) {
      ASSERT_SUCCESS(
          tbl.Insert(w.txn_, Row({Value(i), Value(i % 7)})).GetStatus());
    }
    ASSERT_SUCCESS(w.PreCommit());
  }
  auto ro = db->BeginReadOnlyContext();
  ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->GetTable(ro, "t"));
  const Plan scan = std::make_shared<FullScanPlan>(
      tbl, TableStatistics(sc).ScaleToRows(20000));
  const Expression simple =
      BinaryExpressionExp(ColumnValueExp("t.a"), BinaryOperation::kGreaterThan,
                          ConstantValueExp(Value(int64_t{5})));
  const Expression sum = BinaryExpressionExp(
      ColumnValueExp("t.a"), BinaryOperation::kAdd, ColumnValueExp("t.b"));
  const Expression residual = BinaryExpressionExp(
      sum, BinaryOperation::kGreaterThan, ConstantValueExp(Value(int64_t{12})));
  const Plan sel = std::make_shared<SelectionPlan>(
      scan, BinaryExpressionExp(simple, BinaryOperation::kAnd, residual),
      scan->GetStats());
  const Plan proj = std::make_shared<ProjectionPlan>(
      sel, std::vector<NamedExpression>{{"s", sum}});

  PipelineLoweringOptions opts;
  opts.requested_dop = 2;
  ASSIGN_OR_ASSERT_FAIL(PipelineGraph, graph,
                        PipelineLowering::Lower(proj, ro, opts));
  ASSERT_FALSE(graph.stages.empty());
  std::ostringstream src_exp;
  graph.stages[0].source->DumpExplain(src_exp, 0);
  EXPECT_NE(src_exp.str().find("worker-filter"), std::string::npos)
      << src_exp.str();
  bool saw_filter = false;
  for (const auto& op : graph.stages[0].operators) {
    if (const auto* fop = dynamic_cast<const FilterOp*>(op.get())) {
      saw_filter = true;
      std::ostringstream f_exp;
      fop->DumpExplain(f_exp, 0);
      EXPECT_EQ(f_exp.str().find("> 5"), std::string::npos) << f_exp.str();
      EXPECT_NE(f_exp.str().find("12"), std::string::npos) << f_exp.str();
    }
  }
  EXPECT_TRUE(saw_filter);

  PipelineExecutor exec(&ro, std::move(graph));
  std::vector<int64_t> got;
  DataChunk ch;
  while (exec.NextBatch(&ch) > 0) {
    for (size_t r = 0; r < ch.Size(); ++r) {
      got.push_back(ch.RowAt(r)[0].value.int_value);
    }
  }
  ASSERT_SUCCESS(exec.GetStatus());
  std::ranges::sort(got);
  std::vector<int64_t> expected;
  for (int64_t i = 0; i < 20; ++i) {
    if (i > 5 && i + (i % 7) > 12) expected.push_back(i + (i % 7));
  }
  std::ranges::sort(expected);
  EXPECT_EQ(got, expected);
  ASSERT_SUCCESS(ro.Abort());
}

TEST(HighProgramTest, LoweringHonorsPlannerSearchIndexChoice) {
  if (platform::EnvTruthy("TINYLAMB_DISABLE_SEARCH_INDEX") ||
      platform::EnvTruthy("TINYLAMB_DISABLE_PARALLEL_SCAN")) {
    GTEST_SKIP();
  }
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create("si_choice_" + RandomString()));
  const ScopeExit cleanup([&] { db->DeleteAll(); });
  const Schema sc("si_t", {Column("id", ValueType::kInt64),
                           Column("a", ValueType::kVarChar),
                           Column("b", ValueType::kVarChar)});
  {
    auto w = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->CreateTable(w, sc));
    for (int64_t i = 0; i < 20; ++i) {
      ASSERT_SUCCESS(
          tbl.Insert(w.txn_,
                     Row({Value(i), Value(std::string("alpha beta")),
                          Value(std::string(i == 7 ? "quicksilver needle"
                                                   : "ordinary filler"))}))
              .GetStatus());
    }
    ASSERT_SUCCESS(db->CreateIndex(
        w, "si_t", IndexSchema("si_a", {1}, {}, IndexMode::kSearchBigram)));
    ASSERT_SUCCESS(db->CreateIndex(
        w, "si_t", IndexSchema("si_b", {2}, {}, IndexMode::kSearchBigram)));
    ASSERT_SUCCESS(w.PreCommit());
  }
  auto ro = db->BeginReadOnlyContext();
  ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->GetTable(ro, "si_t"));
  const Expression pred = BinaryExpressionExp(
      BinaryExpressionExp(ColumnValueExp("s.a"), BinaryOperation::kLike,
                          ConstantValueExp(Value(std::string("%alpha%")))),
      BinaryOperation::kAnd,
      BinaryExpressionExp(
          ColumnValueExp("s.b"), BinaryOperation::kLike,
          ConstantValueExp(Value(std::string("%quicksilver%")))));

  struct Result {
    std::vector<int64_t> ids;
    bool used_search_index{false};
    size_t filter_in{0};
  };
  auto run = [&](bool decide,
                 std::optional<FullScanPlan::SearchIndexChoice> choice) {
    auto fs = std::make_shared<FullScanPlan>(tbl, TableStatistics(sc));
    if (decide) fs->SetSearchIndexChoice(std::move(choice));
    const Plan renamed = std::make_shared<RelationRenamePlan>(fs, "s", "si_t");
    const Plan sel =
        std::make_shared<SelectionPlan>(renamed, pred, renamed->GetStats());
    PipelineLoweringOptions opts;
    opts.requested_dop = 1;
    auto g_or = PipelineLowering::Lower(sel, ro, opts);
    EXPECT_SUCCESS(g_or.GetStatus());
    PipelineGraph g = g_or.MoveValue();
    std::shared_ptr<PipelineSource> src = g.stages[0].source;
    std::shared_ptr<FilterOp> fop;
    for (const auto& op : g.stages[0].operators) {
      if (auto f = std::dynamic_pointer_cast<FilterOp>(op)) fop = std::move(f);
    }
    PipelineExecutor exec(&ro, std::move(g));
    Result res;
    DataChunk ch;
    while (exec.NextBatch(&ch) > 0) {
      for (size_t r = 0; r < ch.Size(); ++r) {
        res.ids.push_back(ch.RowAt(r)[0].value.int_value);
      }
    }
    EXPECT_SUCCESS(exec.GetStatus());
    std::ostringstream se;
    src->DumpExplain(se, 0);
    res.used_search_index =
        se.str().find("search_index_scans=1") != std::string::npos;
    if (fop) {
      if (const auto obs = fop->ObservedRows()) res.filter_in = obs->input;
    }
    return res;
  };

  const auto pick_b = run(
      true, FullScanPlan::SearchIndexChoice{1, "si_b", "quicksilver", false});
  const auto pick_none = run(true, std::nullopt);
  const auto bad_name = run(
      true, FullScanPlan::SearchIndexChoice{1, "wrong", "quicksilver", false});
  const auto bad_pos =
      run(true, FullScanPlan::SearchIndexChoice{99, "", "quicksilver", false});
  const auto undecided = run(false, std::nullopt);

  EXPECT_EQ(pick_b.ids, (std::vector<int64_t>{7}));
  EXPECT_TRUE(pick_b.used_search_index);
  EXPECT_EQ(pick_b.filter_in, 1U);
  EXPECT_EQ(pick_none.ids, (std::vector<int64_t>{7}));
  EXPECT_FALSE(pick_none.used_search_index);
  EXPECT_EQ(bad_name.ids, (std::vector<int64_t>{7}));
  EXPECT_FALSE(bad_name.used_search_index);
  EXPECT_EQ(bad_pos.ids, (std::vector<int64_t>{7}));
  EXPECT_FALSE(bad_pos.used_search_index);
  EXPECT_EQ(undecided.ids, (std::vector<int64_t>{7}));
  EXPECT_TRUE(undecided.used_search_index);
  EXPECT_EQ(undecided.filter_in, 20U);
  ASSERT_SUCCESS(ro.Abort());
}

TEST(HighProgramTest,
     R2PreservesDownstreamCardinalityFilterInputsAndJoinWorkingSet) {
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create("r2_card_" + RandomString()));
  const ScopeExit cleanup([&] { db->DeleteAll(); });
  const Schema t_sc(
      "t", {Column("i", ValueType::kInt64), Column("k", ValueType::kInt64)});
  const Schema m_sc(
      "m", {Column("i", ValueType::kInt64), Column("k", ValueType::kInt64)});
  const Schema a_sc("a", {Column("k", ValueType::kInt64)});
  const Schema b_sc("b", {Column("k", ValueType::kInt64)});
  {
    auto w = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->CreateTable(w, t_sc));
    (void)tbl;
    ASSERT_SUCCESS(w.PreCommit());
  }
  auto ro = db->BeginReadOnlyContext();
  ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->GetTable(ro, "t"));
  const uint64_t fresh_gen = tbl.LayoutGeneration();
  ASSERT_NE(fresh_gen, 0U);
  auto make_scan = [&](const Schema& sc, size_t rows) {
    auto hs = std::make_shared<HighScan>();
    hs->table = &tbl;
    hs->schema = sc;
    hs->stats_rows = rows;
    hs->stats_measured = true;
    hs->generation = fresh_gen;
    LambOp op;
    op.op = HighOp::kScan;
    op.schema = sc;
    op.planned_rows = rows;
    op.access_rows = rows;
    op.attrs = std::shared_ptr<const HighScan>(std::move(hs));
    return op;
  };
  auto eq = [](const char* col, int64_t v) {
    return BinaryExpressionExp(ColumnValueExp(col), BinaryOperation::kEquals,
                               ConstantValueExp(Value(v)));
  };
  const Expression residual = eq("m.k", 3);
  const TableStatistics m_stats = TableStatistics(m_sc).ScaleToRows(100);
  const size_t expected_partial = m_stats.Filter(m_sc, residual).Rows();
  ASSERT_GT(expected_partial, 0U);

  HighProgram::Tail code;
  code.push_back(make_scan(t_sc, 10000));
  LambOp f1;
  f1.op = HighOp::kFilter;
  f1.schema = t_sc;
  f1.predicate = eq("t.i", 7);
  f1.planned_rows = 100;
  f1.access_rows = 10000;
  f1.inputs = {{0, {}, {}}};
  code.push_back(std::move(f1));
  LambOp map;
  map.op = HighOp::kMap;
  map.schema = m_sc;
  map.columns = {{"i", ColumnValueExp("t.i")}, {"k", ColumnValueExp("t.k")}};
  map.planned_rows = 100;
  map.access_rows = 10000;
  map.inputs = {{1, {}, {}}};
  code.push_back(std::move(map));
  LambOp f2;
  f2.op = HighOp::kFilter;
  f2.label = "partial_after_r2";
  f2.schema = m_sc;
  f2.predicate =
      BinaryExpressionExp(eq("m.i", 7), BinaryOperation::kAnd, residual);
  f2.planned_rows = 10;
  f2.access_rows = 10000;
  f2.inputs = {{2, {}, {}}};
  code.push_back(std::move(f2));
  code.push_back(make_scan(a_sc, 500));
  auto hj1 = std::make_shared<HighJoin>();
  hj1->kind = JoinKind::kInner;
  hj1->left_keys = {ColumnName("a", "k")};
  hj1->right_keys = {ColumnName("m", "k")};
  LambOp j1;
  j1.op = HighOp::kJoin;
  j1.label = "inner_join";
  j1.schema = a_sc + m_sc;
  j1.planned_rows = 50;
  j1.access_rows = 10500;
  j1.inputs = {{4, {}, {}}, {3, {}, {}}};
  j1.attrs = std::shared_ptr<const HighJoin>(std::move(hj1));
  code.push_back(std::move(j1));
  code.push_back(make_scan(b_sc, 500));
  auto hj2 = std::make_shared<HighJoin>();
  hj2->kind = JoinKind::kInner;
  hj2->left_keys = {ColumnName("b", "k")};
  hj2->right_keys = {ColumnName("m", "k")};
  LambOp j2;
  j2.op = HighOp::kJoin;
  j2.label = "outer_join";
  j2.schema = b_sc + a_sc + m_sc;
  j2.planned_rows = 25;
  j2.access_rows = 11000;
  j2.inputs = {{6, {}, {}}, {5, {}, {}}};
  j2.attrs = std::shared_ptr<const HighJoin>(std::move(hj2));
  code.push_back(std::move(j2));
  auto rspec = std::make_shared<LambReduceSpec>();
  rspec->groups.emplace_back("k", ColumnValueExp("m.k"));
  rspec->group_domain = 8;
  LambOp agg;
  agg.op = HighOp::kReduce;
  agg.label = "agg_after_r2";
  agg.schema = Schema("g", {Column("k", ValueType::kInt64)});
  agg.planned_rows = 40;
  agg.access_rows = 11000;
  agg.inputs = {{7, {}, {}}};
  agg.attrs = std::shared_ptr<const LambReduceSpec>(std::move(rspec));
  code.push_back(std::move(agg));

  const HighProgram prog =
      LambEditor(std::move(code), {{3, m_stats}}, LambBinding::kStatement)
          .Finish();

  ASSERT_SUCCESS(prog.GetStatus());
  const std::string exp = prog.Explain();
  EXPECT_NE(exp.find("lamb:R2=1"), std::string::npos) << exp;
  EXPECT_NE(exp.find("lamb:R3=1"), std::string::npos) << exp;
  auto find_id = [&](std::string_view label) -> size_t {
    const auto ins = prog.Instructions();
    for (size_t i = 0; i < ins.size(); ++i) {
      if (ins[i].label == label) return i;
    }
    return ins.size();
  };
  const size_t f2_id = find_id("partial_after_r2");
  const size_t j1_id = find_id("inner_join");
  const size_t j2_id = find_id("outer_join");
  const size_t agg_id = find_id("agg_after_r2");
  ASSERT_LT(f2_id, prog.Instructions().size());
  ASSERT_LT(j1_id, prog.Instructions().size());
  ASSERT_LT(j2_id, prog.Instructions().size());
  ASSERT_LT(agg_id, prog.Instructions().size());
  EXPECT_EQ(prog.Cardinality(f2_id).rows, expected_partial);
  EXPECT_EQ(prog.Cardinality(j1_id).rows, 50U);
  EXPECT_EQ(prog.Cardinality(j1_id).access_rows, 10500U);
  EXPECT_LT(prog.Instructions()[j1_id].working_set_bytes, size_t{16} << 20);
  EXPECT_EQ(prog.Cardinality(j2_id).rows, 25U);
  EXPECT_EQ(prog.Cardinality(j2_id).access_rows, 11000U);
  EXPECT_LT(prog.Instructions()[j2_id].working_set_bytes, size_t{16} << 20);
  EXPECT_EQ(prog.Cardinality(agg_id).rows, 40U);
  EXPECT_EQ(prog.Cardinality(agg_id).access_rows, 11000U);
  EXPECT_EQ(prog.Instructions()[agg_id].ReduceSpec()->group_domain, 8U);
  ASSERT_SUCCESS(ro.Abort());
}

TEST(HighProgramTest, R11PreservesCardinalityAccessRowsAndJoinWorkingSet) {
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create("r11_card_" + RandomString()));
  const ScopeExit cleanup([&] { db->DeleteAll(); });
  const Schema l_sc(
      "l", {Column("k", ValueType::kInt64), Column("a", ValueType::kInt64)});
  const Schema r_sc(
      "r", {Column("k", ValueType::kInt64), Column("b", ValueType::kInt64)});
  {
    auto w = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->CreateTable(w, l_sc));
    (void)tbl;
    ASSERT_SUCCESS(w.PreCommit());
  }
  auto ro = db->BeginReadOnlyContext();
  ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->GetTable(ro, "l"));
  const uint64_t fresh_gen = tbl.LayoutGeneration();
  auto make_scan = [&](const Schema& sc, size_t rows) {
    auto hs = std::make_shared<HighScan>();
    hs->table = &tbl;
    hs->schema = sc;
    hs->stats_rows = rows;
    hs->stats_measured = true;
    hs->generation = fresh_gen;
    LambOp op;
    op.op = HighOp::kScan;
    op.schema = sc;
    op.planned_rows = rows;
    op.access_rows = rows;
    op.attrs = std::shared_ptr<const HighScan>(std::move(hs));
    return op;
  };
  auto eq = [](const char* col, int64_t v) {
    return BinaryExpressionExp(ColumnValueExp(col), BinaryOperation::kEquals,
                               ConstantValueExp(Value(v)));
  };
  const Expression or_pred = BinaryExpressionExp(
      BinaryExpressionExp(eq("l.a", 1), BinaryOperation::kAnd, eq("r.b", 10)),
      BinaryOperation::kOr,
      BinaryExpressionExp(eq("l.a", 2), BinaryOperation::kAnd, eq("r.b", 20)));
  HighProgram::Tail code;
  code.push_back(make_scan(l_sc, 200000));
  LambOp lf;
  lf.op = HighOp::kFilter;
  lf.schema = l_sc;
  lf.predicate =
      BinaryExpressionExp(eq("l.a", 1), BinaryOperation::kOr, eq("l.a", 2));
  lf.planned_rows = 19350;
  lf.access_rows = 200000;
  lf.inputs = {{0, {}, {}}};
  code.push_back(std::move(lf));
  code.push_back(make_scan(r_sc, 20000));
  LambOp rf;
  rf.op = HighOp::kFilter;
  rf.schema = r_sc;
  rf.predicate =
      BinaryExpressionExp(eq("r.b", 10), BinaryOperation::kOr, eq("r.b", 20));
  rf.planned_rows = 557;
  rf.access_rows = 20000;
  rf.inputs = {{2, {}, {}}};
  code.push_back(std::move(rf));
  auto hj = std::make_shared<HighJoin>();
  hj->kind = JoinKind::kInner;
  hj->left_keys = {ColumnName("l", "k")};
  hj->right_keys = {ColumnName("r", "k")};
  LambOp join;
  join.op = HighOp::kJoin;
  join.label = "or_join";
  join.schema = l_sc + r_sc;
  join.predicate = or_pred;
  join.planned_rows = 1447;
  join.access_rows = 220000;
  join.inputs = {{1, {}, {}}, {3, {}, {}}};
  join.attrs = std::shared_ptr<const HighJoin>(std::move(hj));
  code.push_back(std::move(join));
  auto rspec = std::make_shared<LambReduceSpec>();
  rspec->outputs.emplace_back(
      "cnt",
      AggregateExpressionExp(AggregationType::kCount, ColumnValueExp("*")));
  LambOp agg;
  agg.op = HighOp::kReduce;
  agg.schema = Schema("g", {Column("cnt", ValueType::kInt64)});
  agg.inputs = {{4, {}, {}}};
  agg.attrs = std::shared_ptr<const LambReduceSpec>(std::move(rspec));
  code.push_back(std::move(agg));

  HighProgram::Tail unk_code;
  LambOp dl;
  dl.op = HighOp::kDelta;
  dl.label = "dl";
  dl.schema = l_sc;
  unk_code.push_back(std::move(dl));
  LambOp dr;
  dr.op = HighOp::kDelta;
  dr.label = "dr";
  dr.schema = r_sc;
  unk_code.push_back(std::move(dr));
  auto uhj = std::make_shared<HighJoin>();
  uhj->kind = JoinKind::kInner;
  uhj->left_keys = {ColumnName("l", "k")};
  uhj->right_keys = {ColumnName("r", "k")};
  LambOp ujoin;
  ujoin.op = HighOp::kJoin;
  ujoin.schema = l_sc + r_sc;
  ujoin.predicate = or_pred;
  ujoin.inputs = {{0, {}, {}}, {1, {}, {}}};
  ujoin.attrs = std::shared_ptr<const HighJoin>(std::move(uhj));
  unk_code.push_back(std::move(ujoin));

  const HighProgram prog =
      LambEditor(std::move(code), {}, LambBinding::kStatement).Finish();
  const HighProgram unk_prog =
      LambEditor(std::move(unk_code), {}, LambBinding::kStatement).Finish();

  ASSERT_SUCCESS(prog.GetStatus());
  ASSERT_SUCCESS(unk_prog.GetStatus());
  const std::string exp = prog.Explain();
  EXPECT_NE(exp.find("lamb:R11=1"), std::string::npos) << exp;
  auto find_id = [](const HighProgram& p, std::string_view label) -> size_t {
    const auto ins = p.Instructions();
    for (size_t i = 0; i < ins.size(); ++i) {
      if (ins[i].label == label) return i;
    }
    return ins.size();
  };
  const size_t pre_l = find_id(prog, "DisjunctivePreFilterL");
  const size_t pre_r = find_id(prog, "DisjunctivePreFilterR");
  const size_t j_id = find_id(prog, "or_join");
  const size_t unmask = find_id(prog, "DisjunctiveUnmask");
  ASSERT_LT(pre_l, prog.Instructions().size());
  ASSERT_LT(pre_r, prog.Instructions().size());
  ASSERT_LT(j_id, prog.Instructions().size());
  ASSERT_LT(unmask, prog.Instructions().size());
  EXPECT_EQ(prog.Cardinality(pre_l).rows, 19350U);
  EXPECT_EQ(prog.Cardinality(pre_r).rows, 557U);
  EXPECT_EQ(prog.Cardinality(j_id).rows, 1447U);
  EXPECT_EQ(prog.Cardinality(j_id).access_rows, 220000U);
  EXPECT_EQ(prog.Instructions()[j_id].working_set_bytes, size_t{4} << 20);
  EXPECT_EQ(prog.Cardinality(unmask).rows, 1447U);
  EXPECT_EQ(prog.Cardinality(unmask).access_rows, 220000U);
  const auto& root_card = prog.Cardinality(prog.Output().producer);
  EXPECT_EQ(root_card.rows, 1U);
  EXPECT_EQ(root_card.access_rows, 220000U);
  EXPECT_EQ(root_card.WorkRows(), 220000U);
  LambCardinality ref_card;
  ref_card.rows = 1;
  ref_card.access_rows = 220000;
  EXPECT_EQ(root_card.RequestedDop(), ref_card.RequestedDop());
  const size_t unk_pre_l = find_id(unk_prog, "DisjunctivePreFilterL");
  const size_t unk_pre_r = find_id(unk_prog, "DisjunctivePreFilterR");
  ASSERT_LT(unk_pre_l, unk_prog.Instructions().size());
  ASSERT_LT(unk_pre_r, unk_prog.Instructions().size());
  EXPECT_FALSE(unk_prog.Cardinality(unk_pre_l).rows.has_value());
  EXPECT_FALSE(unk_prog.Cardinality(unk_pre_r).rows.has_value());
  ASSERT_SUCCESS(ro.Abort());
}

TEST(HighProgramTest, JoinAndSetPropagateAccessRowsOnlyWhenAllInputsKnown) {
  const Schema l_sc("l", {Column("k", ValueType::kInt64)});
  const Schema r_sc("r", {Column("k", ValueType::kInt64)});
  auto make_delta = [](const Schema& sc, const char* label, size_t access) {
    LambOp op;
    op.op = HighOp::kDelta;
    op.label = label;
    op.schema = sc;
    op.access_rows = access;
    return op;
  };
  auto make_join = [&](size_t l_access, size_t r_access) {
    auto hj = std::make_shared<HighJoin>();
    hj->kind = JoinKind::kInner;
    hj->left_keys = {ColumnName("l", "k")};
    hj->right_keys = {ColumnName("r", "k")};
    LambOp j;
    j.op = HighOp::kJoin;
    j.schema = l_sc + r_sc;
    j.inputs = {{0, {}, {}}, {1, {}, {}}};
    j.attrs = std::shared_ptr<const HighJoin>(std::move(hj));
    return HighProgram(
        {make_delta(l_sc, "l", l_access), make_delta(r_sc, "r", r_access), j});
  };
  auto make_union = [&](size_t a_access, size_t b_access) {
    LambOp s;
    s.op = HighOp::kSet;
    s.schema = l_sc;
    s.inputs = {{0, {}, {}}, {1, {}, {}}};
    s.attrs = LambSet{};
    return HighProgram(
        {make_delta(l_sc, "a", a_access), make_delta(l_sc, "b", b_access), s});
  };

  const HighProgram j_known = make_join(200000, 20000);
  const HighProgram j_partial = make_join(0, 1);
  const HighProgram s_known = make_union(10000, 20000);
  const HighProgram s_partial = make_union(10000, 0);

  ASSERT_SUCCESS(j_known.GetStatus());
  ASSERT_SUCCESS(j_partial.GetStatus());
  ASSERT_SUCCESS(s_known.GetStatus());
  ASSERT_SUCCESS(s_partial.GetStatus());
  EXPECT_EQ(j_known.Cardinality(2).access_rows, 220000U);
  EXPECT_FALSE(j_partial.Cardinality(2).access_rows.has_value());
  EXPECT_EQ(s_known.Cardinality(2).access_rows, 30000U);
  EXPECT_FALSE(s_partial.Cardinality(2).access_rows.has_value());
}

TEST(HighProgramTest, ImportHighPerKeyCollationAndLoweringAdmission) {
  namespace la = lowering_admission;
  Column ci_col("b", ValueType::kVarChar);
  ci_col.SetCollation(static_cast<uint8_t>(Collation::kCaseInsensitive));
  const Schema mixed_sc("t", {Column("a", ValueType::kVarChar), ci_col,
                              Column("v", ValueType::kInt64)});
  const auto vals = std::make_shared<ValuesPlan>(mixed_sc, std::vector<Row>{});
  const auto make_stream_agg = [&](Collation c0, Collation c1) {
    auto sorted = std::make_shared<SortPlan>(
        vals, std::vector<SortKey>{{ColumnValueExp("t.a"), true, true, c0},
                                   {ColumnValueExp("t.b"), true, true, c1}});
    AggregatePayload payload;
    payload.group_keys = {NamedExpression("a", ColumnValueExp("t.a")),
                          NamedExpression("b", ColumnValueExp("t.b"))};
    payload.aggregates = {NamedExpression(
        "s",
        AggregateExpressionExp(AggregationType::kSum, ColumnValueExp("t.v")))};
    return ImportHigh(std::make_shared<StreamAggregatePlan>(
        std::move(sorted), std::move(payload)));
  };

  // Swapped (und:ci, binary) shares the same summary OrderCollation() as
  // (binary, und:ci), so only per-key OrderCollationAt() catches the mismatch.
  const auto matched =
      make_stream_agg(Collation::kNone, Collation::kCaseInsensitive);
  const auto swapped =
      make_stream_agg(Collation::kCaseInsensitive, Collation::kNone);

  ASSERT_SUCCESS(matched.GetStatus());
  ASSERT_SUCCESS(swapped.GetStatus());
  ASSERT_NE(matched.Instructions().back().ReduceSpec(), nullptr);
  EXPECT_TRUE(matched.Instructions().back().ReduceSpec()->stream_aggregate);
  EXPECT_TRUE(matched.Instructions().back().downgrade.empty());
  ASSERT_NE(swapped.Instructions().back().ReduceSpec(), nullptr);
  EXPECT_FALSE(swapped.Instructions().back().ReduceSpec()->stream_aggregate);
  EXPECT_EQ(swapped.Instructions().back().downgrade,
            "StreamAgg:collation_mismatch");

  // StreamAgg admission.
  const Expression sum_v =
      AggregateExpressionExp(AggregationType::kSum, ColumnValueExp("t.v"));
  const Expression cnt_dist = std::make_shared<AggregateExpression>(
      AggregationType::kCount, ColumnValueExp("t.v"), /*distinct=*/true);
  const Expression compound = BinaryExpressionExp(
      sum_v, BinaryOperation::kAdd, ConstantValueExp(Value(int64_t{1})));
  const std::vector<Expression> gkeys{ColumnValueExp("t.a")};
  EXPECT_TRUE(la::CanLowerStreamAgg(std::span(&sum_v, 1), mixed_sc));
  EXPECT_FALSE(la::CanLowerStreamAgg(std::span(&cnt_dist, 1), mixed_sc));
  const std::vector<NamedExpression> ok_targets{{"a", ColumnValueExp("t.a")},
                                                {"s", sum_v}};
  const std::vector<NamedExpression> bad_targets{{"a", ColumnValueExp("t.a")},
                                                 {"s", compound}};
  EXPECT_TRUE(la::CanLowerStreamAggTargets(ok_targets, gkeys, mixed_sc));
  EXPECT_FALSE(la::CanLowerStreamAggTargets(bad_targets, gkeys, mixed_sc));
  EXPECT_FALSE(la::CanLowerStreamAggTargets(ok_targets, {}, mixed_sc));

  // SortDistinct admission.
  const Schema plain_sc(
      "p", {Column("a", ValueType::kInt64), Column("b", ValueType::kVarChar)});
  const Schema arr_sc("ar", {Column("a", ValueType::kArray)});
  const Schema st_sc("st", {Column("a", ValueType::kStruct)});
  const Schema dup_sc(
      "d", {Column("a", ValueType::kInt64), Column("a", ValueType::kInt64)});
  std::vector<Column> wide_cols;
  for (size_t i = 0; i <= la::kMaxImportedOrderKeys; ++i) {
    wide_cols.emplace_back("c" + std::to_string(i), ValueType::kInt64);
  }
  const Schema wide_sc("w", std::move(wide_cols));
  EXPECT_TRUE(la::CanLowerSortDistinct(plain_sc));
  EXPECT_FALSE(la::CanLowerSortDistinct(Schema{}));
  EXPECT_FALSE(la::CanLowerSortDistinct(mixed_sc));
  EXPECT_FALSE(la::CanLowerSortDistinct(arr_sc));
  EXPECT_FALSE(la::CanLowerSortDistinct(st_sc));
  EXPECT_FALSE(la::CanLowerSortDistinct(dup_sc));
  EXPECT_FALSE(la::CanLowerSortDistinct(wide_sc, {}, true));
  EXPECT_TRUE(la::CanLowerSortDistinct(wide_sc, {}, false));
  const std::vector<Expression> don_ok{ColumnValueExp("t.a")};
  const std::vector<Expression> don_ci{ColumnValueExp("t.b")};
  EXPECT_TRUE(la::CanLowerSortDistinct(mixed_sc, don_ok));
  EXPECT_FALSE(la::CanLowerSortDistinct(mixed_sc, don_ci));

  // IncrementalSort prefix & BitmapScan admission.
  const std::vector<Expression> pfx_ok{ColumnValueExp("t.a")};
  const std::vector<Expression> pfx_expr{
      BinaryExpressionExp(ColumnValueExp("t.v"), BinaryOperation::kAdd,
                          ConstantValueExp(Value(int64_t{1})))};
  EXPECT_TRUE(la::CanLowerIncrementalSortPrefix(mixed_sc, pfx_ok));
  EXPECT_FALSE(la::CanLowerIncrementalSortPrefix(mixed_sc, {}));
  EXPECT_FALSE(la::CanLowerIncrementalSortPrefix(mixed_sc, pfx_ok, false));
  EXPECT_FALSE(la::CanLowerIncrementalSortPrefix(mixed_sc, pfx_expr));
  const Expression lit_pred =
      BinaryExpressionExp(ColumnValueExp("t.v"), BinaryOperation::kEquals,
                          ConstantValueExp(Value(int64_t{1})));
  const Expression slot_pred = BinaryExpressionExp(
      ColumnValueExp("t.v"), BinaryOperation::kEquals,
      std::make_shared<ParameterSlot>(0, Value(int64_t{1})));
  EXPECT_TRUE(la::CanLowerBitmapScan(1, lit_pred));
  EXPECT_TRUE(la::CanLowerBitmapScan(2, nullptr));
  EXPECT_FALSE(la::CanLowerBitmapScan(0, lit_pred));
  EXPECT_FALSE(la::CanLowerBitmapScan(1, slot_pred));
}

TEST(HighProgramTest, ShrinkFixpointUnlocksBoundedSortAfterEmptyFold) {
  const Schema sc("a", {Column(ColumnName("a", "k"), ValueType::kInt64)});
  auto make_code = [&]() {
    HighProgram::Tail code;
    LambOp vals;
    vals.op = HighOp::kValues;
    vals.schema = sc;
    vals.attrs = std::make_shared<const std::vector<Row>>(
        std::vector<Row>{Row({Value(int64_t{3})}), Row({Value(int64_t{1})}),
                         Row({Value(int64_t{2})}), Row({Value(int64_t{4})})});
    code.push_back(std::move(vals));

    LambOp ord;
    ord.op = HighOp::kOrder;
    ord.schema = sc;
    ord.inputs = {{0, {}, {}}};
    ord.attrs = LambOrdering{
        {{ColumnValueExp("a.k"), true, true, Collation::kNone}}, 0};
    code.push_back(std::move(ord));

    LambOp slice;
    slice.op = HighOp::kSlice;
    slice.schema = sc;
    slice.inputs = {{1, {}, {}}};
    slice.attrs = LambSlice{2, 0};
    code.push_back(std::move(slice));

    LambOp empty;
    empty.op = HighOp::kEmpty;
    empty.schema = sc;
    code.push_back(std::move(empty));

    LambOp inter;
    inter.op = HighOp::kSet;
    inter.schema = sc;
    inter.inputs = {{1, {}, {}}, {3, {}, {}}};
    inter.attrs.emplace<LambSet>().operation = SetOperationKind::kIntersect;
    code.push_back(std::move(inter));

    LambOp uni;
    uni.op = HighOp::kSet;
    uni.schema = sc;
    uni.inputs = {{2, {}, {}}, {4, {}, {}}};
    uni.attrs.emplace<LambSet>().operation = SetOperationKind::kUnionAll;
    code.push_back(std::move(uni));
    return code;
  };

  const HighProgram reusable =
      LambEditor(make_code(), {}, LambBinding::kReusable).Finish();
  const HighProgram stmt =
      LambEditor(make_code(), {}, LambBinding::kStatement).Finish();

  ASSERT_SUCCESS(reusable.GetStatus());
  ASSERT_SUCCESS(stmt.GetStatus());
  EXPECT_NE(reusable.Explain().find("bounded_sort(rewritten=0)"),
            std::string::npos)
      << reusable.Explain();
  EXPECT_NE(stmt.Explain().find("empty_fold(rewritten=1)"), std::string::npos)
      << stmt.Explain();
  EXPECT_NE(stmt.Explain().find("bounded_sort(rewritten=1)"), std::string::npos)
      << stmt.Explain();
  EXPECT_TRUE(std::ranges::any_of(stmt.Instructions(), [](const LambOp& op) {
    return op.op == HighOp::kTopN;
  }));
}

TEST(HighProgramTest,
     ShrinkFixpointKeepsSingleSidedR11IdempotentAcrossCompact) {
  const Schema lschema("l", {Column(ColumnName("l", "a"), ValueType::kInt64),
                             Column(ColumnName("l", "c"), ValueType::kInt64)});
  const Schema rschema("r", {Column(ColumnName("r", "b"), ValueType::kInt64),
                             Column(ColumnName("r", "d"), ValueType::kInt64)});
  HighProgram::Tail code;
  LambOp lv;
  lv.op = HighOp::kValues;
  lv.schema = lschema;
  lv.attrs = std::make_shared<const std::vector<Row>>(
      std::vector<Row>{Row({Value(int64_t{1}), Value(int64_t{9})}),
                       Row({Value(int64_t{2}), Value(int64_t{1})})});
  code.push_back(std::move(lv));
  LambOp rv;
  rv.op = HighOp::kValues;
  rv.schema = rschema;
  rv.attrs = std::make_shared<const std::vector<Row>>(
      std::vector<Row>{Row({Value(int64_t{10}), Value(int64_t{5})})});
  code.push_back(std::move(rv));
  LambOp join;
  join.op = HighOp::kJoin;
  join.schema = lschema + rschema;
  join.inputs = {{0, {}, {}}, {1, {}, {}}};
  join.predicate = BinaryExpressionExp(
      BinaryExpressionExp(ColumnValueExp("l.a"), BinaryOperation::kEquals,
                          ConstantValueExp(Value(int64_t{1}))),
      BinaryOperation::kOr,
      BinaryExpressionExp(ColumnValueExp("l.c"), BinaryOperation::kLessThan,
                          ColumnValueExp("r.d")));
  auto meta = std::make_shared<HighJoin>();
  meta->kind = JoinKind::kInner;
  meta->nested_loop = true;
  join.attrs = std::move(meta);
  code.push_back(std::move(join));

  const HighProgram prog =
      LambEditor(std::move(code), {}, LambBinding::kStatement).Finish();

  ASSERT_SUCCESS(prog.GetStatus());
  const std::string exp = prog.Explain();
  EXPECT_NE(exp.find("lamb:R11=1"), std::string::npos) << exp;
  EXPECT_EQ(exp.find("lamb:R11=2"), std::string::npos) << exp;
  const auto mask_l_count = std::ranges::count_if(
      prog.Instructions(),
      [](const LambOp& op) { return op.label == "DisjunctiveMaskL"; });
  const auto mask_r_count = std::ranges::count_if(
      prog.Instructions(),
      [](const LambOp& op) { return op.label == "DisjunctiveMaskR"; });
  EXPECT_EQ(mask_l_count, 1);
  EXPECT_EQ(mask_r_count, 0);
}

TEST(HighProgramTest,
     PlannerOrderProofBridgeLowersWithoutDowngradeAndInvalidatesOnRebind) {
  const Schema sc(
      "t", {Column("r", ValueType::kInt64), Column("a", ValueType::kInt64),
            Column("b", ValueType::kInt64)});
  const Plan unordered = std::make_shared<ValuesPlan>(sc, std::vector<Row>{});
  const Plan alt_vals = std::make_shared<ValuesPlan>(sc, std::vector<Row>{});

  // 1. StreamAggregatePlan: planner_order_proven=true lowers without downgrade
  //    and advertises group-key order; false still downgrades; LambEditor
  //    ReplaceOperand invalidates planner_order_proven and downgrades cleanly.
  {
    AggregatePayload payload;
    payload.group_keys = {NamedExpression("r", ColumnValueExp("t.r"))};
    payload.aggregates = {NamedExpression(
        "sa",
        AggregateExpressionExp(AggregationType::kSum, ColumnValueExp("t.a")))};

    const HighProgram unproven = ImportHigh(
        std::make_shared<StreamAggregatePlan>(unordered, payload, false));
    ASSERT_SUCCESS(unproven.GetStatus());
    ASSERT_NE(unproven.Instructions().back().ReduceSpec(), nullptr);
    EXPECT_FALSE(unproven.Instructions().back().ReduceSpec()->stream_aggregate);
    EXPECT_EQ(unproven.Instructions().back().downgrade,
              "StreamAgg:order_unproven");

    const HighProgram proven = ImportHigh(
        std::make_shared<StreamAggregatePlan>(unordered, payload, true));
    ASSERT_SUCCESS(proven.GetStatus());
    const LambOp& red = proven.Instructions().back();
    ASSERT_NE(red.ReduceSpec(), nullptr);
    EXPECT_TRUE(red.ReduceSpec()->stream_aggregate);
    EXPECT_TRUE(red.ReduceSpec()->planner_order_proven);
    EXPECT_TRUE(red.downgrade.empty());
    ASSERT_EQ(red.provided_order.size(), 1U);
    EXPECT_EQ(red.provided_order[0].slot, 0U);

    // Rebinding the producer via LambEditor invalidates planner_order_proven.
    auto tail = HighProgram::Tail(proven.Instructions().begin(),
                                  proven.Instructions().end());
    LambOp alt_in;
    alt_in.op = HighOp::kValues;
    alt_in.schema = sc;
    alt_in.attrs = std::make_shared<const std::vector<Row>>();
    LambEditor edit(std::move(tail));
    ASSIGN_OR_ASSERT_FAIL(size_t, alt_id, edit.Insert(std::move(alt_in)));
    ASSERT_SUCCESS(edit.ReplaceOperand({1, 0}, alt_id));
    const HighProgram rebound = std::move(edit).Finish();
    ASSERT_SUCCESS(rebound.GetStatus());
    const LambOp& rred = rebound.Instructions()[rebound.Output().producer];
    ASSERT_NE(rred.ReduceSpec(), nullptr);
    EXPECT_FALSE(rred.ReduceSpec()->planner_order_proven);
    EXPECT_FALSE(rred.ReduceSpec()->stream_aggregate);
    EXPECT_EQ(rred.downgrade, "StreamAgg:order_unproven");
  }

  // 2. SortDistinctPlan: planner_order_proven=true promotes to kUniqueAdjacent
  //    with empty downgrade and passes Verify; false downgrades; rebind drops
  //    planner_order_proven and downgrades back to kDistinct.
  {
    const HighProgram unproven =
        ImportHigh(std::make_shared<SortDistinctPlan>(unordered, false));
    ASSERT_SUCCESS(unproven.GetStatus());
    EXPECT_EQ(unproven.Instructions().back().op, HighOp::kDistinct);
    EXPECT_EQ(unproven.Instructions().back().downgrade,
              "SortDistinct:order_unproven");

    const HighProgram proven =
        ImportHigh(std::make_shared<SortDistinctPlan>(unordered, true));
    ASSERT_SUCCESS(proven.GetStatus());
    EXPECT_EQ(proven.Instructions().back().op, HighOp::kUniqueAdjacent);
    EXPECT_TRUE(proven.Instructions().back().downgrade.empty());

    auto tail = HighProgram::Tail(proven.Instructions().begin(),
                                  proven.Instructions().end());
    LambOp alt_in;
    alt_in.op = HighOp::kValues;
    alt_in.schema = sc;
    alt_in.attrs = std::make_shared<const std::vector<Row>>();
    LambEditor edit(std::move(tail));
    ASSIGN_OR_ASSERT_FAIL(size_t, alt_id, edit.Insert(std::move(alt_in)));
    ASSERT_SUCCESS(edit.ReplaceOperand({1, 0}, alt_id));
    const HighProgram rebound = std::move(edit).Finish();
    ASSERT_SUCCESS(rebound.GetStatus());
    const LambOp& rdist = rebound.Instructions()[rebound.Output().producer];
    EXPECT_EQ(rdist.op, HighOp::kDistinct);
    EXPECT_EQ(rdist.downgrade, "SortDistinct:order_unproven");
  }

  // 3. IncrementalSortPlan: prefix_order_proven_by_planner=true stays
  //    kIncrementalSort with empty downgrade; false demotes to kOrder; rebind
  //    invalidates planner_prefix_proven and demotes to kOrder.
  {
    const std::vector<SortKey> pfx{{ColumnValueExp("t.a"), true, true}};
    const std::vector<SortKey> sfx{{ColumnValueExp("t.b"), true, true}};

    const HighProgram unproven = ImportHigh(
        std::make_shared<IncrementalSortPlan>(unordered, pfx, sfx, false));
    ASSERT_SUCCESS(unproven.GetStatus());
    EXPECT_EQ(unproven.Instructions().back().op, HighOp::kOrder);
    EXPECT_EQ(unproven.Instructions().back().downgrade,
              "IncrementalSort:prefix_order_unproven");

    const HighProgram proven = ImportHigh(
        std::make_shared<IncrementalSortPlan>(unordered, pfx, sfx, true));
    ASSERT_SUCCESS(proven.GetStatus());
    EXPECT_EQ(proven.Instructions().back().op, HighOp::kIncrementalSort);
    EXPECT_TRUE(proven.Instructions().back().downgrade.empty());
    ASSERT_EQ(proven.Instructions().back().provided_order.size(), 2U);

    auto tail = HighProgram::Tail(proven.Instructions().begin(),
                                  proven.Instructions().end());
    LambOp alt_in;
    alt_in.op = HighOp::kValues;
    alt_in.schema = sc;
    alt_in.attrs = std::make_shared<const std::vector<Row>>();
    LambEditor edit(std::move(tail));
    ASSIGN_OR_ASSERT_FAIL(size_t, alt_id, edit.Insert(std::move(alt_in)));
    ASSERT_SUCCESS(edit.ReplaceOperand({1, 0}, alt_id));
    const HighProgram rebound = std::move(edit).Finish();
    ASSERT_SUCCESS(rebound.GetStatus());
    const LambOp& rinc = rebound.Instructions()[rebound.Output().producer];
    EXPECT_EQ(rinc.op, HighOp::kOrder);
    EXPECT_EQ(rinc.downgrade, "IncrementalSort:prefix_order_unproven");
  }

  // 4. Distribution-preserving EliminateIdentityMaps retains planner order
  //    proofs across HighIR cleanup passes.
  {
    const Plan id_proj = std::make_shared<ProjectionPlan>(
        unordered, std::vector<NamedExpression>{
                       NamedExpression("r", ColumnValueExp("t.r")),
                       NamedExpression("a", ColumnValueExp("t.a")),
                       NamedExpression("b", ColumnValueExp("t.b"))});
    AggregatePayload payload;
    payload.group_keys = {NamedExpression("r", ColumnValueExp("t.r"))};
    payload.aggregates = {NamedExpression(
        "sa",
        AggregateExpressionExp(AggregationType::kSum, ColumnValueExp("t.a")))};
    const HighProgram prog = ImportHigh(
        std::make_shared<StreamAggregatePlan>(id_proj, payload, true));
    ASSERT_SUCCESS(prog.GetStatus());
    const LambOp& red = prog.Instructions()[prog.Output().producer];
    ASSERT_NE(red.ReduceSpec(), nullptr);
    EXPECT_TRUE(red.ReduceSpec()->stream_aggregate);
    EXPECT_TRUE(red.ReduceSpec()->planner_order_proven);
    EXPECT_TRUE(red.downgrade.empty());
  }
}

TEST(HighProgramTest, FusedScanFilterReduceAndGroupAggZeroCompaction) {
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create("fused_red_" + RandomString()));
  const ScopeExit cleanup([&] { db->DeleteAll(); });
  const Schema sc(
      "li",
      {Column("rf", ValueType::kInt64), Column("ls", ValueType::kInt64),
       Column("ext", ValueType::kDouble), Column("disc", ValueType::kDouble),
       Column("tax", ValueType::kDouble)});
  {
    auto w = db->BeginContext();
    ASSERT_TRUE(db->CreateTable(w, sc).HasValue());
    ASSIGN_OR_ASSERT_FAIL(Table, t, db->GetTable(w, "li"));
    for (int i = 0; i < 64; ++i) {
      ASSERT_TRUE(
          t.Insert(w.txn_, Row({Value(int64_t{i % 3}), Value(int64_t{i % 2}),
                                Value(100.0 + i), Value(0.04 + (i % 5) * 0.01),
                                Value(0.02)}))
              .HasValue());
    }
    ASSERT_SUCCESS(w.PreCommit());
  }
  auto ro = db->BeginReadOnlyContext();
  ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->GetTable(ro, "li"));
  const Plan scan = std::make_shared<FullScanPlan>(tbl, TableStatistics(sc));
  using Op = BinaryOperation;

  // Q1 shape: Scan -> Filter -> Ungrouped Reduce(SUM(ext * disc)).
  {
    const Expression pred = BinaryExpressionExp(
        BinaryExpressionExp(ColumnValueExp("li.disc"), Op::kGreaterThanEquals,
                            ConstantValueExp(Value(0.05))),
        Op::kAnd,
        BinaryExpressionExp(ColumnValueExp("li.disc"), Op::kLessThanEquals,
                            ConstantValueExp(Value(0.07))));
    const Plan sel = std::make_shared<SelectionPlan>(scan, pred);
    const Plan agg = std::make_shared<HashAggregatePlan>(
        sel, AggregatePayload{
                 .aggregates = {NamedExpression(
                     "rev", AggregateExpressionExp(
                                AggregationType::kSum,
                                BinaryExpressionExp(
                                    ColumnValueExp("li.ext"), Op::kMultiply,
                                    ColumnValueExp("li.disc"))))}});

    const HighProgram prog = ImportHigh(agg);

    ASSERT_SUCCESS(prog.GetStatus());
    const LambOp& red_op = prog.Instructions()[prog.Output().producer];
    ASSERT_EQ(red_op.op, HighOp::kReduce);
    ASSERT_NE(red_op.Reduction(), nullptr);
    const std::string exp = prog.Explain();
    EXPECT_NE(exp.find("fused=1,"), std::string::npos) << exp;

    HighQuery q{prog, {}, {}};
    PipelineGraph g;
    ASSERT_SUCCESS(PipelineLowering::LowerHigh(q, ro, &g));
    PipelineExecutor exec(&ro, std::move(g));
    DataChunk ch;
    double got = 0.0;
    size_t rows = 0;
    while (exec.NextBatch(&ch) > 0) {
      for (size_t r = 0; r < ch.Size(); ++r) {
        got = ch.RowAt(r)[0].value.double_value;
        ++rows;
      }
    }
    EXPECT_EQ(rows, 1U);
    double expected = 0.0;
    for (int i = 0; i < 64; ++i) {
      const double d = 0.04 + (i % 5) * 0.01;
      if (d >= 0.05 && d <= 0.07) expected += (100.0 + i) * d;
    }
    EXPECT_NEAR(got, expected, 1e-9);
    EXPECT_NE(exec.ExplainPipeline().find("fused_reduce_stages=1"),
              std::string::npos)
        << exec.ExplainPipeline();
    EXPECT_NE(exec.ExplainPipeline().find("selection_compactions=0"),
              std::string::npos)
        << exec.ExplainPipeline();
  }

  // Q2 shape: Scan -> Filter -> GroupAgg(GROUP BY rf, ls; 2 shared expressions
  // + COUNT(*)) verifies runtime selection passthrough & zero compaction.
  {
    const Expression pred =
        BinaryExpressionExp(ColumnValueExp("li.ext"), Op::kGreaterThan,
                            ConstantValueExp(Value(105.0)));
    const Plan sel = std::make_shared<SelectionPlan>(scan, pred);
    const Expression disc_price = BinaryExpressionExp(
        ColumnValueExp("li.ext"), Op::kMultiply,
        BinaryExpressionExp(ConstantValueExp(Value(1.0)), Op::kSubtract,
                            ColumnValueExp("li.disc")));
    const Expression charge = BinaryExpressionExp(
        disc_price, Op::kMultiply,
        BinaryExpressionExp(ConstantValueExp(Value(1.0)), Op::kAdd,
                            ColumnValueExp("li.tax")));
    const Plan agg = std::make_shared<HashAggregatePlan>(
        sel,
        AggregatePayload{
            .group_keys = {NamedExpression("rf", ColumnValueExp("li.rf")),
                           NamedExpression("ls", ColumnValueExp("li.ls"))},
            .aggregates = {
                NamedExpression("s1", AggregateExpressionExp(
                                          AggregationType::kSum, disc_price)),
                NamedExpression("s2", AggregateExpressionExp(
                                          AggregationType::kSum, charge)),
                NamedExpression("c",
                                AggregateExpressionExp(AggregationType::kCount,
                                                       ColumnValueExp("*"))),
            }});

    const HighProgram prog = ImportHigh(agg);

    ASSERT_SUCCESS(prog.GetStatus());
    const LambOp& red_op = prog.Instructions()[prog.Output().producer];
    ASSERT_NE(red_op.Reduction(), nullptr);
    const std::string exp = prog.Explain();
    EXPECT_NE(exp.find("fused=1,"), std::string::npos) << exp;

    HighQuery q{prog, {}, {}};
    PipelineGraph g;
    ASSERT_SUCCESS(PipelineLowering::LowerHigh(q, ro, &g));
    PipelineExecutor exec(&ro, std::move(g));
    DataChunk ch;
    size_t groups = 0;
    int64_t total_cnt = 0;
    while (exec.NextBatch(&ch) > 0) {
      for (size_t r = 0; r < ch.Size(); ++r) {
        total_cnt += ch.RowAt(r)[4].value.int_value;
        ++groups;
      }
    }
    EXPECT_EQ(groups, 6U);
    EXPECT_EQ(total_cnt, 58);
    EXPECT_NE(exec.ExplainPipeline().find("fused_reduce_stages=1"),
              std::string::npos)
        << exec.ExplainPipeline();
    EXPECT_NE(exec.ExplainPipeline().find("selection_compactions=0"),
              std::string::npos)
        << exec.ExplainPipeline();
  }
  ASSERT_SUCCESS(ro.Abort());
}

TEST(HighProgramTest, L12PartitionChainBindsJoinToReduceAndDistinct) {
  const Schema ls(
      "l", {Column("lk", ValueType::kInt64), Column("lv", ValueType::kInt64)});
  const Schema rs(
      "r", {Column("rk", ValueType::kInt64), Column("rv", ValueType::kInt64)});
  auto make_vals = [](const Schema& sc) {
    LambOp op;
    op.op = HighOp::kValues;
    op.schema = sc;
    op.attrs = std::make_shared<const std::vector<Row>>(std::vector<Row>{
        Row({Value(int64_t{1}), Value(int64_t{10})}),
        Row({Value(int64_t{2}), Value(int64_t{20})}),
    });
    return op;
  };
  auto build_prog = [&](JoinKind kind, bool null_safe, const std::string& tbl,
                        const std::string& key_col) {
    auto hj = std::make_shared<HighJoin>();
    hj->kind = kind;
    hj->left_keys = {ColumnName("l", "lk")};
    hj->right_keys = {ColumnName("r", "rk")};
    hj->null_safe = {null_safe};
    LambOp join;
    join.op = HighOp::kJoin;
    join.schema = ls + rs;
    join.inputs = {{0, {}, {}}, {1, {}, {}}};
    join.attrs = std::shared_ptr<const HighJoin>(std::move(hj));

    auto rspec = std::make_shared<LambReduceSpec>();
    rspec->groups.emplace_back("k", ColumnValueExp(ColumnName(tbl, key_col)));
    rspec->outputs.emplace_back(
        "s", AggregateExpressionExp(AggregationType::kSum,
                                    ColumnValueExp(ColumnName("l", "lv"))));
    LambOp red;
    red.op = HighOp::kReduce;
    red.schema = Schema(
        "a", {Column("k", ValueType::kInt64), Column("s", ValueType::kInt64)});
    red.inputs = {{2, {}, {}}};
    red.attrs = std::shared_ptr<const LambReduceSpec>(std::move(rspec));

    return HighProgram(
        {make_vals(ls), make_vals(rs), std::move(join), std::move(red)});
  };

  const HighProgram inner_left = build_prog(JoinKind::kInner, false, "l", "lk");
  const HighProgram inner_right =
      build_prog(JoinKind::kInner, false, "r", "rk");
  const HighProgram left_outer_left =
      build_prog(JoinKind::kLeftOuter, false, "l", "lk");
  const HighProgram left_outer_right =
      build_prog(JoinKind::kLeftOuter, false, "r", "rk");
  const HighProgram null_safe_inner =
      build_prog(JoinKind::kInner, true, "l", "lk");

  ASSERT_SUCCESS(inner_left.GetStatus());
  ASSERT_SUCCESS(inner_right.GetStatus());
  ASSERT_SUCCESS(left_outer_left.GetStatus());
  ASSERT_SUCCESS(left_outer_right.GetStatus());
  ASSERT_SUCCESS(null_safe_inner.GetStatus());

  auto expect_chained = [](const HighProgram& hp, bool want) {
    const auto code = hp.Instructions();
    size_t join_idx = SIZE_MAX;
    size_t red_idx = SIZE_MAX;
    for (size_t i = 0; i < code.size(); ++i) {
      if (code[i].op == HighOp::kJoin) join_idx = i;
      if (code[i].op == HighOp::kReduce) red_idx = i;
    }
    ASSERT_NE(join_idx, SIZE_MAX);
    ASSERT_NE(red_idx, SIZE_MAX);
    EXPECT_EQ(code[join_idx].partition_chain.has_value(), want) << hp.Explain();
    EXPECT_EQ(code[red_idx].partition_chain.has_value(), want) << hp.Explain();
    if (want) {
      EXPECT_EQ(code[join_idx].partition_chain->stage_index, 0U);
      EXPECT_EQ(code[red_idx].partition_chain->stage_index, 1U);
      EXPECT_EQ(code[join_idx].partition_chain->chain_length, 2U);
      EXPECT_EQ(code[red_idx].partition_chain->chain_length, 2U);
      EXPECT_NE(hp.Explain().find("l12_chain=0[0/2](keys=1)"),
                std::string::npos)
          << hp.Explain();
      EXPECT_NE(hp.Explain().find("l12_chain=0[1/2](keys=1)"),
                std::string::npos)
          << hp.Explain();
    }
  };

  expect_chained(inner_left, true);
  expect_chained(inner_right, true);
  expect_chained(left_outer_left, true);
  expect_chained(left_outer_right, false);
  expect_chained(null_safe_inner, false);

  HighProgram::Tail bad(inner_left.Instructions().begin(),
                        inner_left.Instructions().end());
  for (LambOp& op : bad) {
    if (op.op == HighOp::kJoin && op.partition_chain.has_value()) {
      op.partition_chain->stage_index = 1U;
    }
  }
  EXPECT_FALSE(VerifyLamb(bad, inner_left.Output()).ok());
}

TEST(HighProgramTest, ComplexPredicateOnSmallScanSkipsWorkerFilterPushdown) {
  if (!StageEvalEnabled()) GTEST_SKIP();
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create("wf_complex_" + RandomString()));
  const ScopeExit cleanup([&] { db->DeleteAll(); });
  const Schema sc(
      "t", {Column("a", ValueType::kInt64), Column("b", ValueType::kInt64),
            Column("c", ValueType::kInt64)});
  {
    auto w = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->CreateTable(w, sc));
    for (int64_t i = 0; i < 40; ++i) {
      ASSERT_SUCCESS(
          tbl.Insert(w.txn_, Row({Value(i % 8), Value(i % 5), Value(i % 3)}))
              .GetStatus());
    }
    ASSERT_SUCCESS(w.PreCommit());
  }
  auto ro = db->BeginReadOnlyContext();
  ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->GetTable(ro, "t"));

  // Build an 8-branch OR-of-ANDs predicate (> 24 AST nodes).
  Expression complex_pred;
  for (int64_t br = 0; br < 8; ++br) {
    const Expression eq_a =
        BinaryExpressionExp(ColumnValueExp("t.a"), BinaryOperation::kEquals,
                            ConstantValueExp(Value(br)));
    const Expression eq_b =
        BinaryExpressionExp(ColumnValueExp("t.b"), BinaryOperation::kEquals,
                            ConstantValueExp(Value(br % 3)));
    const Expression eq_c =
        BinaryExpressionExp(ColumnValueExp("t.c"), BinaryOperation::kEquals,
                            ConstantValueExp(Value(br % 2)));
    const Expression branch = BinaryExpressionExp(
        BinaryExpressionExp(eq_a, BinaryOperation::kAnd, eq_b),
        BinaryOperation::kAnd, eq_c);
    complex_pred = complex_pred
                       ? BinaryExpressionExp(std::move(complex_pred),
                                             BinaryOperation::kOr, branch)
                       : branch;
  }
  const Expression simple_pred =
      BinaryExpressionExp(ColumnValueExp("t.a"), BinaryOperation::kEquals,
                          ConstantValueExp(Value(int64_t{3})));

  auto has_worker_filter = [&](size_t est_rows, const Expression& pred,
                               size_t* out_rows) {
    const Plan scan = std::make_shared<FullScanPlan>(
        tbl, TableStatistics(sc).ScaleToRows(est_rows));
    const Plan sel =
        std::make_shared<SelectionPlan>(scan, pred, scan->GetStats());
    PipelineLoweringOptions opts;
    opts.requested_dop = 2;
    auto graph_or = PipelineLowering::Lower(sel, ro, opts);
    EXPECT_TRUE(graph_or.HasValue());
    if (!graph_or.HasValue()) return false;
    std::ostringstream src_exp;
    graph_or.Value().stages[0].source->DumpExplain(src_exp, 0);
    const bool pushed =
        src_exp.str().find("worker-filter") != std::string::npos;
    if (out_rows != nullptr) {
      PipelineExecutor exec(&ro, std::move(graph_or.Value()));
      DataChunk ch;
      size_t cnt = 0;
      while (exec.NextBatch(&ch) > 0) cnt += ch.Size();
      EXPECT_TRUE(exec.GetStatus().ok());
      *out_rows = cnt;
    }
    return pushed;
  };

  size_t small_complex_rows = 0;
  size_t large_complex_rows = 0;
  const bool small_complex_pushed =
      has_worker_filter(1200, complex_pred, &small_complex_rows);
  const bool small_simple_pushed =
      has_worker_filter(1200, simple_pred, nullptr);
  const bool large_complex_pushed =
      has_worker_filter(30000, complex_pred, &large_complex_rows);

  EXPECT_FALSE(small_complex_pushed);
  EXPECT_TRUE(small_simple_pushed);
  EXPECT_TRUE(large_complex_pushed);
  EXPECT_GT(small_complex_rows, 0U);
  EXPECT_EQ(small_complex_rows, large_complex_rows);
  ASSERT_SUCCESS(ro.Abort());
}

TEST(HighProgramTest,
     L1bWaveBoundaryReoptsOnTenXUnderAndOverEstimationAndPreservesSnapshot) {
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create("l1b_wave_" + RandomString()));
  const ScopeExit cleanup([&] { db->DeleteAll(); });
  const Schema sc_a(
      "wa", {Column("k", ValueType::kInt64), Column("g", ValueType::kInt64)});
  const Schema sc_b(
      "wb", {Column("k", ValueType::kInt64), Column("v", ValueType::kInt64)});
  {
    auto w = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, ta, db->CreateTable(w, sc_a));
    ASSIGN_OR_ASSERT_FAIL(Table, tb, db->CreateTable(w, sc_b));
    for (int64_t i = 0; i < 500; ++i) {
      ASSERT_SUCCESS(
          ta.Insert(w.txn_, Row({Value(i), Value(i % 10)})).GetStatus());
    }
    for (int64_t i = 0; i < 120; ++i) {
      ASSERT_SUCCESS(
          tb.Insert(w.txn_, Row({Value(i), Value(i * 3)})).GetStatus());
    }
    ASSERT_SUCCESS(db->RefreshStatistics(w, "wa"));
    ASSERT_SUCCESS(db->RefreshStatistics(w, "wb"));
    ASSERT_SUCCESS(w.PreCommit());
  }

  auto ro = db->BeginReadOnlyContext();
  ASSIGN_OR_ASSERT_FAIL(Table, ta, db->GetTable(ro, "wa"));
  ASSIGN_OR_ASSERT_FAIL(Table, tb, db->GetTable(ro, "wb"));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TableStatistics>, st_a,
                        ro.GetStats("wa"));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TableStatistics>, st_b,
                        ro.GetStats("wb"));

  auto drain_rows = [](Executor& exec) {
    std::vector<Row> rows;
    DataChunk ch;
    while (exec->NextBatch(&ch) > 0) {
      for (size_t i = 0; i < ch.Size(); ++i) {
        rows.push_back(ch.RowAt(i));
      }
    }
    EXPECT_TRUE(exec->GetStatus().ok()) << exec->GetStatus();
    return rows;
  };

  // Case 1: 100x underestimation on Wave-1 HashAggregate (est=5, actual=500)
  // feeding HashJoin with 120-row wb -> triggers L1b and flips build side.
  {
    Plan scan_a = std::make_shared<FullScanPlan>(ta, *st_a);
    AggregatePayload p1{
        .group_keys = {NamedExpression("k", ColumnValueExp("wa.k"))},
        .aggregates = {NamedExpression(
            "cnt", std::make_shared<AggregateExpression>(
                       AggregationType::kCount, ConstantValueExp(Value(1))))},
        .estimated_groups = 5.0,
    };
    Plan wave1 = std::make_shared<HashAggregatePlan>(scan_a, std::move(p1));
    Plan scan_b = std::make_shared<FullScanPlan>(tb, *st_b);
    auto join = std::make_shared<ProductPlan>(
        wave1, std::vector<ColumnName>{ColumnName("", "k")}, scan_b,
        std::vector<ColumnName>{ColumnName("wb", "k")}, HashJoinMode::kInMemory,
        JoinKind::kInner);
    ASSERT_TRUE(join->BuildLeft());

    PipelineLoweringOptions opts;
    opts.capture_explain = true;
    opts.requested_dop = 2;
    ASSIGN_OR_ASSERT_FAIL(Executor, exec,
                          PipelineLowering::LowerToExecutor(join, ro, opts));
    auto* l1b = dynamic_cast<AdaptiveWaveBoundaryExecutor*>(exec.get());
    ASSERT_NE(l1b, nullptr);
    const auto rows = drain_rows(exec);
    EXPECT_EQ(rows.size(), 120U);
    EXPECT_EQ(l1b->LastStats().triggered, 1U);
    EXPECT_EQ(l1b->LastStats().flipped_joins, 1U);
    EXPECT_EQ(l1b->ActualWaveRows(), 500U);
    std::ostringstream exp;
    exec->Explain(exp, 0);
    EXPECT_NE(exp.str().find("L1bWaveReopt("), std::string::npos) << exp.str();
    EXPECT_NE(exp.str().find("triggered=true"), std::string::npos) << exp.str();
    EXPECT_NE(exp.str().find("flipped_joins=1"), std::string::npos)
        << exp.str();
  }

  // Case 2: 40x overestimation on Wave-1 HashAggregate (est=400, actual=10)
  // on 2-key (g, g % 2) feeding a coarse downstream HashAggregate on (g) ->
  // not an L12 partition chain (keys differ), so L1b triggers and adapts agg.
  {
    Plan scan_a = std::make_shared<FullScanPlan>(ta, *st_a);
    AggregatePayload p1{
        .group_keys = {NamedExpression("g", ColumnValueExp("wa.g")),
                       NamedExpression("g2", BinaryExpressionExp(
                                                 ColumnValueExp("wa.g"),
                                                 BinaryOperation::kModulo,
                                                 ConstantValueExp(Value(2))))},
        .aggregates = {NamedExpression(
            "c1", std::make_shared<AggregateExpression>(
                      AggregationType::kCount, ConstantValueExp(Value(1))))},
        .estimated_groups = 400.0,
    };
    Plan wave1 = std::make_shared<HashAggregatePlan>(scan_a, std::move(p1));
    AggregatePayload p2{
        .group_keys = {NamedExpression("g", ColumnValueExp("g"))},
        .aggregates = {NamedExpression(
            "c2", std::make_shared<AggregateExpression>(AggregationType::kSum,
                                                        ColumnValueExp("c1")))},
        .estimated_groups = 400.0,
    };
    Plan root = std::make_shared<HashAggregatePlan>(wave1, std::move(p2));

    ASSIGN_OR_ASSERT_FAIL(Executor, exec,
                          PipelineLowering::LowerToExecutor(root, ro));
    auto* l1b = dynamic_cast<AdaptiveWaveBoundaryExecutor*>(exec.get());
    ASSERT_NE(l1b, nullptr);
    const auto rows = drain_rows(exec);
    EXPECT_EQ(rows.size(), 10U);
    EXPECT_EQ(l1b->LastStats().triggered, 1U);
    EXPECT_EQ(l1b->LastStats().adapted_aggs, 1U);
    EXPECT_EQ(l1b->ActualWaveRows(), 10U);
  }

  // Case 3: Accurate estimate (< 10x) must NOT trigger re-optimization.
  {
    Plan scan_a = std::make_shared<FullScanPlan>(ta, *st_a);
    AggregatePayload p1{
        .group_keys = {NamedExpression("k", ColumnValueExp("wa.k"))},
        .aggregates = {NamedExpression(
            "cnt", std::make_shared<AggregateExpression>(
                       AggregationType::kCount, ConstantValueExp(Value(1))))},
        .estimated_groups = 400.0,
    };
    Plan wave1 = std::make_shared<HashAggregatePlan>(scan_a, std::move(p1));
    Plan scan_b = std::make_shared<FullScanPlan>(tb, *st_b);
    auto join = std::make_shared<ProductPlan>(
        wave1, std::vector<ColumnName>{ColumnName("", "k")}, scan_b,
        std::vector<ColumnName>{ColumnName("wb", "k")}, HashJoinMode::kInMemory,
        JoinKind::kInner);

    ASSIGN_OR_ASSERT_FAIL(Executor, exec,
                          PipelineLowering::LowerToExecutor(join, ro));
    auto* l1b = dynamic_cast<AdaptiveWaveBoundaryExecutor*>(exec.get());
    ASSERT_NE(l1b, nullptr);
    const auto rows = drain_rows(exec);
    EXPECT_EQ(rows.size(), 120U);
    EXPECT_EQ(l1b->LastStats().triggered, 0U);
    EXPECT_EQ(l1b->LastStats().flipped_joins, 0U);
  }

  // Case 4: MVCC snapshot isolation across Wave 1 -> Wave 2 and cooperative
  // timeout cancellation.
  {
    auto w2 = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, tb2, db->GetTable(w2, "wb"));
    ASSERT_SUCCESS(
        tb2.Insert(w2.txn_, Row({Value(int64_t{499}), Value(int64_t{9999})}))
            .GetStatus());
    ASSERT_SUCCESS(w2.PreCommit());

    Plan scan_a = std::make_shared<FullScanPlan>(ta, *st_a);
    AggregatePayload p1{
        .group_keys = {NamedExpression("k", ColumnValueExp("wa.k"))},
        .aggregates = {NamedExpression(
            "cnt", std::make_shared<AggregateExpression>(
                       AggregationType::kCount, ConstantValueExp(Value(1))))},
        .estimated_groups = 5.0,
    };
    Plan wave1 = std::make_shared<HashAggregatePlan>(scan_a, std::move(p1));
    Plan scan_b = std::make_shared<FullScanPlan>(tb, *st_b);
    auto join = std::make_shared<ProductPlan>(
        wave1, std::vector<ColumnName>{ColumnName("", "k")}, scan_b,
        std::vector<ColumnName>{ColumnName("wb", "k")}, HashJoinMode::kInMemory,
        JoinKind::kInner);

    ASSIGN_OR_ASSERT_FAIL(Executor, exec,
                          PipelineLowering::LowerToExecutor(join, ro));
    const auto rows = drain_rows(exec);
    EXPECT_EQ(rows.size(), 120U);

    // Expired cooperative deadline must cancel cleanly before Wave 1 runs.
    Transaction::ScopedThreadStatementDeadline expired(/*deadline_ns=*/1);
    ASSIGN_OR_ASSERT_FAIL(Executor, exec_to,
                          PipelineLowering::LowerToExecutor(join, ro));
    DataChunk ch;
    EXPECT_EQ(exec_to->NextBatch(&ch), 0U);
    EXPECT_EQ(exec_to->GetStatus().GetCode(), StatusCode::kQueryCanceled);
  }

  // Case 5: TryReassociateInnerJoinChain preserves qualified column schemas
  // with overlapping column names (`k` in X, Y, Z) under outer Selection and
  // Projection referencing qualified `wy.*` and `wz.*`.
  {
    const Schema sc_y(
        "wy", {Column("k", ValueType::kInt64), Column("v", ValueType::kInt64)});
    const Schema sc_z(
        "wz", {Column("k", ValueType::kInt64), Column("w", ValueType::kInt64)});
    {
      auto w3 = db->BeginContext();
      ASSIGN_OR_ASSERT_FAIL(Table, ty, db->CreateTable(w3, sc_y));
      ASSIGN_OR_ASSERT_FAIL(Table, tz, db->CreateTable(w3, sc_z));
      for (int64_t i = 0; i < 400; ++i) {
        ASSERT_SUCCESS(
            ty.Insert(w3.txn_, Row({Value(i), Value(i * 10)})).GetStatus());
      }
      for (int64_t i = 0; i < 40; ++i) {
        ASSERT_SUCCESS(
            tz.Insert(w3.txn_, Row({Value(i), Value(i * 100)})).GetStatus());
      }
      ASSERT_SUCCESS(db->RefreshStatistics(w3, "wy"));
      ASSERT_SUCCESS(db->RefreshStatistics(w3, "wz"));
      ASSERT_SUCCESS(w3.PreCommit());
    }
    auto ro2 = db->BeginReadOnlyContext();
    ASSIGN_OR_ASSERT_FAIL(Table, ta2, db->GetTable(ro2, "wa"));
    ASSIGN_OR_ASSERT_FAIL(Table, ty, db->GetTable(ro2, "wy"));
    ASSIGN_OR_ASSERT_FAIL(Table, tz, db->GetTable(ro2, "wz"));
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TableStatistics>, sta2,
                          ro2.GetStats("wa"));
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TableStatistics>, sty,
                          ro2.GetStats("wy"));
    ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TableStatistics>, stz,
                          ro2.GetStats("wz"));

    Plan scan_a = std::make_shared<FullScanPlan>(ta2, *sta2);
    AggregatePayload p1{
        .group_keys = {NamedExpression("k", ColumnValueExp("wa.k"))},
        .aggregates = {NamedExpression(
            "cnt", std::make_shared<AggregateExpression>(
                       AggregationType::kCount, ConstantValueExp(Value(1))))},
        .estimated_groups = 5.0,
    };
    Plan wave1 = std::make_shared<HashAggregatePlan>(scan_a, std::move(p1));
    Plan scan_y = std::make_shared<FullScanPlan>(ty, *sty);
    Plan scan_z = std::make_shared<FullScanPlan>(tz, *stz);
    Plan xy = std::make_shared<ProductPlan>(
        wave1, std::vector<ColumnName>{ColumnName("", "k")}, scan_y,
        std::vector<ColumnName>{ColumnName("wy", "k")}, HashJoinMode::kInMemory,
        JoinKind::kInner);
    Plan xyz = std::make_shared<ProductPlan>(
        xy, std::vector<ColumnName>{ColumnName("", "k")}, scan_z,
        std::vector<ColumnName>{ColumnName("wz", "k")}, HashJoinMode::kInMemory,
        JoinKind::kInner);
    Expression filt = BinaryExpressionExp(ColumnValueExp("wy.k"),
                                          BinaryOperation::kGreaterThanEquals,
                                          ConstantValueExp(Value(int64_t{10})));
    Plan sel = std::make_shared<SelectionPlan>(xyz, filt, xyz->GetStats());
    Plan proj = std::make_shared<ProjectionPlan>(
        sel, std::vector<NamedExpression>{
                 NamedExpression("yk", ColumnValueExp("wy.k")),
                 NamedExpression("yv", ColumnValueExp("wy.v")),
                 NamedExpression("zk", ColumnValueExp("wz.k")),
                 NamedExpression("zw", ColumnValueExp("wz.w")),
             });

    ASSIGN_OR_ASSERT_FAIL(Executor, exec,
                          PipelineLowering::LowerToExecutor(proj, ro2));
    auto* l1b = dynamic_cast<AdaptiveWaveBoundaryExecutor*>(exec.get());
    ASSERT_NE(l1b, nullptr);
    const auto rows = drain_rows(exec);
    EXPECT_EQ(rows.size(), 30U);
    EXPECT_EQ(l1b->LastStats().triggered, 1U);
    EXPECT_EQ(l1b->LastStats().reassociated_joins, 1U);
    for (const Row& r : rows) {
      const int64_t k = r[0].AsInt64();
      EXPECT_GE(k, 10);
      EXPECT_LT(k, 40);
      EXPECT_EQ(r[1].AsInt64(), k * 10);
      EXPECT_EQ(r[2].AsInt64(), k);
      EXPECT_EQ(r[3].AsInt64(), k * 100);
    }
    ASSERT_SUCCESS(ro2.Abort());
  }

  // Case 6: Tight bounded ProcessMemoryBudget spills Wave-1 published tiles
  // cleanly so Wave 2 succeeds with 0 OOM; ultra-tiny budget (<= 512 KiB) and
  // small options.post_limit (<= 64) skip L1b and run as one PipelineExecutor.
  {
    Plan scan_a = std::make_shared<FullScanPlan>(ta, *st_a);
    AggregatePayload p1{
        .group_keys = {NamedExpression("k", ColumnValueExp("wa.k"))},
        .aggregates = {NamedExpression(
            "cnt", std::make_shared<AggregateExpression>(
                       AggregationType::kCount, ConstantValueExp(Value(1))))},
        .estimated_groups = 5.0,
    };
    Plan wave1 = std::make_shared<HashAggregatePlan>(scan_a, std::move(p1));
    Plan scan_b = std::make_shared<FullScanPlan>(tb, *st_b);
    auto join = std::make_shared<ProductPlan>(
        wave1, std::vector<ColumnName>{ColumnName("", "k")}, scan_b,
        std::vector<ColumnName>{ColumnName("wb", "k")}, HashJoinMode::kInMemory,
        JoinKind::kInner);

    // Small options.post_limit skips L1b.
    {
      PipelineLoweringOptions lim_opts;
      lim_opts.post_limit = 16;
      ASSIGN_OR_ASSERT_FAIL(
          Executor, exec_lim,
          PipelineLowering::LowerToExecutor(join, ro, lim_opts));
      EXPECT_EQ(dynamic_cast<AdaptiveWaveBoundaryExecutor*>(exec_lim.get()),
                nullptr);
      const auto rows = drain_rows(exec_lim);
      EXPECT_EQ(rows.size(), 16U);
    }

    auto& budget = ProcessMemoryBudget::Global();
    const size_t prev_limit = budget.Limit();
    const ScopeExit restore_budget([&] { budget.ResetForTest(prev_limit); });

    // Tight 4 MiB ProcessMemoryBudget: L1b spills Wave 1 to disk and releases
    // its grant charges/guard before Wave 2 opens, completing with 0 OOM.
    budget.ResetForTest(size_t{4} << 20);
    {
      PipelineLoweringOptions tight_opts;
      tight_opts.requested_dop = 2;
      ASSIGN_OR_ASSERT_FAIL(
          Executor, exec_tight,
          PipelineLowering::LowerToExecutor(join, ro, tight_opts));
      auto* l1b = dynamic_cast<AdaptiveWaveBoundaryExecutor*>(exec_tight.get());
      ASSERT_NE(l1b, nullptr);
      const auto rows = drain_rows(exec_tight);
      EXPECT_EQ(rows.size(), 120U);
      EXPECT_EQ(l1b->LastStats().triggered, 1U);
      EXPECT_EQ(l1b->LastStats().flipped_joins, 1U);
    }

    // Ultra-tiny budget (<= 512 KiB): skip L1b and run as a single runner.
    budget.ResetForTest(size_t{512} << 10);
    {
      ASSIGN_OR_ASSERT_FAIL(Executor, exec_tiny,
                            PipelineLowering::LowerToExecutor(join, ro));
      EXPECT_EQ(dynamic_cast<AdaptiveWaveBoundaryExecutor*>(exec_tiny.get()),
                nullptr);
      const auto rows = drain_rows(exec_tiny);
      EXPECT_EQ(rows.size(), 120U);
    }
  }

  ASSERT_SUCCESS(ro.Abort());
}

TEST(HighProgramTest, L12PartitionChainOffsetsNestedSubqueryRegionChainIds) {
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create("l12_nested_subq_" + RandomString()));
  const ScopeExit cleanup([&] { db->DeleteAll(); });
  auto ctx = db->BeginReadOnlyContext();
  const Schema ls(
      "l", {Column("lk", ValueType::kInt64), Column("lv", ValueType::kInt64)});
  const Schema rs(
      "r", {Column("rk", ValueType::kInt64), Column("rv", ValueType::kInt64)});
  auto make_vals = [](const Schema& sc) {
    LambOp op;
    op.op = HighOp::kValues;
    op.schema = sc;
    op.attrs = std::make_shared<const std::vector<Row>>(std::vector<Row>{
        Row({Value(int64_t{1}), Value(int64_t{10})}),
        Row({Value(int64_t{2}), Value(int64_t{20})}),
    });
    return op;
  };
  auto make_join_reduce_tail = [&](bool subquery_in_reduce,
                                   bool trailing_subquery_filter) {
    auto hj = std::make_shared<HighJoin>();
    hj->kind = JoinKind::kInner;
    hj->left_keys = {ColumnName("l", "lk")};
    hj->right_keys = {ColumnName("r", "rk")};
    hj->null_safe = {false};
    LambOp join;
    join.op = HighOp::kJoin;
    join.schema = ls + rs;
    join.inputs = {{0, {}, {}}, {1, {}, {}}};
    join.attrs = std::shared_ptr<const HighJoin>(std::move(hj));

    auto rspec = std::make_shared<LambReduceSpec>();
    rspec->groups.emplace_back("k", ColumnValueExp(ColumnName("l", "lk")));
    Expression sum_arg = ColumnValueExp(ColumnName("l", "lv"));
    if (subquery_in_reduce) {
      sum_arg = BinaryExpressionExp(
          std::move(sum_arg), BinaryOperation::kAdd,
          QueryExpressionExp(std::make_shared<SelectStatement>()));
    }
    rspec->outputs.emplace_back(
        "s", AggregateExpressionExp(AggregationType::kSum, std::move(sum_arg)));
    LambOp red;
    red.op = HighOp::kReduce;
    red.schema = Schema(
        "a", {Column("k", ValueType::kInt64), Column("s", ValueType::kInt64)});
    red.inputs = {{2, {}, {}}};
    red.attrs = std::shared_ptr<const LambReduceSpec>(std::move(rspec));

    HighProgram::Tail tail{make_vals(ls), make_vals(rs), std::move(join),
                           std::move(red)};
    if (trailing_subquery_filter) {
      LambOp flt;
      flt.op = HighOp::kFilter;
      flt.schema = tail.back().schema;
      flt.inputs = {{3, {}, {}}};
      flt.predicate = BinaryExpressionExp(
          ColumnValueExp(ColumnName("a", "s")), BinaryOperation::kGreaterThan,
          QueryExpressionExp(std::make_shared<SelectStatement>()));
      tail.push_back(std::move(flt));
    }
    return tail;
  };

  auto ok_binder =
      [&](TransactionContext&, const SelectStatement&, HighRegion&,
          const Schema&,
          HighRegionScope&) -> StatusOr<std::shared_ptr<HighProgram>> {
    auto body =
        std::make_shared<HighProgram>(make_join_reduce_tail(false, false));
    RETURN_IF_FAIL(body->GetStatus());
    return body;
  };

  // Case 1: Outer Join->Reduce followed by Filter owning a subquery region
  // whose body ALSO has a Join->Reduce chain. Both chains survive with distinct
  // chain_ids (0 and 1) and pass VerifyLamb.
  {
    HighProgram outer(make_join_reduce_tail(false, true));
    ASSERT_SUCCESS(outer.GetStatus());
    outer.BindRegions(ctx, ok_binder);
    ASSERT_SUCCESS(outer.GetStatus()) << outer.Explain();
    const std::string exp = outer.Explain();
    EXPECT_NE(exp.find("l12_chain=0[0/2](keys=1)"), std::string::npos) << exp;
    EXPECT_NE(exp.find("l12_chain=0[1/2](keys=1)"), std::string::npos) << exp;
    EXPECT_NE(exp.find("l12_chain=1[0/2](keys=1)"), std::string::npos) << exp;
    EXPECT_NE(exp.find("l12_chain=1[1/2](keys=1)"), std::string::npos) << exp;
  }

  // Case 2: Outer Reduce itself gains a subquery region. Its own L12 chain is
  // cleanly invalidated while the nested subquery chain survives with id 0.
  {
    HighProgram outer(make_join_reduce_tail(true, false));
    ASSERT_SUCCESS(outer.GetStatus());
    outer.BindRegions(ctx, ok_binder);
    ASSERT_SUCCESS(outer.GetStatus()) << outer.Explain();
    const auto code = outer.Instructions();
    ASSERT_GE(code.size(), 8U);
    EXPECT_FALSE(code[2].partition_chain.has_value()) << outer.Explain();
    EXPECT_FALSE(code[3].partition_chain.has_value()) << outer.Explain();
    const std::string exp = outer.Explain();
    EXPECT_NE(exp.find("l12_chain=0[0/2](keys=1)"), std::string::npos) << exp;
    EXPECT_NE(exp.find("l12_chain=0[1/2](keys=1)"), std::string::npos) << exp;
  }

  // Case 3: Outer Reduce gains a failing (error) subquery region (which skips
  // AppendRegion). BindBlockingStages re-runs BindPartitionChains so VerifyLamb
  // succeeds with outer chain cleanly cleared.
  {
    HighProgram outer(make_join_reduce_tail(true, false));
    ASSERT_SUCCESS(outer.GetStatus());
    auto err_binder =
        [&](TransactionContext&, const SelectStatement&, HighRegion&,
            const Schema&,
            HighRegionScope&) -> StatusOr<std::shared_ptr<HighProgram>> {
      return Status::kInvalidArgument;
    };
    outer.BindRegions(ctx, err_binder);
    ASSERT_SUCCESS(outer.GetStatus()) << outer.Explain();
    const auto code = outer.Instructions();
    ASSERT_EQ(code.size(), 4U);
    EXPECT_FALSE(code[2].partition_chain.has_value()) << outer.Explain();
    EXPECT_FALSE(code[3].partition_chain.has_value()) << outer.Explain();
  }

  ASSERT_SUCCESS(ctx.Abort());
}

TEST(HighProgramTest, L12AndL16TopNCoexistenceOrphanAndHavingPushdown) {
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create("high_l12_l16_" + RandomString()));
  const ScopeExit cleanup([&] { db->DeleteAll(); });
  auto ctx = db->BeginReadOnlyContext();

  const Schema base(
      "t", {Column("k", ValueType::kInt64), Column("v", ValueType::kInt64)});
  std::vector<Row> rows;
  rows.reserve(600);
  for (int64_t i = 0; i < 600; ++i) {
    const Value k = (i % 75 == 0) ? Value() : Value(i % 40);
    rows.push_back(Row({k, Value(i * 3 - 500)}));
  }
  const auto values = std::make_shared<ValuesPlan>(base, rows);

  auto dump_str = [](const PipelineExecutor& exec) {
    std::ostringstream oss;
    exec.Dump(oss, 0);
    return oss.str();
  };
  auto drain_rows =
      [](PipelineExecutor& exec) -> StatusOr<std::vector<std::string>> {
    DataChunk batch;
    std::vector<std::string> out;
    while (exec.NextBatch(&batch) > 0) {
      for (size_t r = 0; r < batch.Size(); ++r) {
        out.push_back(batch.RowAt(r).ToString());
      }
    }
    RETURN_IF_FAIL(exec.GetStatus());
    return out;
  };
  auto make_window_node = [&](const Schema& in_schema) {
    LambOp w;
    w.op = HighOp::kWindow;
    w.schema = in_schema + Schema("w", {Column("rn", ValueType::kInt64)});
    auto call = std::make_shared<WindowFunctionCallExpression>();
    call->function = "ROW_NUMBER";
    call->partition_by.push_back(ColumnValueExp("k"));
    call->order_by.push_back(
        WindowOrderTerm{ColumnValueExp("v"), true, std::nullopt});
    auto spec = std::make_shared<LambWindow::Spec>();
    spec->outputs.emplace_back("rn", call);
    auto& lw = w.attrs.emplace<LambWindow>();
    lw.spec = std::move(spec);
    return w;
  };
  auto make_agg_node = [&]() {
    LambOp agg;
    agg.op = HighOp::kReduce;
    agg.schema = Schema(
        "r", {Column("k", ValueType::kInt64), Column("s", ValueType::kInt64),
              Column("max_rn", ValueType::kInt64)});
    auto rspec = std::make_shared<LambReduceSpec>();
    rspec->groups.emplace_back("k", ColumnValueExp("k"));
    rspec->outputs.emplace_back(
        "s",
        AggregateExpressionExp(AggregationType::kSum, ColumnValueExp("v")));
    rspec->outputs.emplace_back(
        "max_rn",
        AggregateExpressionExp(AggregationType::kMax, ColumnValueExp("rn")));
    agg.attrs = std::move(rspec);
    return agg;
  };
  auto make_topn_node = [](const Schema& sc, const char* k1, const char* k2,
                           size_t limit) {
    LambOp top;
    top.op = HighOp::kTopN;
    top.schema = sc;
    // Even with `topk_hint` attached by `PlanConsumerHints`, `GroupAgg` now
    // enters the `only_when_constrained` L12 chain (per-partition factory omits
    // `topk_hint`) and still receives L16 direct TopN fusion on the original
    // stage sink in `FinalizePostChainHints`.
    top.attrs = LambTopN{
        .keys = {HighOrderKey{.expression = ColumnValueExp(k1),
                              .ascending = false,
                              .nulls_first = false,
                              .collation = Collation::kNone,
                              .column_slot = std::nullopt},
                 HighOrderKey{.expression = ColumnValueExp(k2),
                              .ascending = true,
                              .nulls_first = true,
                              .collation = Collation::kNone,
                              .column_slot = std::nullopt}},
        .limit = limit,
        .offset = 0,
        .with_ties = false,
    };
    return top;
  };

  // 1. 2-stage `only_when_constrained` L12 chain (`Window -> GroupAgg ->
  // TopN`):
  //    generous grant fires L16 (not L12); tight grant fires L12 (not L16) with
  //    exact ordered row parity; unconditional pre-populated chain does not
  //    wire L16.
  {
    auto w = make_window_node(base);
    auto agg = make_agg_node();
    auto top = make_topn_node(agg.schema, "s", "k", 10);
    auto high = ImportHigh(values, {w, agg, top});
    ASSERT_SUCCESS(high.GetStatus());
    const HighQuery query{std::move(high), {}, {}};

    PipelineGraph g_gen;
    g_gen.capture_explain = true;
    ASSERT_SUCCESS(PipelineLowering::LowerHigh(query, ctx, &g_gen));
    ASSERT_SUCCESS(g_gen.Verify());
    ASSERT_EQ(g_gen.partition_chains.size(), 1U);
    ASSERT_TRUE(g_gen.partition_chains[0]->only_when_constrained);
    const size_t est_ws =
        g_gen.partition_chains[0]->estimated_working_set_bytes;
    auto gen_tel = g_gen.partition_chains[0]->telemetry;
    auto gen_topn =
        std::dynamic_pointer_cast<OocSortSink>(g_gen.stages[2].sink);
    ASSERT_NE(gen_topn, nullptr);
    ASSIGN_OR_ASSERT_FAIL(QueryMemoryGrant, generous_grant,
                          QueryMemoryCoordinator::Global().AcquireGrant(
                              size_t{64} << 20, size_t{64} << 10));
    PipelineExecutor exec_gen(&ctx, std::move(g_gen),
                              std::move(generous_grant));
    ASSIGN_OR_ASSERT_FAIL(std::vector<std::string>, gen_rows,
                          drain_rows(exec_gen));
    EXPECT_EQ(gen_rows.size(), 10U);
    EXPECT_EQ(gen_tel->partitions_executed.load(), 0U);
    EXPECT_GT(gen_topn->L16DirectGroups(), 0U);
    EXPECT_NE(dump_str(exec_gen).find("l16_direct_groups="), std::string::npos);

    PipelineGraph g_tight;
    ASSERT_SUCCESS(PipelineLowering::LowerHigh(query, ctx, &g_tight));
    ASSERT_SUCCESS(g_tight.Verify());
    ASSERT_EQ(g_tight.partition_chains.size(), 1U);
    auto tight_tel = g_tight.partition_chains[0]->telemetry;
    auto tight_topn =
        std::dynamic_pointer_cast<OocSortSink>(g_tight.stages[2].sink);
    ASSERT_NE(tight_topn, nullptr);
    const size_t tight_bytes = std::max<size_t>(size_t{16} << 10, est_ws / 2);
    ASSIGN_OR_ASSERT_FAIL(
        QueryMemoryGrant, tight_grant,
        QueryMemoryCoordinator::Global().AcquireGrant(tight_bytes, 0));
    PipelineExecutor exec_tight(&ctx, std::move(g_tight),
                                std::move(tight_grant));
    ASSIGN_OR_ASSERT_FAIL(std::vector<std::string>, tight_rows,
                          drain_rows(exec_tight));
    EXPECT_EQ(tight_rows, gen_rows);
    EXPECT_GE(tight_tel->partitions_executed.load(), 1U);
    EXPECT_EQ(tight_tel->partitions_released.load(),
              tight_tel->partitions_executed.load());
    EXPECT_EQ(tight_topn->L16DirectGroups(), 0U);
    EXPECT_NE(
        exec_tight.ExplainPipeline().find("PartitionWiseChain(stages=[0,2)"),
        std::string::npos);

    // Pre-populated unconditional chain suppresses L16 even under ample grant.
    PipelineGraph g_uncond;
    ASSERT_SUCCESS(PipelineLowering::LowerHigh(query, ctx, &g_uncond));
    auto uncond_chain =
        std::make_shared<PipelinePartitionChain>(*g_uncond.partition_chains[0]);
    uncond_chain->only_when_constrained = false;
    uncond_chain->telemetry =
        std::make_shared<PipelinePartitionChain::Telemetry>();
    PipelineGraph g_pre;
    g_pre.partition_chains.push_back(uncond_chain);
    ASSERT_SUCCESS(PipelineLowering::LowerHigh(query, ctx, &g_pre));
    ASSERT_SUCCESS(g_pre.Verify());
    auto uncond_agg =
        std::dynamic_pointer_cast<OocGroupAggSink>(g_pre.stages[1].sink);
    ASSERT_NE(uncond_agg, nullptr);
    EXPECT_FALSE(uncond_agg->GetTopKHint().has_value());
    auto uncond_topn =
        std::dynamic_pointer_cast<OocSortSink>(g_pre.stages[2].sink);
    ASSERT_NE(uncond_topn, nullptr);
    ASSIGN_OR_ASSERT_FAIL(QueryMemoryGrant, gen_grant2,
                          QueryMemoryCoordinator::Global().AcquireGrant(
                              size_t{64} << 20, size_t{64} << 10));
    PipelineExecutor exec_uncond(&ctx, std::move(g_pre), std::move(gen_grant2));
    ASSIGN_OR_ASSERT_FAIL(std::vector<std::string>, uncond_rows,
                          drain_rows(exec_uncond));
    EXPECT_EQ(uncond_rows, gen_rows);
    EXPECT_GE(uncond_chain->telemetry->partitions_executed.load(), 1U);
    EXPECT_EQ(uncond_topn->L16DirectGroups(), 0U);

    // Cached/repeatable `state_plan` keeps L16 across repeated activations.
    PipelineGraph g_cached;
    g_cached.capture_explain = true;
    g_cached.state_plan = std::make_shared<PipelineStatePlan>();
    ASSERT_SUCCESS(PipelineLowering::LowerHigh(query, ctx, &g_cached));
    ASSERT_SUCCESS(g_cached.Verify());
    g_cached.CompileRegionControl();
    EXPECT_TRUE(g_cached.partition_chains.empty());
    auto shared_graph =
        std::make_shared<const PipelineGraph>(std::move(g_cached));
    for (int run = 0; run < 2; ++run) {
      auto frame = std::make_shared<PipelineFrame>();
      PipelineExecutor exec_c(&ctx, shared_graph, frame);
      ASSIGN_OR_ASSERT_FAIL(std::vector<std::string>, c_rows,
                            drain_rows(exec_c));
      EXPECT_EQ(c_rows, gen_rows) << "run=" << run;
      EXPECT_NE(dump_str(exec_c).find("l16_direct_groups="), std::string::npos)
          << "run=" << run;
    }
  }

  // 2. 1-stage orphan chain (`HashJoin -> GroupAgg_1(fused) -> GroupAgg_2 ->
  //    TopN`): `GroupAgg_1` fuses into `HashJoin`, leaving `GroupAgg_2` as a
  //    1-stage orphan dropped by `FinalizePartitionChains`. L16 must still
  //    fire.
  {
    const Schema fact_sc("f",
                         {Column(ColumnName("f", "k"), ValueType::kInt64),
                          Column(ColumnName("f", "v"), ValueType::kInt64)});
    const Schema dim_sc("d", {Column(ColumnName("d", "k"), ValueType::kInt64)});
    std::vector<Row> dim_rows;
    for (int64_t k = 0; k < 40; ++k) {
      dim_rows.push_back(Row({Value(k)}));
    }
    std::vector<Row> fact_rows;
    for (int64_t i = 0; i < 400; ++i) {
      fact_rows.push_back(Row({Value(i % 40), Value(i * 5 - 300)}));
    }
    const Plan p_fact = std::make_shared<ValuesPlan>(fact_sc, fact_rows);
    const Plan p_dim = std::make_shared<ValuesPlan>(dim_sc, dim_rows);
    const Plan p_join = std::make_shared<ProductPlan>(
        p_fact, std::vector<ColumnName>{ColumnName("f", "k")}, p_dim,
        std::vector<ColumnName>{ColumnName("d", "k")}, HashJoinMode::kInMemory,
        JoinKind::kInner, 400);
    AggregatePayload pl1;
    pl1.group_keys = {
        NamedExpression("k", ColumnValueExp(ColumnName("d", "k")))};
    pl1.aggregates = {NamedExpression(
        "s1", AggregateExpressionExp(AggregationType::kSum,
                                     ColumnValueExp(ColumnName("f", "v"))))};
    pl1.estimated_groups = 40.0;
    const Plan p_agg1 = std::make_shared<HashAggregatePlan>(p_join, pl1);
    AggregatePayload pl2;
    pl2.group_keys = {
        NamedExpression("k", ColumnValueExp(ColumnName("", "k")))};
    // Use `s1 + 1` so `TryBuildUniqueReduceSlots` keeps `GroupAgg_2` as a real
    // `OocGroupAggSink` that enters `chain_stages` as the lone orphan stage.
    pl2.aggregates = {NamedExpression(
        "s2", AggregateExpressionExp(
                  AggregationType::kSum,
                  BinaryExpressionExp(ColumnValueExp(ColumnName("", "s1")),
                                      BinaryOperation::kAdd,
                                      ConstantValueExp(Value(int64_t{1})))))};
    pl2.estimated_groups = 40.0;
    const Plan p_agg2 = std::make_shared<HashAggregatePlan>(p_agg1, pl2);
    auto top = make_topn_node(p_agg2->GetSchema(), "s2", "k", 10);
    auto high = ImportHigh(p_agg2, {top});
    ASSERT_SUCCESS(high.GetStatus());
    const std::string hp_exp = high.Explain();
    EXPECT_NE(hp_exp.find("l12_chain=0[1/3](keys=1)"), std::string::npos)
        << hp_exp;
    EXPECT_NE(hp_exp.find("l12_chain=0[2/3](keys=1)"), std::string::npos)
        << hp_exp;
    const HighQuery query{std::move(high), {}, {}};
    PipelineGraph g;
    g.capture_explain = true;
    ASSERT_SUCCESS(PipelineLowering::LowerHigh(query, ctx, &g));
    ASSERT_SUCCESS(g.Verify());
    EXPECT_TRUE(g.partition_chains.empty());
    size_t agg_sinks = 0;
    std::shared_ptr<OocSortSink> orphan_topn;
    for (const auto& st : g.stages) {
      if (std::dynamic_pointer_cast<OocGroupAggSink>(st.sink) != nullptr) {
        ++agg_sinks;
      }
      if (auto s = std::dynamic_pointer_cast<OocSortSink>(st.sink)) {
        orphan_topn = std::move(s);
      }
    }
    EXPECT_EQ(agg_sinks, 2U);
    ASSERT_NE(orphan_topn, nullptr);
    ASSIGN_OR_ASSERT_FAIL(QueryMemoryGrant, grant,
                          QueryMemoryCoordinator::Global().AcquireGrant(
                              size_t{64} << 20, size_t{64} << 10));
    PipelineExecutor exec(&ctx, std::move(g), std::move(grant));
    ASSIGN_OR_ASSERT_FAIL(std::vector<std::string>, got, drain_rows(exec));
    EXPECT_EQ(got.size(), 10U);
    EXPECT_GT(orphan_topn->L16DirectGroups(), 0U) << dump_str(exec);
    EXPECT_NE(dump_str(exec).find("l16_direct_groups="), std::string::npos)
        << dump_str(exec);
  }

  // 3. Sibling R16 HAVING pushdown (`Window -> GroupAgg -> Filter(s > 0)`):
  //    deferred until after `FinalizePartitionChains`, wired on
  //    `only_when_constrained` chains, and exact parity under tight grant.
  {
    auto w = make_window_node(base);
    auto agg = make_agg_node();
    LambOp filt;
    filt.op = HighOp::kFilter;
    filt.schema = agg.schema;
    filt.predicate =
        BinaryExpressionExp(ColumnValueExp("s"), BinaryOperation::kGreaterThan,
                            ConstantValueExp(Value(int64_t{0})));
    auto high = ImportHigh(values, {w, agg, filt});
    ASSERT_SUCCESS(high.GetStatus());
    const HighQuery query{std::move(high), {}, {}};

    PipelineGraph g_gen;
    g_gen.capture_explain = true;
    ASSERT_SUCCESS(PipelineLowering::LowerHigh(query, ctx, &g_gen));
    ASSERT_SUCCESS(g_gen.Verify());
    ASSERT_EQ(g_gen.partition_chains.size(), 1U);
    const size_t est_ws =
        g_gen.partition_chains[0]->estimated_working_set_bytes;
    auto agg_sink =
        std::dynamic_pointer_cast<OocGroupAggSink>(g_gen.stages[1].sink);
    ASSERT_NE(agg_sink, nullptr);
    EXPECT_NE(agg_sink->HavingPredicate(), nullptr);
    ASSIGN_OR_ASSERT_FAIL(QueryMemoryGrant, generous_grant,
                          QueryMemoryCoordinator::Global().AcquireGrant(
                              size_t{64} << 20, size_t{64} << 10));
    PipelineExecutor exec_gen(&ctx, std::move(g_gen),
                              std::move(generous_grant));
    ASSIGN_OR_ASSERT_FAIL(std::vector<std::string>, gen_rows,
                          drain_rows(exec_gen));
    std::sort(gen_rows.begin(), gen_rows.end());

    PipelineGraph g_tight;
    ASSERT_SUCCESS(PipelineLowering::LowerHigh(query, ctx, &g_tight));
    auto tight_tel = g_tight.partition_chains[0]->telemetry;
    const size_t tight_bytes = std::max<size_t>(size_t{16} << 10, est_ws / 2);
    ASSIGN_OR_ASSERT_FAIL(
        QueryMemoryGrant, tight_grant,
        QueryMemoryCoordinator::Global().AcquireGrant(tight_bytes, 0));
    PipelineExecutor exec_tight(&ctx, std::move(g_tight),
                                std::move(tight_grant));
    ASSIGN_OR_ASSERT_FAIL(std::vector<std::string>, tight_rows,
                          drain_rows(exec_tight));
    std::sort(tight_rows.begin(), tight_rows.end());
    EXPECT_EQ(tight_rows, gen_rows);
    EXPECT_GE(tight_tel->partitions_executed.load(), 1U);
  }

  ASSERT_SUCCESS(ctx.Abort());
}
TEST(HighProgramTest, StatePlanL12L16AndSharedCteProducer) {
  ASSIGN_OR_ASSERT_FAIL(
      std::unique_ptr<Database>, db,
      Database::Create("high_state_plan_l12_l16_" + RandomString()));
  const ScopeExit cleanup([&] { db->DeleteAll(); });
  auto ctx = db->BeginReadOnlyContext();

  auto dump_str = [](const PipelineExecutor& exec) {
    std::ostringstream oss;
    exec.Dump(oss, 0);
    return oss.str();
  };
  auto drain_rows =
      [](PipelineExecutor& exec) -> StatusOr<std::vector<std::string>> {
    DataChunk batch;
    std::vector<std::string> out;
    while (exec.NextBatch(&batch) > 0) {
      for (size_t r = 0; r < batch.Size(); ++r) {
        out.push_back(batch.RowAt(r).ToString());
      }
    }
    RETURN_IF_FAIL(exec.GetStatus());
    return out;
  };
  auto make_topn = [](const Schema& sc, const char* k1, const char* k2,
                      size_t limit) {
    LambOp top;
    top.op = HighOp::kTopN;
    top.schema = sc;
    top.attrs = LambTopN{
        .keys = {HighOrderKey{.expression = ColumnValueExp(k1),
                              .ascending = false,
                              .nulls_first = false,
                              .collation = Collation::kNone,
                              .column_slot = std::nullopt},
                 HighOrderKey{.expression = ColumnValueExp(k2),
                              .ascending = true,
                              .nulls_first = true,
                              .collation = Collation::kNone,
                              .column_slot = std::nullopt}},
        .limit = limit,
        .offset = 0,
        .with_ties = false,
    };
    return top;
  };

  // 1. Repeatable `state_plan` 2-stage `GroupAgg -> GroupAgg -> TopN`:
  //    unconstrained activations fire L16; constrained / always-spill
  //    activations auto-wire `PartitionWiseChain` without L16 and never pollute
  //    later unconstrained activations.
  {
    const Schema base("t", {Column(ColumnName("t", "k"), ValueType::kInt64),
                            Column(ColumnName("t", "v"), ValueType::kInt64)});
    std::vector<Row> rows;
    rows.reserve(800);
    for (int64_t i = 0; i < 800; ++i) {
      const Value k = (i % 80 == 0) ? Value() : Value(i % 60);
      rows.push_back(Row({k, Value(i * 3 - 400)}));
    }
    const Plan vals = std::make_shared<ValuesPlan>(base, rows);
    AggregatePayload pl1;
    pl1.group_keys = {
        NamedExpression("k", ColumnValueExp(ColumnName("t", "k")))};
    pl1.aggregates = {NamedExpression(
        "s1", AggregateExpressionExp(AggregationType::kSum,
                                     ColumnValueExp(ColumnName("t", "v"))))};
    pl1.estimated_groups = 61.0;
    const Plan p_agg1 = std::make_shared<HashAggregatePlan>(vals, pl1);
    AggregatePayload pl2;
    pl2.group_keys = {
        NamedExpression("k", ColumnValueExp(ColumnName("", "k")))};
    pl2.aggregates = {NamedExpression(
        "s2", AggregateExpressionExp(
                  AggregationType::kSum,
                  BinaryExpressionExp(ColumnValueExp(ColumnName("", "s1")),
                                      BinaryOperation::kAdd,
                                      ConstantValueExp(Value(int64_t{1})))))};
    pl2.estimated_groups = 61.0;
    const Plan p_agg2 = std::make_shared<HashAggregatePlan>(p_agg1, pl2);
    auto high =
        ImportHigh(p_agg2, {make_topn(p_agg2->GetSchema(), "s2", "k", 10)});
    ASSERT_SUCCESS(high.GetStatus());
    const HighQuery query{std::move(high), {}, {}};

    PipelineGraph g_cached;
    g_cached.capture_explain = true;
    g_cached.state_plan = std::make_shared<PipelineStatePlan>();
    ASSERT_SUCCESS(PipelineLowering::LowerHigh(query, ctx, &g_cached));
    ASSERT_SUCCESS(g_cached.Verify());
    g_cached.CompileRegionControl();
    EXPECT_TRUE(g_cached.partition_chains.empty());
    auto shared = std::make_shared<const PipelineGraph>(std::move(g_cached));

    PipelineExecutor exec_gen1(&ctx, shared, std::make_shared<PipelineFrame>());
    ASSIGN_OR_ASSERT_FAIL(std::vector<std::string>, ref_rows,
                          drain_rows(exec_gen1));
    EXPECT_EQ(ref_rows.size(), 10U);
    EXPECT_NE(dump_str(exec_gen1).find("l16_direct_groups="),
              std::string::npos);

    {
      pipeline_p3b_test::TestKnobsGuard tight(size_t{4} << 10,
                                              /*always_spill=*/false);
      PipelineExecutor exec_tight(&ctx, shared,
                                  std::make_shared<PipelineFrame>());
      ASSIGN_OR_ASSERT_FAIL(std::vector<std::string>, got_tight,
                            drain_rows(exec_tight));
      EXPECT_EQ(got_tight, ref_rows);
      const std::string exp = exec_tight.ExplainPipeline();
      EXPECT_NE(exp.find("PartitionWiseChain(stages=[0,2)"), std::string::npos)
          << exp;
      EXPECT_NE(exp.find("partition_chains=1/"), std::string::npos) << exp;
      EXPECT_EQ(dump_str(exec_tight).find("l16_direct_groups="),
                std::string::npos);
    }

    {
      pipeline_p3b_test::TestKnobsGuard spill(size_t{64} << 10,
                                              /*always_spill=*/true);
      PipelineExecutor exec_spill(&ctx, shared,
                                  std::make_shared<PipelineFrame>());
      ASSIGN_OR_ASSERT_FAIL(std::vector<std::string>, got_spill,
                            drain_rows(exec_spill));
      EXPECT_EQ(got_spill, ref_rows);
      EXPECT_NE(exec_spill.ExplainPipeline().find("PartitionWiseChain("),
                std::string::npos);
    }

    PipelineExecutor exec_gen2(&ctx, shared, std::make_shared<PipelineFrame>());
    ASSIGN_OR_ASSERT_FAIL(std::vector<std::string>, ref_rows2,
                          drain_rows(exec_gen2));
    EXPECT_EQ(ref_rows2, ref_rows);
    EXPECT_NE(dump_str(exec_gen2).find("l16_direct_groups="),
              std::string::npos);
  }

  // 2. Repeatable `state_plan` `HashJoin -> GroupAgg -> TopN`.
  {
    const Schema a_sc("a", {Column(ColumnName("a", "k"), ValueType::kInt64),
                            Column(ColumnName("a", "v"), ValueType::kInt64)});
    const Schema b_sc("b", {Column(ColumnName("b", "k"), ValueType::kInt64),
                            Column(ColumnName("b", "v"), ValueType::kInt64)});
    std::vector<Row> a_rows;
    std::vector<Row> b_rows;
    for (int64_t i = 0; i < 400; ++i) {
      const Value k = (i % 50 == 0) ? Value() : Value(i % 40);
      a_rows.push_back(Row({k, Value(i * 2 - 100)}));
      b_rows.push_back(Row({k, Value(i * 3 - 200)}));
    }
    const Plan pa = std::make_shared<ValuesPlan>(a_sc, a_rows);
    const Plan pb = std::make_shared<ValuesPlan>(b_sc, b_rows);
    const Plan pj = std::make_shared<ProductPlan>(
        pa, std::vector<ColumnName>{ColumnName("a", "k")}, pb,
        std::vector<ColumnName>{ColumnName("b", "k")}, HashJoinMode::kHybrid,
        JoinKind::kInner, 400);
    AggregatePayload pl;
    pl.group_keys = {
        NamedExpression("k", ColumnValueExp(ColumnName("a", "k")))};
    pl.aggregates = {NamedExpression(
        "s", AggregateExpressionExp(
                 AggregationType::kSum,
                 BinaryExpressionExp(ColumnValueExp(ColumnName("a", "v")),
                                     BinaryOperation::kAdd,
                                     ColumnValueExp(ColumnName("b", "v")))))};
    pl.estimated_groups = 40.0;
    const Plan p_agg = std::make_shared<HashAggregatePlan>(pj, pl);
    auto high =
        ImportHigh(p_agg, {make_topn(p_agg->GetSchema(), "s", "k", 10)});
    ASSERT_SUCCESS(high.GetStatus());
    const HighQuery query{std::move(high), {}, {}};

    PipelineGraph g_cached;
    g_cached.capture_explain = true;
    g_cached.state_plan = std::make_shared<PipelineStatePlan>();
    ASSERT_SUCCESS(PipelineLowering::LowerHigh(query, ctx, &g_cached));
    ASSERT_SUCCESS(g_cached.Verify());
    g_cached.CompileRegionControl();
    auto shared = std::make_shared<const PipelineGraph>(std::move(g_cached));

    PipelineExecutor exec_gen(&ctx, shared, std::make_shared<PipelineFrame>());
    ASSIGN_OR_ASSERT_FAIL(std::vector<std::string>, ref_rows,
                          drain_rows(exec_gen));
    EXPECT_EQ(ref_rows.size(), 10U);
    EXPECT_NE(dump_str(exec_gen).find("l16_direct_groups="), std::string::npos);

    {
      pipeline_p3b_test::TestKnobsGuard tight(size_t{4} << 10,
                                              /*always_spill=*/false);
      PipelineExecutor exec_tight(&ctx, shared,
                                  std::make_shared<PipelineFrame>());
      ASSIGN_OR_ASSERT_FAIL(std::vector<std::string>, got_tight,
                            drain_rows(exec_tight));
      EXPECT_EQ(got_tight, ref_rows);
      const std::string exp = exec_tight.ExplainPipeline();
      EXPECT_NE(exp.find("JoinPartitionChain("), std::string::npos) << exp;
      EXPECT_NE(exp.find("partition_chains=1/"), std::string::npos) << exp;
      EXPECT_EQ(dump_str(exec_tight).find("l16_direct_groups="),
                std::string::npos);
    }

    PipelineExecutor exec_gen2(&ctx, shared, std::make_shared<PipelineFrame>());
    ASSIGN_OR_ASSERT_FAIL(std::vector<std::string>, ref_rows2,
                          drain_rows(exec_gen2));
    EXPECT_EQ(ref_rows2, ref_rows);
    EXPECT_NE(dump_str(exec_gen2).find("l16_direct_groups="),
              std::string::npos);
  }

  // 3. Deferred `topk_hint` and `direct_topn` inside a shared CTE preserve
  //    `PipelineStatePlan::current_producer` when activating with an already-
  //    published shared CTE in `frame->publications`.
  {
    const Schema base("t", {Column(ColumnName("t", "k"), ValueType::kInt64),
                            Column(ColumnName("t", "v"), ValueType::kInt64)});
    std::vector<Row> rows;
    for (int64_t i = 0; i < 60; ++i) {
      rows.push_back(Row({Value(i % 10), Value(i)}));
    }
    const Plan vals = std::make_shared<ValuesPlan>(base, rows);
    AggregatePayload pl;
    pl.group_keys = {
        NamedExpression("k", ColumnValueExp(ColumnName("t", "k")))};
    pl.aggregates = {NamedExpression(
        "s", AggregateExpressionExp(AggregationType::kSum,
                                    ColumnValueExp(ColumnName("t", "v"))))};
    pl.estimated_groups = 10.0;
    const Plan p_agg = std::make_shared<HashAggregatePlan>(vals, pl);
    const Plan p_top = std::make_shared<TopNPlan>(
        p_agg,
        std::vector<TopNKey>{{.expression = ColumnValueExp("s"),
                              .ascending = false,
                              .nulls_first = false},
                             {.expression = ColumnValueExp("k"),
                              .ascending = true,
                              .nulls_first = true}},
        5, 0);
    auto cte = std::make_shared<RelationRenamePlan>(p_top, "c", "c");
    cte->SetSharedCte(true);
    auto high = ImportHigh(cte, {});
    ASSERT_SUCCESS(high.GetStatus());
    const HighQuery query{std::move(high), {}, {}};

    PipelineGraph g_cached;
    g_cached.state_plan = std::make_shared<PipelineStatePlan>();
    ASSERT_SUCCESS(PipelineLowering::LowerHigh(query, ctx, &g_cached));
    ASSERT_SUCCESS(g_cached.Verify());
    ASSERT_EQ(g_cached.shared_cte_states.size(), 1U);
    const uint64_t cte_key = g_cached.shared_cte_states.begin()->first;
    const Schema cte_schema =
        g_cached.shared_cte_states.begin()->second->schema;
    g_cached.CompileRegionControl();
    auto shared = std::make_shared<const PipelineGraph>(std::move(g_cached));

    PipelineExecutor exec_fresh(&ctx, shared,
                                std::make_shared<PipelineFrame>());
    ASSIGN_OR_ASSERT_FAIL(std::vector<std::string>, fresh_rows,
                          drain_rows(exec_fresh));
    EXPECT_EQ(fresh_rows.size(), 5U);

    auto pre_pub = std::make_shared<OocSharedCteState>(cte_schema);
    pre_pub->published.store(true, std::memory_order_release);
    auto pub_frame = std::make_shared<PipelineFrame>();
    pub_frame->publications[cte_key] = pre_pub;
    PipelineExecutor exec_pub(&ctx, shared, pub_frame);
    ASSIGN_OR_ASSERT_FAIL(std::vector<std::string>, pub_rows,
                          drain_rows(exec_pub));
    EXPECT_TRUE(pub_rows.empty());
  }

  ASSERT_SUCCESS(ctx.Abort());
}

TEST(HighProgramTest, CompoundAggWithTopKHintJoinsL12ChainWithoutFactoryHint) {
  ASSIGN_OR_ASSERT_FAIL(
      std::unique_ptr<Database>, db,
      Database::Create("high_compound_topk_l12_" + RandomString()));
  const ScopeExit cleanup([&] { db->DeleteAll(); });
  auto ctx = db->BeginReadOnlyContext();

  const Schema base(
      "t", {Column("k", ValueType::kInt64), Column("v", ValueType::kInt64)});
  std::vector<Row> rows;
  rows.reserve(600);
  for (int64_t i = 0; i < 600; ++i) {
    const Value k = (i % 75 == 0) ? Value() : Value(i % 40);
    rows.push_back(Row({k, Value(i * 3 - 500)}));
  }
  const auto values = std::make_shared<ValuesPlan>(base, rows);

  LambOp w;
  w.op = HighOp::kWindow;
  w.schema = base + Schema("w", {Column("rn", ValueType::kInt64)});
  auto call = std::make_shared<WindowFunctionCallExpression>();
  call->function = "ROW_NUMBER";
  call->partition_by.push_back(ColumnValueExp("k"));
  call->order_by.push_back(
      WindowOrderTerm{ColumnValueExp("v"), true, std::nullopt});
  auto wspec = std::make_shared<LambWindow::Spec>();
  wspec->outputs.emplace_back("rn", call);
  w.attrs.emplace<LambWindow>().spec = std::move(wspec);

  LambOp agg;
  agg.op = HighOp::kReduce;
  agg.schema = Schema("r", {Column("k", ValueType::kInt64),
                            Column("s_plus_1", ValueType::kInt64),
                            Column("max_rn", ValueType::kInt64)});
  auto rspec = std::make_shared<LambReduceSpec>();
  rspec->groups.emplace_back("k", ColumnValueExp("k"));
  rspec->outputs.emplace_back(
      "s_plus_1",
      BinaryExpressionExp(
          AggregateExpressionExp(AggregationType::kSum, ColumnValueExp("v")),
          BinaryOperation::kAdd, ConstantValueExp(Value(int64_t{1}))));
  rspec->outputs.emplace_back(
      "max_rn",
      AggregateExpressionExp(AggregationType::kMax, ColumnValueExp("rn")));
  agg.attrs = std::move(rspec);

  LambOp top;
  top.op = HighOp::kTopN;
  top.schema = agg.schema;
  top.attrs = LambTopN{
      .keys = {HighOrderKey{.expression = ColumnValueExp("s_plus_1"),
                            .ascending = false,
                            .nulls_first = false,
                            .collation = Collation::kNone,
                            .column_slot = std::nullopt},
               HighOrderKey{.expression = ColumnValueExp("k"),
                            .ascending = true,
                            .nulls_first = true,
                            .collation = Collation::kNone,
                            .column_slot = std::nullopt}},
      .limit = 10,
      .offset = 0,
      .with_ties = false,
  };

  auto high = ImportHigh(values, {w, agg, top});
  ASSERT_SUCCESS(high.GetStatus());
  size_t reduce_idx = high.Instructions().size();
  for (size_t i = 0; i < high.Instructions().size(); ++i) {
    if (high.Instructions()[i].op == HighOp::kReduce) reduce_idx = i;
  }
  ASSERT_LT(reduce_idx, high.Instructions().size());
  ASSERT_TRUE(high.Instructions()[reduce_idx].partition_chain.has_value());
  auto orig_reduce = high.Instructions()[reduce_idx].Reduction();
  ASSERT_NE(orig_reduce, nullptr);
  ASSERT_FALSE(orig_reduce->finalizers.empty());
  auto hinted = std::make_shared<LambReduction>(*orig_reduce);
  auto hint = std::make_shared<HighTopKHint>();
  hint->keep_count = 10;
  hint->keys = {{.agg_output_slot = 1,
                 .ascending = false,
                 .nulls_first = false,
                 .collation = Collation::kNone},
                {.agg_output_slot = 0,
                 .ascending = true,
                 .nulls_first = true,
                 .collation = Collation::kNone}};
  hinted->topk_hint = std::move(hint);
  // `PlanConsumerHints` currently skips compound reductions; attach a verified
  // `topk_hint` directly onto this non-const `HighProgram`'s node so lowering
  // exercises the compound-agg `want_chain` path without the redundant guard.
  const_cast<LambOp*>(&high.Instructions()[reduce_idx])->Stage()->attrs =
      std::move(hinted);
  ASSERT_SUCCESS(VerifyLamb(high.Instructions(), high.Output()));
  ASSERT_NE(high.Instructions()[reduce_idx].Reduction()->topk_hint, nullptr);
  const HighQuery query{std::move(high), {}, {}};

  auto drain_rows =
      [](PipelineExecutor& exec) -> StatusOr<std::vector<std::string>> {
    DataChunk batch;
    std::vector<std::string> out;
    while (exec.NextBatch(&batch) > 0) {
      for (size_t r = 0; r < batch.Size(); ++r) {
        out.push_back(batch.RowAt(r).ToString());
      }
    }
    RETURN_IF_FAIL(exec.GetStatus());
    return out;
  };

  PipelineGraph g_gen;
  ASSERT_SUCCESS(PipelineLowering::LowerHigh(query, ctx, &g_gen));
  ASSERT_SUCCESS(g_gen.Verify());
  ASSERT_EQ(g_gen.partition_chains.size(), 1U);
  auto orig_agg =
      std::dynamic_pointer_cast<OocGroupAggSink>(g_gen.stages[1].sink);
  ASSERT_NE(orig_agg, nullptr);
  EXPECT_TRUE(orig_agg->GetTopKHint().has_value());
  PipelineContext dummy_ctx(nullptr, QueryMemoryGrant{}, 1);
  ASSIGN_OR_ASSERT_FAIL(
      std::shared_ptr<PipelineSink>, part_sink_base,
      g_gen.partition_chains[0]->stage_sinks[1](&dummy_ctx, 0, false));
  auto part_agg = std::dynamic_pointer_cast<OocGroupAggSink>(part_sink_base);
  ASSERT_NE(part_agg, nullptr);
  EXPECT_FALSE(part_agg->GetTopKHint().has_value());

  const size_t est_ws = g_gen.partition_chains[0]->estimated_working_set_bytes;
  auto gen_tel = g_gen.partition_chains[0]->telemetry;
  ASSIGN_OR_ASSERT_FAIL(QueryMemoryGrant, generous_grant,
                        QueryMemoryCoordinator::Global().AcquireGrant(
                            size_t{64} << 20, size_t{64} << 10));
  PipelineExecutor exec_gen(&ctx, std::move(g_gen), std::move(generous_grant));
  ASSIGN_OR_ASSERT_FAIL(std::vector<std::string>, gen_rows,
                        drain_rows(exec_gen));
  EXPECT_EQ(gen_rows.size(), 10U);
  EXPECT_EQ(gen_tel->partitions_executed.load(), 0U);

  PipelineGraph g_tight;
  ASSERT_SUCCESS(PipelineLowering::LowerHigh(query, ctx, &g_tight));
  auto tight_tel = g_tight.partition_chains[0]->telemetry;
  const size_t tight_bytes = std::max<size_t>(size_t{16} << 10, est_ws / 2);
  ASSIGN_OR_ASSERT_FAIL(
      QueryMemoryGrant, tight_grant,
      QueryMemoryCoordinator::Global().AcquireGrant(tight_bytes, 0));
  PipelineExecutor exec_tight(&ctx, std::move(g_tight), std::move(tight_grant));
  ASSIGN_OR_ASSERT_FAIL(std::vector<std::string>, tight_rows,
                        drain_rows(exec_tight));
  EXPECT_EQ(tight_rows, gen_rows);
  EXPECT_GE(tight_tel->partitions_executed.load(), 1U);

  ASSERT_SUCCESS(ctx.Abort());
}

TEST(HighProgramTest, JoinWorkingSetUsesLiveColumnsAndBoundedMultiplier) {
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create("join_ws_live_" + RandomString()));
  const ScopeExit cleanup([&] { db->DeleteAll(); });
  std::vector<Column> wide_cols;
  wide_cols.reserve(20);
  wide_cols.emplace_back("k", ValueType::kInt64);
  for (int i = 1; i < 20; ++i) {
    wide_cols.emplace_back("v" + std::to_string(i), ValueType::kInt64);
  }
  const Schema a_sc("a", wide_cols);
  const Schema b_sc("b", {Column("k", ValueType::kInt64)});
  const Schema c_sc("c", {Column("k", ValueType::kInt64)});
  {
    auto w = db->BeginContext();
    ASSERT_SUCCESS(db->CreateTable(w, a_sc).GetStatus());
    ASSERT_SUCCESS(db->CreateTable(w, b_sc).GetStatus());
    ASSERT_SUCCESS(db->CreateTable(w, c_sc).GetStatus());
    ASSERT_SUCCESS(w.PreCommit());
  }
  auto ro = db->BeginReadOnlyContext();
  ASSIGN_OR_ASSERT_FAIL(Table, ta, db->GetTable(ro, "a"));
  ASSIGN_OR_ASSERT_FAIL(Table, tb, db->GetTable(ro, "b"));
  ASSIGN_OR_ASSERT_FAIL(Table, tc, db->GetTable(ro, "c"));
  auto make_scan = [](const Table& t, const Schema& sc, size_t rows) {
    auto hs = std::make_shared<HighScan>();
    hs->table = &t;
    hs->schema = sc;
    hs->stats_rows = rows;
    hs->stats_measured = true;
    hs->generation = t.LayoutGeneration();
    LambOp op;
    op.op = HighOp::kScan;
    op.schema = sc;
    op.planned_rows = rows;
    op.access_rows = rows;
    op.attrs = std::shared_ptr<const HighScan>(std::move(hs));
    return op;
  };
  auto hj1 = std::make_shared<HighJoin>();
  hj1->kind = JoinKind::kInner;
  hj1->left_keys = {ColumnName("a", "k")};
  hj1->right_keys = {ColumnName("b", "k")};
  LambOp j1;
  j1.op = HighOp::kJoin;
  j1.schema = a_sc + b_sc;
  j1.planned_rows = 20000;
  j1.inputs = {{0, {}, {}}, {1, {}, {}}};
  j1.attrs = std::shared_ptr<const HighJoin>(std::move(hj1));

  auto hj2 = std::make_shared<HighJoin>();
  hj2->kind = JoinKind::kInner;
  hj2->left_keys = {ColumnName("c", "k")};
  hj2->right_keys = {ColumnName("a", "k")};
  LambOp j2;
  j2.op = HighOp::kJoin;
  j2.schema = c_sc + a_sc + b_sc;
  j2.planned_rows = 20000;
  j2.inputs = {{2, {}, {}}, {3, {}, {}}};
  j2.attrs = std::shared_ptr<const HighJoin>(std::move(hj2));

  // Project only 2 columns from j2 (c.k and a.v1), leaving 2/21 columns of j1
  // live (a.k for join + a.v1 for output).
  LambOp proj;
  proj.op = HighOp::kMap;
  proj.schema = Schema(
      "out", {Column("k", ValueType::kInt64), Column("v1", ValueType::kInt64)});
  proj.columns = {NamedExpression("k", ColumnValueExp("c.k")),
                  NamedExpression("v1", ColumnValueExp("a.v1"))};
  proj.inputs = {{4, {}, {}}};

  const HighProgram prog({make_scan(ta, a_sc, 20000), make_scan(tb, b_sc, 100),
                          make_scan(tc, c_sc, 100000), j1, j2, proj});

  ASSERT_SUCCESS(prog.GetStatus());
  const size_t expected =
      std::max(size_t{4} << 20,
               high_detail::EstimateRowSetMemoryBytes(20000, 2, 32) * 2);
  EXPECT_EQ(prog.Instructions()[4].working_set_bytes, expected);
  // Previously 20000 * (21*48 + 96) * 16 = 353 MiB.
  EXPECT_LT(prog.Instructions()[4].working_set_bytes, size_t{16} << 20);
  ASSERT_SUCCESS(ro.Abort());
}

TEST(HighProgramTest, L1bWaveBoundaryUsesDefaultPlannerOperatorMemoryBudget) {
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create("l1b_budget_" + RandomString()));
  const ScopeExit cleanup([&] { db->DeleteAll(); });
  Column pad_col("pad", ValueType::kVarChar);
  pad_col.SetMaxLength(2000);
  const Schema sc_a("ba", {Column("k", ValueType::kInt64), pad_col});
  const Schema sc_b("bb", {Column("k", ValueType::kInt64), pad_col});
  const std::string payload(1000, 'x');
  {
    auto w = db->BeginContext();
    ASSIGN_OR_ASSERT_FAIL(Table, ta, db->CreateTable(w, sc_a));
    ASSIGN_OR_ASSERT_FAIL(Table, tb, db->CreateTable(w, sc_b));
    for (int64_t i = 0; i < 400; ++i) {
      ASSERT_SUCCESS(
          ta.Insert(w.txn_, Row({Value(i), Value(std::string(payload))}))
              .GetStatus());
    }
    for (int64_t i = 0; i < 2000; ++i) {
      ASSERT_SUCCESS(
          tb.Insert(w.txn_, Row({Value(i), Value(std::string(payload))}))
              .GetStatus());
    }
    ASSERT_SUCCESS(db->RefreshStatistics(w, "ba"));
    ASSERT_SUCCESS(db->RefreshStatistics(w, "bb"));
    ASSERT_SUCCESS(w.PreCommit());
  }

  auto ro = db->BeginReadOnlyContext();
  ASSIGN_OR_ASSERT_FAIL(Table, ta, db->GetTable(ro, "ba"));
  ASSIGN_OR_ASSERT_FAIL(Table, tb, db->GetTable(ro, "bb"));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TableStatistics>, st_a,
                        ro.GetStats("ba"));
  ASSIGN_OR_ASSERT_FAIL(std::shared_ptr<TableStatistics>, st_b,
                        ro.GetStats("bb"));

  auto make_plan = [&](size_t extra_blocking_ops) -> Plan {
    Plan scan_a = std::make_shared<FullScanPlan>(ta, *st_a);
    AggregatePayload p1{
        .group_keys = {NamedExpression("k", ColumnValueExp("ba.k")),
                       NamedExpression("pad", ColumnValueExp("ba.pad"))},
        .aggregates = {},
        .estimated_groups = 10.0,
    };
    Plan wave1 = std::make_shared<HashAggregatePlan>(scan_a, std::move(p1));
    Plan scan_b = std::make_shared<FullScanPlan>(tb, *st_b);
    Plan cur = std::make_shared<ProductPlan>(
        wave1, std::vector<ColumnName>{ColumnName("", "k")}, scan_b,
        std::vector<ColumnName>{ColumnName("bb", "k")}, HashJoinMode::kInMemory,
        JoinKind::kInner);
    for (size_t i = 0; i < extra_blocking_ops; ++i) {
      cur = std::make_shared<DistinctPlan>(cur, std::vector<Expression>{});
    }
    return cur;
  };

  auto run_explain = [&](size_t extra_blocking_ops) -> std::string {
    PipelineLoweringOptions opts;
    opts.capture_explain = true;
    opts.requested_dop = 1;
    auto exec_or = PipelineLowering::LowerToExecutor(
        make_plan(extra_blocking_ops), ro, opts);
    EXPECT_TRUE(exec_or.HasValue()) << exec_or.GetStatus();
    if (!exec_or.HasValue()) {
      return {};
    }
    Executor exec = exec_or.MoveValue();
    auto* l1b = dynamic_cast<AdaptiveWaveBoundaryExecutor*>(exec.get());
    EXPECT_NE(l1b, nullptr);
    DataChunk ch;
    size_t count = 0;
    while (exec->NextBatch(&ch) > 0) {
      count += ch.Size();
    }
    EXPECT_TRUE(exec->GetStatus().ok()) << exec->GetStatus();
    EXPECT_EQ(count, 400U);
    if (l1b != nullptr) {
      EXPECT_EQ(l1b->LastStats().triggered, 1U);
    }
    std::ostringstream exp;
    exec->Explain(exp, 0);
    return exp.str();
  };

  auto& pb = ProcessMemoryBudget::Global();
  auto& qm = QueryMemoryBudget::Global();
  const size_t prev_pm = pb.Limit();
  const size_t prev_ov = pb.OpMemoryOverrideBytes();
  const bool prev_as = pb.AlwaysSpillEnabled();
  const size_t prev_qm = qm.Limit();
  const ScopeExit restore([&] {
    pb.SetTestAlwaysSpill(prev_as);
    pb.SetTestOpMemoryBytes(prev_ov);
    pb.ResetForTest(prev_pm);
    qm.ResetForTest(prev_qm);
  });
  pb.SetTestOpMemoryBytes(0);
  pb.SetTestAlwaysSpill(false);

  // Build side is ~409 KiB (400 rows * ~1048B). Under a 64 MiB query budget it
  // stays in memory and attaches a dynamic filter.
  qm.ResetForTest(size_t{64} << 20, /*isolate_from_process=*/true);
  const std::string wide_exp = run_explain(/*extra_blocking_ops=*/0);

  // Under a 256 KiB query budget (op_override unset), L1b must use
  // DefaultPlannerOperatorMemoryBudgetBytes instead of hardcoded 64 MiB and
  // switch to hybrid mode (suppressing the in-memory dynamic filter).
  qm.ResetForTest(size_t{256} << 10, /*isolate_from_process=*/true);
  const std::string tight_exp = run_explain(/*extra_blocking_ops=*/0);

  // Under a 1 MiB query budget, 1 downstream blocking op gets 1 MiB (fits),
  // while 4 downstream blocking ops split to 256 KiB (hybrid).
  qm.ResetForTest(size_t{1} << 20, /*isolate_from_process=*/true);
  const std::string split1_exp = run_explain(/*extra_blocking_ops=*/0);
  const std::string split4_exp = run_explain(/*extra_blocking_ops=*/3);

  // AlwaysSpillEnabled caps DefaultPlannerOperatorMemoryBudgetBytes at 256 KiB
  // even under a 64 MiB query budget.
  qm.ResetForTest(size_t{64} << 20, /*isolate_from_process=*/true);
  pb.SetTestAlwaysSpill(true);
  const std::string spill_exp = run_explain(/*extra_blocking_ops=*/0);

  EXPECT_NE(wide_exp.find("DynamicFilter"), std::string::npos) << wide_exp;
  EXPECT_EQ(tight_exp.find("DynamicFilter"), std::string::npos) << tight_exp;
  EXPECT_NE(split1_exp.find("DynamicFilter"), std::string::npos) << split1_exp;
  EXPECT_EQ(split4_exp.find("DynamicFilter"), std::string::npos) << split4_exp;
  EXPECT_EQ(spill_exp.find("DynamicFilter"), std::string::npos) << spill_exp;
  ASSERT_SUCCESS(ro.Abort());
}

TEST(HighProgramTest, L1bHybridThresholdAndReassociationFollowCostModel) {
  ASSIGN_OR_ASSERT_FAIL(std::unique_ptr<Database>, db,
                        Database::Create("l1b_cost_" + RandomString()));
  const ScopeExit cleanup([&] { db->DeleteAll(); });
  Column pad_1k("pad", ValueType::kVarChar);
  pad_1k.SetMaxLength(2000);
  Column pad_4k("pad", ValueType::kVarChar);
  pad_4k.SetMaxLength(8192);
  {
    auto w = db->BeginContext();
    auto create_fill = [&](const std::string& name, const Schema& sc,
                           int64_t rows, bool has_str, size_t str_len,
                           char ch) {
      ASSIGN_OR_ASSERT_FAIL(Table, tbl, db->CreateTable(w, sc));
      const std::string s(str_len, ch);
      for (int64_t i = 0; i < rows; ++i) {
        if (has_str) {
          ASSERT_SUCCESS(
              tbl.Insert(w.txn_, Row({Value(i), Value(std::string(s))}))
                  .GetStatus());
        } else {
          ASSERT_SUCCESS(
              tbl.Insert(w.txn_, Row({Value(i), Value(i * 7)})).GetStatus());
        }
      }
      ASSERT_SUCCESS(db->RefreshStatistics(w, name));
    };
    create_fill("ha", Schema("ha", {Column("k", ValueType::kInt64), pad_1k}),
                400, true, 1000, 'a');
    create_fill("hb", Schema("hb", {Column("k", ValueType::kInt64), pad_1k}),
                2000, true, 1000, 'b');
    create_fill("ta_tiny",
                Schema("ta_tiny", {Column("k", ValueType::kInt64),
                                   Column("v", ValueType::kInt64)}),
                64, false, 0, ' ');
    create_fill("tb_tiny",
                Schema("tb_tiny", {Column("k", ValueType::kInt64),
                                   Column("v", ValueType::kInt64)}),
                300, false, 0, ' ');
    create_fill("rx",
                Schema("rx", {Column("k", ValueType::kInt64),
                              Column("g", ValueType::kInt64)}),
                500, false, 0, ' ');
    create_fill("ry_narrow",
                Schema("ry_narrow", {Column("k", ValueType::kInt64),
                                     Column("v", ValueType::kInt64)}),
                1000, false, 0, ' ');
    create_fill("rz_wide",
                Schema("rz_wide", {Column("k", ValueType::kInt64), pad_4k}),
                100, true, 4096, 'z');
    create_fill("ry_wide",
                Schema("ry_wide", {Column("k", ValueType::kInt64), pad_4k}),
                400, true, 4096, 'y');
    create_fill("rz_narrow",
                Schema("rz_narrow", {Column("k", ValueType::kInt64),
                                     Column("w", ValueType::kInt64)}),
                150, false, 0, ' ');
    create_fill("ry_tie",
                Schema("ry_tie", {Column("k", ValueType::kInt64),
                                  Column("v", ValueType::kInt64)}),
                300, false, 0, ' ');
    create_fill("rz_tie",
                Schema("rz_tie", {Column("k", ValueType::kInt64),
                                  Column("w", ValueType::kInt64)}),
                300, false, 0, ' ');
    create_fill("rx_sp",
                Schema("rx_sp", {Column("k", ValueType::kInt64),
                                 Column("g", ValueType::kInt64)}),
                1000, false, 0, ' ');
    create_fill("ry_sp",
                Schema("ry_sp", {Column("k", ValueType::kInt64),
                                 Column("v", ValueType::kInt64)}),
                1000, false, 0, ' ');
    create_fill("rz_sp",
                Schema("rz_sp", {Column("k", ValueType::kInt64),
                                 Column("w", ValueType::kInt64)}),
                750, false, 0, ' ');
    ASSERT_SUCCESS(w.PreCommit());
  }

  auto ro = db->BeginReadOnlyContext();
  auto scan_of = [&](const std::string& name) -> Plan {
    auto t = ro.GetTable(name);
    auto s = ro.GetStats(name);
    EXPECT_TRUE(t.HasValue()) << name;
    EXPECT_TRUE(s.HasValue()) << name;
    return std::make_shared<FullScanPlan>(*t.Value(), *s.Value());
  };
  auto drain_l1b = [&](const Plan& plan, L1bWaveReoptStats* stats_out,
                       std::string* explain_out) -> size_t {
    PipelineLoweringOptions opts;
    opts.capture_explain = (explain_out != nullptr);
    opts.requested_dop = 1;
    auto exec_or = PipelineLowering::LowerToExecutor(plan, ro, opts);
    EXPECT_TRUE(exec_or.HasValue()) << exec_or.GetStatus();
    if (!exec_or.HasValue()) {
      return 0;
    }
    Executor exec = exec_or.MoveValue();
    auto* l1b = dynamic_cast<AdaptiveWaveBoundaryExecutor*>(exec.get());
    EXPECT_NE(l1b, nullptr);
    DataChunk ch;
    size_t count = 0;
    while (exec->NextBatch(&ch) > 0) {
      count += ch.Size();
    }
    EXPECT_TRUE(exec->GetStatus().ok()) << exec->GetStatus();
    if (l1b != nullptr && stats_out != nullptr) {
      *stats_out = l1b->LastStats();
    }
    if (explain_out != nullptr) {
      std::ostringstream oss;
      exec->Explain(oss, 0);
      *explain_out = oss.str();
    }
    return count;
  };

  auto& pb = ProcessMemoryBudget::Global();
  auto& qm = QueryMemoryBudget::Global();
  const size_t prev_ov = pb.OpMemoryOverrideBytes();
  const bool prev_as = pb.AlwaysSpillEnabled();
  const size_t prev_qm = qm.Limit();
  const ScopeExit restore([&] {
    pb.SetTestAlwaysSpill(prev_as);
    pb.SetTestOpMemoryBytes(prev_ov);
    qm.ResetForTest(prev_qm);
  });
  pb.SetTestAlwaysSpill(false);
  qm.ResetForTest(0, /*isolate_from_process=*/true);

  // 1. Exact 1.0x hybrid threshold (no ad-hoc 3/4 factor): build side is
  // 400 * 1048B = 419,200B (~409.4 KiB), above 3/4 of 512 KiB (384 KiB) yet
  // <= 512 KiB. It stays in memory at 512 KiB and switches to hybrid at 400
  // KiB.
  auto make_hyb_plan = [&](const std::string& a, const std::string& b,
                           bool with_pad, double est) -> Plan {
    std::vector<NamedExpression> gks{
        NamedExpression("k", ColumnValueExp(a + ".k"))};
    if (with_pad) {
      gks.push_back(NamedExpression("pad", ColumnValueExp(a + ".pad")));
    }
    AggregatePayload p1{.group_keys = std::move(gks),
                        .aggregates = {},
                        .estimated_groups = est};
    Plan wave1 = std::make_shared<HashAggregatePlan>(scan_of(a), std::move(p1));
    return std::make_shared<ProductPlan>(
        wave1, std::vector<ColumnName>{ColumnName("", "k")}, scan_of(b),
        std::vector<ColumnName>{ColumnName(b, "k")}, HashJoinMode::kInMemory,
        JoinKind::kInner);
  };
  L1bWaveReoptStats st_512, st_400, st_tiny_mem, st_tiny_spill;
  std::string exp_512, exp_400, exp_tiny_mem, exp_tiny_spill;
  pb.SetTestOpMemoryBytes(size_t{512} << 10);
  EXPECT_EQ(drain_l1b(make_hyb_plan("ha", "hb", true, 10.0), &st_512, &exp_512),
            400U);
  pb.SetTestOpMemoryBytes(size_t{400} << 10);
  EXPECT_EQ(drain_l1b(make_hyb_plan("ha", "hb", true, 10.0), &st_400, &exp_400),
            400U);
  EXPECT_EQ(st_512.triggered, 1U);
  EXPECT_EQ(st_400.triggered, 1U);
  EXPECT_NE(exp_512.find("DynamicFilter"), std::string::npos) << exp_512;
  EXPECT_EQ(exp_400.find("DynamicFilter"), std::string::npos) << exp_400;

  // AlwaysSpillEnabled forces hybrid mode even for a 4 KiB build under 256 KiB.
  pb.SetTestOpMemoryBytes(size_t{256} << 10);
  EXPECT_EQ(drain_l1b(make_hyb_plan("ta_tiny", "tb_tiny", false, 2.0),
                      &st_tiny_mem, &exp_tiny_mem),
            64U);
  pb.SetTestAlwaysSpill(true);
  EXPECT_EQ(drain_l1b(make_hyb_plan("ta_tiny", "tb_tiny", false, 2.0),
                      &st_tiny_spill, &exp_tiny_spill),
            64U);
  EXPECT_NE(exp_tiny_mem.find("DynamicFilter"), std::string::npos)
      << exp_tiny_mem;
  EXPECT_EQ(exp_tiny_spill.find("DynamicFilter"), std::string::npos)
      << exp_tiny_spill;

  // 2. TryReassociateInnerJoinChain: wide vs narrow, tie hysteresis, and spill.
  auto make_chain = [&](const std::string& x, const std::string& y,
                        const std::string& z) -> Plan {
    AggregatePayload p1{
        .group_keys = {NamedExpression("k", ColumnValueExp(x + ".k"))},
        .aggregates = {NamedExpression(
            "cnt", std::make_shared<AggregateExpression>(
                       AggregationType::kCount, ConstantValueExp(Value(1))))},
        .estimated_groups = 5.0,
    };
    Plan wave1 = std::make_shared<HashAggregatePlan>(scan_of(x), std::move(p1));
    Plan xy = std::make_shared<ProductPlan>(
        wave1, std::vector<ColumnName>{ColumnName("", "k")}, scan_of(y),
        std::vector<ColumnName>{ColumnName(y, "k")}, HashJoinMode::kInMemory,
        JoinKind::kInner);
    return std::make_shared<ProductPlan>(
        xy, std::vector<ColumnName>{ColumnName("", "k")}, scan_of(z),
        std::vector<ColumnName>{ColumnName(z, "k")}, HashJoinMode::kInMemory,
        JoinKind::kInner);
  };

  pb.SetTestAlwaysSpill(false);
  pb.SetTestOpMemoryBytes(size_t{64} << 20);
  // Z (100 wide) < Y (1000 narrow) / 4, yet wide Z makes (X ⋈ Z) ⋈ Y pricier.
  L1bWaveReoptStats st_wide_z;
  EXPECT_EQ(
      drain_l1b(make_chain("rx", "ry_narrow", "rz_wide"), &st_wide_z, nullptr),
      100U);
  EXPECT_EQ(st_wide_z.triggered, 1U);
  EXPECT_EQ(st_wide_z.reassociated_joins, 0U);

  // Z (150 narrow) >= Y (400 wide) / 4, yet narrow Z makes (X ⋈ Z) ⋈ Y cheaper.
  L1bWaveReoptStats st_wide_y;
  EXPECT_EQ(
      drain_l1b(make_chain("rx", "ry_wide", "rz_narrow"), &st_wide_y, nullptr),
      150U);
  EXPECT_EQ(st_wide_y.triggered, 1U);
  EXPECT_EQ(st_wide_y.reassociated_joins, 1U);

  // Equal cost (300 vs 300) does not reassociate due to hysteresis.
  L1bWaveReoptStats st_tie;
  EXPECT_EQ(drain_l1b(make_chain("rx", "ry_tie", "rz_tie"), &st_tie, nullptr),
            300U);
  EXPECT_EQ(st_tie.triggered, 1U);
  EXPECT_EQ(st_tie.reassociated_joins, 0U);

  // X=1000, Y=1000, Z=750 (all 64B floor): in memory reassoc is ~8% cheaper
  // (below 10% hysteresis), so stays left-deep; at 50 KiB (51,200B), X and Y
  // spill (64,000B) while Z and XZ fit (48,000B), so it reassociates.
  L1bWaveReoptStats st_sp_mem, st_sp_tight, st_sp_always;
  EXPECT_EQ(
      drain_l1b(make_chain("rx_sp", "ry_sp", "rz_sp"), &st_sp_mem, nullptr),
      750U);
  EXPECT_EQ(st_sp_mem.reassociated_joins, 0U);

  pb.SetTestOpMemoryBytes(size_t{50} << 10);
  EXPECT_EQ(
      drain_l1b(make_chain("rx_sp", "ry_sp", "rz_sp"), &st_sp_tight, nullptr),
      750U);
  EXPECT_EQ(st_sp_tight.reassociated_joins, 1U);

  pb.SetTestOpMemoryBytes(size_t{64} << 20);
  pb.SetTestAlwaysSpill(true);
  EXPECT_EQ(drain_l1b(make_chain("rx", "ry_wide", "rz_narrow"), &st_sp_always,
                      nullptr),
            150U);
  EXPECT_EQ(st_sp_always.reassociated_joins, 1U);

  ASSERT_SUCCESS(ro.Abort());
}

}  // namespace
}  // namespace tinylamb
