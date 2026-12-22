/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "executor/detail/batch_expression.hpp"

#include <algorithm>
#include <cstdint>
#include <vector>

#include "common/platform/process.hpp"
#include "executor/detail/pipeline/pipeline_ops.hpp"
#include "expression/stage_opt.hpp"

namespace tinylamb {

BatchExpression::BatchExpression(const Expression& expression,
                                 const Schema& schema,
                                 std::optional<size_t> output)
    : code_(Bind(expression, schema, output)),
      rows_seen_(std::make_shared<std::atomic<size_t>>(0)),
      predicate_(!output) {}

BatchExpression::Binding BatchExpression::Bind(const Expression& expression,
                                               const Schema& schema,
                                               std::optional<size_t> output,
                                               bool allow_fallback) {
  if (!expression || !BytecodeEnabled()) return {};
  LambLiteralFrame literals;
  if (auto item =
          LambProjectionStage::Match(output, expression, schema, &literals))
    return LambProjectionStage::Bound{std::move(*item), std::move(literals),
                                      std::nullopt};
  if (!allow_fallback) return {};
  using Context = BytecodeCompiler::Context;
  if (auto bc = BytecodeCompiler::Compile(
          expression, schema, output ? Context::kValue : Context::kFilter))
    return Bytecode{std::make_shared<const BytecodeProgram>(std::move(*bc))};
  return {};
}

BatchExpression BatchExpression::CloneForWorker() const {
  // Share immutable bytecode and the R4b row counter; each worker owns its
  // own JIT handle.
  BatchExpression copy(predicate_);
  copy.rows_seen_ = rows_seen_;
  if (auto* stage = std::get_if<LambProjectionStage::Bound>(&code_))
    copy.code_.emplace<LambProjectionStage::Bound>(
        stage->stage, stage->literals, std::nullopt);
  else if (auto* bc = std::get_if<Bytecode>(&code_))
    copy.code_ = Bytecode{bc->program};
  return copy;
}

ValueType BatchExpression::ResultType() const {
  if (auto* stage = std::get_if<LambProjectionStage::Bound>(&code_))
    return stage->stage.program.code.back().type;
  if (auto* bc = std::get_if<Bytecode>(&code_))
    return bc->program->ResultType();
  return ValueType::kNull;
}

StatusOr<ColumnVector> BatchExpression::Bytecode::Evaluate(
    const DataChunk& input, bool, size_t*) const {
  return program->TryEvaluateBatch(input);
}

StatusOr<ColumnVector> BatchExpression::Bytecode::Evaluate(
    const TileView& input, bool, size_t*) const {
  // Temporary bridge until Phase 3 (3-J) retires BytecodeProgram.
  DataChunk chunk;
  RETURN_IF_FAIL(MaterializeTileToDataChunk(input, &chunk, nullptr,
                                            /*populate_zone_maps=*/false));
  return program->TryEvaluateBatch(chunk);
}

namespace {

StageProgram BuildBatchStageProgram(const LambProjectionStage::Item& item) {
  std::vector<size_t> in_cols;
  in_cols.reserve(item.inputs.size());
  for (const size_t c : item.inputs) {
    if (std::ranges::find(in_cols, c) == in_cols.end()) in_cols.push_back(c);
  }
  const LambScalar* prog = &item.program;
  const std::span<const LambScalar* const> projs(&prog, 1);
  StageProgram sp = StageProgram::Build(nullptr, projs, in_cols);
  PlanStageRegions(sp, projs);
  return sp;
}

template <typename TryBind>
void MaybePromoteStage(LambProjectionStage::Bound* stage, size_t rows,
                       bool reached, size_t threshold, bool& attempted,
                       bool& cache_checked, JitCompileSink jit_sink,
                       TryBind&& try_bind) {
  if (attempted) return;
  auto bind_stage = [&](std::vector<LambScalar::DecimalInput> decimals,
                        bool has_numeric, auto&& resolve) {
    const std::span<const LambScalar::DecimalInput> frame(decimals);
    const LambScalar::DecimalInputs frames =
        decimals.empty() ? LambScalar::DecimalInputs{}
                         : LambScalar::DecimalInputs(&frame, 1);
    auto resolved = resolve(frames);
    if (!resolved) return false;
    stage->kernel = std::move(resolved);
    stage->kernel_decimals = std::move(decimals);
    if (has_numeric)
      stage->decimal_kernels = std::make_shared<LambDecimalKernelCache>();
    return true;
  };
  if (reached) {
    if (!stage || platform::EnvTruthy("TINYLAMB_DISABLE_STAGE_JIT")) {
      attempted = true;
      return;
    }
    // Gate compilation on BindStageInputs so non-flat/kNullRowIndex batches
    // never produce a compiled-but-unexecuted stage kernel.
    std::vector<LambScalar::DecimalInput> decimals;
    const bool has_numeric = HasNumericStageInput(stage->stage.program);
    if (!try_bind(stage->stage, has_numeric ? &decimals : nullptr)) return;
    if (!HasPackedDecimal(decimals)) decimals.clear();
    attempted = true;
    const StageProgram sp = BuildBatchStageProgram(stage->stage);
    (void)bind_stage(std::move(decimals), has_numeric,
                     [&](LambScalar::DecimalInputs frames) {
                       auto k = JitInt64Kernels::CompileStage(
                           stage->stage.program, nullptr, frames, &sp);
                       jit_sink.RecordIfFresh(k);
                       return k;
                     });
  } else if (stage && rows > 0 && threshold != SIZE_MAX && !cache_checked) {
    if (platform::EnvTruthy("TINYLAMB_DISABLE_STAGE_JIT")) {
      cache_checked = true;
      return;
    }
    std::vector<LambScalar::DecimalInput> decimals;
    const bool has_numeric = HasNumericStageInput(stage->stage.program);
    if (!try_bind(stage->stage, has_numeric ? &decimals : nullptr)) return;
    if (!HasPackedDecimal(decimals)) decimals.clear();
    cache_checked = true;
    const StageProgram sp = BuildBatchStageProgram(stage->stage);
    if (bind_stage(std::move(decimals), has_numeric,
                   [&](LambScalar::DecimalInputs frames) {
                     return JitInt64Kernels::LookupStage(stage->stage.program,
                                                         nullptr, frames, &sp);
                   })) {
      attempted = true;
    }
  }
}

}  // namespace

StatusOr<ColumnVector> BatchExpression::Evaluate(
    const DataChunk& input, const Schema& schema, size_t threshold,
    size_t early_threshold, size_t& jit_batches, JitCompileSink jit_sink) {
  if (Empty()) return Status::kInvalidArgument;
  auto* stage = std::get_if<LambProjectionStage::Bound>(&code_);
  auto* bytecode = std::get_if<Bytecode>(&code_);
  if (!rows_seen_) rows_seen_ = std::make_shared<std::atomic<size_t>>(0);
  const bool reached =
      R4bGate::ObserveRows(*rows_seen_, input.Size(), threshold,
                           early_threshold, kDefaultVectorSize);
  MaybePromoteStage(stage, input.Size(), reached, threshold, attempted_,
                    cache_checked_, jit_sink,
                    [&](const LambProjectionStage::Item& item,
                        std::vector<LambScalar::DecimalInput>* decimals) {
                      if (input.Empty() || input.Size() > kDefaultVectorSize ||
                          !(predicate_ ? input.HasNamedLayout(schema)
                                       : input.HasLayout(schema))) {
                        return false;
                      }
                      std::vector<LambScalar::Input> views;
                      return BindStageInputs(input, item, views, decimals);
                    });
  if (stage) {
    bool attempted = false;
    // Like bytecode, Projection binds by ordinal. AdoptColumns drops names
    // when constructing the augmented CSE layout.
    auto result = stage->Evaluate(input, schema, &attempted, predicate_,
                                  nullptr, jit_sink);
    if (attempted) ++jit_batches;
    return result;
  }
  return bytecode->Evaluate(input, false, &jit_batches);
}

StatusOr<ColumnVector> BatchExpression::Evaluate(
    const TileView& input, const Schema& schema, size_t threshold,
    size_t early_threshold, size_t& jit_batches, JitCompileSink jit_sink) {
  if (Empty()) return Status::kInvalidArgument;
  auto* stage = std::get_if<LambProjectionStage::Bound>(&code_);
  auto* bytecode = std::get_if<Bytecode>(&code_);
  if (!rows_seen_) rows_seen_ = std::make_shared<std::atomic<size_t>>(0);
  const bool reached =
      R4bGate::ObserveRows(*rows_seen_, input.Size(), threshold,
                           early_threshold, kDefaultVectorSize);
  MaybePromoteStage(stage, input.Size(), reached, threshold, attempted_,
                    cache_checked_, jit_sink,
                    [&](const LambProjectionStage::Item& item,
                        std::vector<LambScalar::DecimalInput>* decimals) {
                      if (input.Empty() || input.Size() > kDefaultVectorSize ||
                          !TileHasLayout(input, schema)) {
                        return false;
                      }
                      std::vector<LambScalar::Input> views;
                      return BindStageInputs(input, item, views, decimals);
                    });
  if (stage) {
    bool attempted = false;
    auto result = stage->Evaluate(input, schema, &attempted, nullptr, jit_sink);
    if (attempted) ++jit_batches;
    return result;
  }
  return bytecode->Evaluate(input, false, &jit_batches);
}

}  // namespace tinylamb
