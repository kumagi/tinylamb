/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "executor/detail/batch_expression.hpp"

#include <algorithm>
#include <cstdint>
#include <vector>

#include "common/platform/process.hpp"
#include "expression/stage_opt.hpp"

namespace tinylamb {

BatchExpression::BatchExpression(const Expression& expression,
                                 const Schema& schema,
                                 std::optional<size_t> output)
    : code_(Bind(expression, schema, output)), predicate_(!output) {}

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
  // Share immutable bytecode. Each worker owns its promotion and JIT handles.
  BatchExpression copy(predicate_);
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

StatusOr<ColumnVector> BatchExpression::Evaluate(const DataChunk& input,
                                                 const Schema& schema,
                                                 size_t threshold,
                                                 size_t early_threshold,
                                                 size_t& jit_batches) {
  if (Empty()) return Status::kInvalidArgument;
  auto* stage = std::get_if<LambProjectionStage::Bound>(&code_);
  auto* bytecode = std::get_if<Bytecode>(&code_);
  rows_seen_ += input.Size();
  if (!attempted_) {
    auto bind_stage = [&](auto&& resolve) {
      std::vector<LambScalar::DecimalInput> decimals;
      const bool has_numeric = HasNumericStageInput(stage->stage.program);
      if (has_numeric) {
        bool packed = false;
        if (!AppendChunkStageDecimals(input, stage->stage, decimals, &packed) ||
            !packed) {
          decimals.clear();
        }
      }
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
    auto build_stage_program = [&]() {
      std::vector<size_t> in_cols;
      in_cols.reserve(stage->stage.inputs.size());
      for (const size_t c : stage->stage.inputs) {
        if (std::ranges::find(in_cols, c) == in_cols.end())
          in_cols.push_back(c);
      }
      const LambScalar* prog = &stage->stage.program;
      const std::span<const LambScalar* const> projs(&prog, 1);
      StageProgram sp = StageProgram::Build(nullptr, projs, in_cols);
      PlanStageRegions(sp, projs);
      return sp;
    };
    if (rows_seen_ >= threshold ||
        (rows_seen_ >= early_threshold && input.Size() >= kDefaultVectorSize)) {
      attempted_ = true;
      if (stage) {
        const StageProgram sp = build_stage_program();
        (void)bind_stage([&](LambScalar::DecimalInputs frames) {
          return JitInt64Kernels::CompileStage(stage->stage.program, nullptr,
                                               frames, &sp);
        });
      }
    } else if (stage && !input.Empty() && threshold != SIZE_MAX &&
               !cache_checked_) {
      cache_checked_ = true;
      if (!platform::EnvTruthy("TINYLAMB_DISABLE_STAGE_JIT")) {
        const StageProgram sp = build_stage_program();
        if (bind_stage([&](LambScalar::DecimalInputs frames) {
              return JitInt64Kernels::LookupStage(stage->stage.program, nullptr,
                                                  frames, &sp);
            })) {
          attempted_ = true;
        }
      }
    }
  }
  if (stage) {
    bool attempted = false;
    // Like bytecode, Projection binds by ordinal. AdoptColumns drops names
    // when constructing the augmented CSE layout.
    auto result = stage->Evaluate(input, schema, &attempted, predicate_);
    if (attempted) ++jit_batches;
    return result;
  }
  return bytecode->Evaluate(input, false, &jit_batches);
}

}  // namespace tinylamb
