/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "executor/detail/batch_expression.hpp"

namespace tinylamb {

BatchExpression::BatchExpression(const Expression& expression,
                                 const Schema& schema,
                                 std::optional<size_t> output)
    : code_(Bind(expression, schema, output)), predicate_(!output) {}

BatchExpression::Binding BatchExpression::Bind(const Expression& expression,
                                               const Schema& schema,
                                               std::optional<size_t> output) {
  if (!expression || !BytecodeEnabled()) return {};
  std::vector<int64_t> literals;
  if (auto item = LambProjectionStage::Match(output.value_or(0), expression,
                                             schema, &literals);
      item && (output || item->program.IsPredicate()))
    return LambProjectionStage::Bound{std::move(*item), std::move(literals),
                                      std::nullopt};
  using Context = BytecodeCompiler::Context;
  if (auto bc = BytecodeCompiler::Compile(
          expression, schema, output ? Context::kValue : Context::kFilter))
    return std::make_shared<const BytecodeProgram>(std::move(*bc));
  return {};
}

BatchExpression BatchExpression::CloneForWorker() const {
  // Share immutable bytecode. Each worker owns its promotion and JIT handles.
  BatchExpression copy(predicate_);
  if (auto* stage = std::get_if<LambProjectionStage::Bound>(&code_))
    copy.code_.emplace<LambProjectionStage::Bound>(
        stage->stage, stage->literals, std::nullopt);
  else if (auto* bc = std::get_if<Bytecode>(&code_))
    copy.code_ = *bc;
  return copy;
}

ValueType BatchExpression::ResultType() const {
  if (auto* stage = std::get_if<LambProjectionStage::Bound>(&code_))
    return stage->stage.program.code.back().type;
  if (auto* bc = std::get_if<Bytecode>(&code_)) return (*bc)->ResultType();
  return ValueType::kNull;
}

StatusOr<ColumnVector> BatchExpression::Evaluate(const DataChunk& input,
                                                 const Schema& schema,
                                                 size_t threshold,
                                                 size_t early_threshold,
                                                 size_t& jit_batches) {
  if (Empty()) return Status::kInvalidArgument;
  auto* stage = std::get_if<LambProjectionStage::Bound>(&code_);
  const auto* bytecode = stage ? nullptr : std::get<Bytecode>(code_).get();
  rows_seen_ += input.Size();
  if (!attempted_ &&
      (rows_seen_ >= threshold ||
       (rows_seen_ >= early_threshold && input.Size() >= kDefaultVectorSize))) {
    attempted_ = true;
    if (stage) {
      stage->kernel = JitInt64Kernels::CompileStage(stage->stage.program);
    } else if (bytecode->ResultType() == ValueType::kInt64) {
      branchless_ = JitBranchlessProgram::CompileForChunk(*bytecode, schema);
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
  if (branchless_ &&
      (predicate_ ? input.HasNamedLayout(schema) : input.HasLayout(schema))) {
    ColumnVector output;
    if (TryEvaluateChunkWithJit(*branchless_, input, &output)) {
      ++jit_batches;
      return output;
    }
  }
  return bytecode->TryEvaluateBatch(input);
}

}  // namespace tinylamb
