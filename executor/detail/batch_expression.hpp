/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#ifndef TINYLAMB_EXECUTOR_DETAIL_BATCH_EXPRESSION_HPP
#define TINYLAMB_EXECUTOR_DETAIL_BATCH_EXPRESSION_HPP

#include <memory>
#include <optional>
#include <variant>

#include "executor/detail/high_program.hpp"
#include "expression/bytecode.hpp"
#include "expression/jit.hpp"

namespace tinylamb {

// One execution-local binding per scalar output. A missing output ordinal
// denotes a predicate. Callers own AST replay and conjunct error suppression.
class BatchExpression {
 public:
  // Bind once against the physical ordinals. Stage formation and promotion
  // are caller decisions, independent of the choice of scalar evaluator.
  using Bytecode = std::shared_ptr<const BytecodeProgram>;
  using Binding =
      std::variant<std::monostate, LambProjectionStage::Bound, Bytecode>;
  [[nodiscard]] static Binding Bind(const Expression& expression,
                                    const Schema& schema,
                                    std::optional<size_t> output);
  BatchExpression(const Expression& expression, const Schema& schema,
                  std::optional<size_t> output = std::nullopt);
  [[nodiscard]] BatchExpression CloneForWorker() const;
  [[nodiscard]] bool Empty() const {
    return std::holds_alternative<std::monostate>(code_);
  }
  [[nodiscard]] ValueType ResultType() const;
  [[nodiscard]] StatusOr<ColumnVector> Evaluate(const DataChunk& input,
                                                const Schema& schema,
                                                size_t threshold,
                                                size_t early_threshold,
                                                size_t& jit_batches);

 private:
  explicit BatchExpression(bool predicate) : predicate_(predicate) {}
  Binding code_;
  std::optional<JitBranchlessProgram> branchless_;
  size_t rows_seen_{};
  bool attempted_{};
  bool predicate_;
};

}  // namespace tinylamb
#endif  // TINYLAMB_EXECUTOR_DETAIL_BATCH_EXPRESSION_HPP
