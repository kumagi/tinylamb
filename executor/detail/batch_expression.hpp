/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#ifndef TINYLAMB_EXECUTOR_DETAIL_BATCH_EXPRESSION_HPP
#define TINYLAMB_EXECUTOR_DETAIL_BATCH_EXPRESSION_HPP

#include <atomic>
#include <memory>
#include <optional>
#include <variant>
#include <vector>

#include "executor/detail/high_program.hpp"
#include "expression/bytecode.hpp"
#include "expression/evaluation_context.hpp"
#include "expression/jit.hpp"

namespace tinylamb {

// One execution-local binding per scalar output. A missing output ordinal
// denotes a predicate. Callers own AST replay and conjunct error suppression.
class BatchExpression {
 public:
  // Tolerant conjunct replay suppresses SQL errors only.
  [[nodiscard]] static bool MustAbort(const Status& status) {
    return MustAbortEvaluation(status);
  }
  // Bind once against the physical ordinals. Stage formation and promotion
  // are caller decisions, independent of the choice of scalar evaluator.
  struct Bytecode {
    std::shared_ptr<const BytecodeProgram> program;

    [[nodiscard]] StatusOr<ColumnVector> Evaluate(
        const DataChunk& input, bool layout_matches,
        size_t* jit_batches = nullptr) const;
    [[nodiscard]] StatusOr<ColumnVector> Evaluate(
        const TileView& input, bool layout_matches = false,
        size_t* jit_batches = nullptr) const;
  };
  using Binding =
      std::variant<std::monostate, LambProjectionStage::Bound, Bytecode>;
  [[nodiscard]] static Binding Bind(const Expression& expression,
                                    const Schema& schema,
                                    std::optional<size_t> output,
                                    bool allow_fallback = true);
  BatchExpression(const Expression& expression, const Schema& schema,
                  std::optional<size_t> output = std::nullopt);
  [[nodiscard]] BatchExpression CloneForWorker() const;
  // Worker-local workspace for one pull. It borrows a single immutable
  // binding, never the rows or selections. An empty verdict requests AST
  // fallback; an error remains available for the join's suppression policy.
  class RowEvaluator {
   public:
    explicit RowEvaluator(const BatchExpression* predicate);
    [[nodiscard]] bool ReadsOnlyPrefix(size_t width) const {
      return binding_ && !std::holds_alternative<std::monostate>(*binding_) &&
             required_width_ <= width;
    }
    [[nodiscard]] StatusOr<std::optional<bool>> Match(
        const Row& left, const Row* right = nullptr);
    [[nodiscard]] StatusOr<std::optional<bool>> Match(const Row& left,
                                                      const Row& right) {
      return Match(left, &right);
    }
    [[nodiscard]] StatusOr<std::optional<bool>> Match(const DataChunk& left,
                                                      size_t lhs,
                                                      const DataChunk& right,
                                                      size_t rhs);
    [[nodiscard]] StatusOr<std::optional<bool>> Match(const TileView& left,
                                                      uint32_t lhs,
                                                      const TileView& right,
                                                      uint32_t rhs);

   private:
    const Binding* binding_;
    size_t required_width_{};
    std::vector<Value> values_;
    std::vector<LambScalar::InstMeta> meta_;
    std::vector<uint8_t> mask_active_;
    std::vector<uint8_t> has_err_;
    std::vector<Status> errs_;
  };
  [[nodiscard]] bool UsesStage() const {
    return std::holds_alternative<LambProjectionStage::Bound>(code_);
  }
  [[nodiscard]] bool Empty() const {
    return std::holds_alternative<std::monostate>(code_);
  }
  [[nodiscard]] ValueType ResultType() const;
  [[nodiscard]] StatusOr<ColumnVector> Evaluate(const DataChunk& input,
                                                const Schema& schema,
                                                size_t threshold,
                                                size_t early_threshold,
                                                size_t& jit_batches,
                                                JitCompileSink jit_sink = {});
  [[nodiscard]] StatusOr<ColumnVector> Evaluate(const TileView& input,
                                                const Schema& schema,
                                                size_t threshold,
                                                size_t early_threshold,
                                                size_t& jit_batches,
                                                JitCompileSink jit_sink = {});

 private:
  explicit BatchExpression(bool predicate) : predicate_(predicate) {}
  Binding code_;
  // Shared across CloneForWorker() so R4b observes aggregate worker volume.
  std::shared_ptr<std::atomic<size_t>> rows_seen_;
  bool attempted_{};
  bool cache_checked_{};
  bool predicate_;
};

}  // namespace tinylamb
#endif  // TINYLAMB_EXECUTOR_DETAIL_BATCH_EXPRESSION_HPP
