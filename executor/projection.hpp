/** Copyright 2023 KUMAZAKI Hiroki. Licensed under Apache-2.0. */

#ifndef TINYLAMB_PROJECTION_HPP
#define TINYLAMB_PROJECTION_HPP

#include <memory>
#include <optional>
#include <span>
#include <variant>
#include <vector>

#include "executor/detail/high_program.hpp"
#include "executor/executor_base.hpp"
#include "expression/bytecode.hpp"
#include "expression/jit.hpp"
#include "expression/named_expression.hpp"
#include "type/schema.hpp"

namespace tinylamb {

class Projection : public ExecutorBase {
 public:
  Projection(std::vector<NamedExpression> expressions, Schema input_schema,
             Executor src,
             size_t jit_threshold_rows = JitDefaultThresholdRows());
  Projection(const Projection&) = delete;
  Projection(Projection&&) = delete;
  Projection& operator=(const Projection&) = delete;
  Projection& operator=(Projection&&) = delete;
  ~Projection() override = default;

  size_t ProjectChunk(const DataChunk& input, DataChunk* destination);
  size_t NextBatch(DataChunk* destination,
                   size_t max_rows = kDefaultVectorSize) override;
  void Dump(std::ostream& o, int indent) const override;
  void DumpHeader(std::ostream& o, int indent,
                  bool leading_indent = false) const;
  [[nodiscard]] size_t JitBatches() const { return jit_batches_; }
  [[nodiscard]] static bool HasCseCandidates(
      std::span<const NamedExpression> expressions, const Schema& schema);
  [[nodiscard]] const std::vector<size_t>& CseUseCounts() const {
    return cse_use_counts_;
  }

 private:
  std::vector<NamedExpression> expressions_;
  std::vector<size_t> direct_columns_;
  std::vector<uint32_t> direct_selection_;
  // Batch-local CSE slots evaluated into hidden columns.
  std::vector<size_t> cse_use_counts_;
  Schema augmented_schema_;
  Schema input_schema_;
  Executor src_;
  DataChunk input_batch_;
  DataChunk cse_input_batch_;
  struct Program {
    std::variant<std::monostate, LambProjectionStage::Bound, BytecodeProgram>
        code;
    std::optional<JitBranchlessProgram> branchless;
    size_t rows_seen{0};
    bool attempted{false};
    [[nodiscard]] bool Empty() const {
      return std::holds_alternative<std::monostate>(code);
    }
  };
  static Program Compile(const Expression& expression, const Schema& schema,
                         size_t output);
  StatusOr<ColumnVector> Evaluate(Program& program, const DataChunk& input,
                                  const Schema& schema);
  std::vector<Program> cse_programs_;
  std::vector<Program> programs_;
  size_t jit_threshold_rows_;
  size_t jit_early_promotion_rows_;
  size_t jit_batches_{0};
};

}  // namespace tinylamb

#endif  // TINYLAMB_PROJECTION_HPP
