/** Copyright 2023 KUMAZAKI Hiroki. Licensed under Apache-2.0. */

#ifndef TINYLAMB_SELECTION_HPP
#define TINYLAMB_SELECTION_HPP

#include <cstdint>
#include <memory>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <vector>

#include "executor_base.hpp"
#include "expression/bytecode.hpp"
#include "expression/expression.hpp"
#include "expression/jit.hpp"
#include "expression/selection_vector.hpp"
#include "type/row.hpp"
#include "type/schema.hpp"

namespace tinylamb {
class ExpressionBase;

class Selection : public ExecutorBase {
 public:
  Selection(Expression exp, Schema schema, Executor src,
            size_t jit_threshold_rows = JitDefaultThresholdRows());
  Selection(const Selection&) = delete;
  Selection(Selection&&) = delete;
  Selection& operator=(const Selection&) = delete;
  Selection& operator=(Selection&&) = delete;
  ~Selection() override = default;

  // For an owned dense batch, retain payloads and bind matching rows only.
  Status SelectInPlace(DataChunk* input);
  void AppendSelected(const DataChunk& input, DataChunk* destination);
  void AppendSelectedProjected(const DataChunk& input,
                               std::span<const size_t> projected_cols,
                               DataChunk* destination);
  size_t NextBatch(DataChunk* destination,
                   size_t max_rows = kDefaultVectorSize) override;

  void Dump(std::ostream& o, int indent) const override;
  void DumpHeader(std::ostream& o, int indent,
                  bool leading_indent = false) const;
  static void DumpHeader(std::ostream& out, int indent, bool leading_indent,
                         const Expression& predicate, size_t rows_seen,
                         size_t rows_selected, size_t skipped_batches,
                         size_t jit_batches);
  void RecordEvaluated(size_t seen, size_t selected) noexcept {
    rows_seen_ += seen;
    rows_selected_ += selected;
  }
  [[nodiscard]] size_t SkippedBatches() const { return skipped_batches_; }
  [[nodiscard]] size_t JitBatches() const { return jit_batches_; }
  [[nodiscard]] size_t SimdBatches() const { return simd_batches_; }

 private:
  template <typename Emit>
  void SelectRows(const DataChunk& input, Emit&& gather_matching);
  void AppendSelectedImpl(const DataChunk& input,
                          std::span<const size_t> projected_cols,
                          bool use_projection, DataChunk* destination);
  Expression exp_;
  // Top-level conjuncts kept for commutative row-wise fallback when whole
  // predicate evaluators cannot run or raise mid-batch.
  std::vector<Expression> conjuncts_;
  Schema schema_;
  Executor src_;
  DataChunk input_batch_;
  size_t skipped_batches_{0};
  std::optional<BytecodeProgram> bytecode_;
  std::optional<JitInt64Kernels> jit_filter_;
  std::optional<JitBranchlessProgram> jit_branchless_;
  bool jit_attempted_{false};
  uint16_t jit_column_{0};
  int64_t jit_constant_{0};
  BinaryOperation jit_operation_{BinaryOperation::kEquals};
  std::vector<uint8_t> jit_keep_bytes_;
  std::vector<std::vector<uint8_t>> jit_null_scratch_;
  std::vector<JitColumnInput> jit_col_inputs_;
  enum class SimdFilterKind : uint8_t {
    kNone = 0,
    kInt64Const,
    kDoubleConst,
    kStringConst,
    kInt64ColCol,
    kDoubleColCol,
    kStringColCol,
  };
  struct SimdFilter {
    SimdFilterKind kind{SimdFilterKind::kNone};
    size_t column{0};
    size_t rhs_column{0};
    ValueType expected_type{ValueType::kNull};
    BinaryOperation operation{BinaryOperation::kEquals};
    int64_t int_constant{0};
    double double_constant{0.0};
    std::string string_constant;
  };
  SimdFilter simd_filter_;
  std::vector<std::string_view> simd_lhs_views_;
  std::vector<std::string_view> simd_rhs_views_;
  size_t jit_batches_{0};
  size_t simd_batches_{0};
  size_t jit_threshold_rows_;
  size_t jit_early_promotion_rows_;
  size_t rows_seen_{0};
  size_t rows_selected_{0};
  // Surviving row indices of the current input batch; reused across batches
  // so the hot path stays allocation-free.
  std::vector<uint32_t> selection_vector_;
  SelectionVector simd_selection_vector_;
  // Per-conjunct compiled programs used when the whole predicate fails to
  // compile, evaluating batch-wise before falling back to AST per row.
  struct ConjunctPlan {
    std::optional<BytecodeProgram> program;
  };
  std::vector<ConjunctPlan> conjunct_plans_;
  // Second scratch buffer for the tiered selection-vector filtering.
  std::vector<uint32_t> scratch_indices_;
};
}  // namespace tinylamb

#endif  // TINYLAMB_SELECTION_HPP
