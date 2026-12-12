/**
 * Copyright 2023 KUMAZAKI Hiroki
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

#ifndef TINYLAMB_SELECTION_HPP
#define TINYLAMB_SELECTION_HPP

#include <cstdint>
#include <memory>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <vector>

#include "executor/detail/polar_adaptive_router.hpp"
#include "executor/selection_vector.hpp"
#include "executor_base.hpp"
#include "expression/bytecode.hpp"
#include "expression/expression.hpp"
#include "expression/jit.hpp"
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

  void AppendSelected(const DataChunk& input, DataChunk* destination);
  void AppendSelectedProjected(const DataChunk& input,
                               std::span<const size_t> projected_cols,
                               DataChunk* destination);
  size_t NextBatch(DataChunk* destination,
                   size_t max_rows = kDefaultVectorSize) override;

  void Dump(std::ostream& o, int indent) const override;
  void DumpHeader(std::ostream& o, int indent,
                  bool leading_indent = false) const;
  void RecordEvaluated(size_t seen, size_t selected) noexcept {
    rows_seen_ += seen;
    rows_selected_ += selected;
  }
  [[nodiscard]] size_t SkippedBatches() const { return skipped_batches_; }
  [[nodiscard]] size_t JitBatches() const { return jit_batches_; }
  [[nodiscard]] size_t SimdBatches() const { return simd_batches_; }

 private:
  void AppendSelectedImpl(const DataChunk& input,
                          std::span<const size_t> projected_cols,
                          bool use_projection, DataChunk* destination);
  Expression exp_;
  // Top-level conjuncts of `exp_`, kept so the row-wise fallback can apply
  // commutative WHERE semantics (executor/detail/scan_filter.hpp) when the
  // whole-predicate evaluators cannot run or raise mid-batch.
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
  // Per-conjunct compiled programs, populated only when the whole predicate
  // failed to compile (any non-lowerable conjunct: IN over functions, IS NOT
  // NULL, LIKE, ...).  Compiled conjuncts then evaluate batch-wise while the
  // rest fall back to the per-row AST path (see NextBatch).
  struct ConjunctPlan {
    std::optional<BytecodeProgram> program;
  };
  std::vector<ConjunctPlan> conjunct_plans_;
  // PVLDB 2024 POLAR adaptive routers for multi-conjunct evaluation order.
  std::optional<PolarAdaptiveRouter> polar_compiled_router_;
  std::optional<PolarAdaptiveRouter> polar_per_row_router_;
  std::vector<size_t> polar_compiled_indices_;
  std::vector<size_t> polar_uncompiled_indices_;
  std::vector<Expression> polar_ordered_exprs_;
  // Second scratch buffer for the tiered selection-vector filtering.
  std::vector<uint32_t> scratch_indices_;
};
}  // namespace tinylamb

#endif  // TINYLAMB_SELECTION_HPP
