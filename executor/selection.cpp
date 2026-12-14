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

#include "selection.hpp"

#include <algorithm>
#include <array>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <optional>
#include <ostream>
#include <string>
#include <utility>
#include <vector>

#include "common/constants.hpp"
#include "common/status_or.hpp"
#include "executor/data_chunk.hpp"
#include "executor/detail/scan_filter.hpp"
#include "executor/simd_comparison.hpp"
#include "executor_base.hpp"
#include "expression/binary_expression.hpp"
#include "expression/bytecode.hpp"
#include "expression/column_value.hpp"
#include "expression/constant_value.hpp"
#include "expression/expression.hpp"
#include "expression/jit.hpp"
#include "expression/rewrite.hpp"
#include "page/row_position.hpp"
#include "transaction/transaction.hpp"
#include "type/type.hpp"
#include "type/value.hpp"
#include "type/value_type.hpp"

namespace tinylamb {
namespace {

BinaryOperation Flip(BinaryOperation operation) {
  switch (operation) {
    case BinaryOperation::kLessThan:
      return BinaryOperation::kGreaterThan;
    case BinaryOperation::kLessThanEquals:
      return BinaryOperation::kGreaterThanEquals;
    case BinaryOperation::kGreaterThan:
      return BinaryOperation::kLessThan;
    case BinaryOperation::kGreaterThanEquals:
      return BinaryOperation::kLessThanEquals;
    default:
      return operation;
  }
}

bool BatchMayMatch(  // NOLINT(misc-no-recursion)
    const Expression& expression, const Schema& schema,
    const DataChunk& chunk) {
  if (!expression || expression->Type() != TypeTag::kBinaryExp) {
    return true;
  }
  const BinaryExpression& binary = expression->AsBinaryExpression();
  if (binary.Op() == BinaryOperation::kAnd) {
    return BatchMayMatch(binary.Left(), schema, chunk) &&
           BatchMayMatch(binary.Right(), schema, chunk);
  }
  if (binary.Op() == BinaryOperation::kOr) {
    return BatchMayMatch(binary.Left(), schema, chunk) ||
           BatchMayMatch(binary.Right(), schema, chunk);
  }
  if (!IsComparison(binary.Op())) {
    return true;
  }
  const Expression* column = &binary.Left();
  const Expression* constant = &binary.Right();
  BinaryOperation operation = binary.Op();
  if ((*column)->Type() == TypeTag::kConstantValue &&
      (*constant)->Type() == TypeTag::kColumnValue) {
    std::swap(column, constant);
    operation = Flip(operation);
  }
  if ((*column)->Type() != TypeTag::kColumnValue ||
      (*constant)->Type() != TypeTag::kConstantValue) {
    return true;
  }
  // Zone maps are indexed by the input chunk's physical slot, but `schema`
  // is only the Selection's declared input schema. If a projection below us
  // renamed or reordered columns (including swapping two same-typed columns),
  // `schema.Offset(name)` would name a slot that holds a different column in
  // `chunk`, and pruning on that zone map could discard rows that actually
  // match. Stay conservative unless this chunk explicitly carries the declared
  // column names and types in order.
  if (!chunk.HasNamedLayout(schema)) {
    return true;
  }
  const int offset = schema.Offset((*column)->AsColumnValue().GetColumnName());
  if (offset < 0) {
    return true;
  }
  const auto slot = static_cast<size_t>(offset);
  const ColumnVector& values = chunk.ColumnAt(slot);
  const Value& bound = (*constant)->AsConstantValue().GetValue();
  // A declared type match alone does not establish an ordering for mixed
  // values or guarantee that an INT64 slot actually carries signed values.
  if (values.IsHeterogeneous() || values.IsUnsigned() || bound.IsUnsigned() ||
      schema.GetColumn(slot).IsUnsigned()) {
    return true;
  }
  return chunk.ZoneMapAt(slot).MayMatch(operation, bound);
}

}  // namespace

Selection::Selection(Expression exp, Schema schema, Executor src,
                     size_t jit_threshold_rows)
    : exp_(std::move(exp)),
      conjuncts_(SplitConjuncts(exp_)),
      schema_(std::move(schema)),
      src_(std::move(src)),
      jit_threshold_rows_(jit_threshold_rows),
      jit_early_promotion_rows_(JitEarlyPromotionRows()) {
  if (BytecodeEnabled() && jit_threshold_rows_ > 0 &&
      jit_threshold_rows_ >= jit_early_promotion_rows_ && exp_ &&
      exp_->Type() == TypeTag::kBinaryExp) {
    const BinaryExpression& binary = exp_->AsBinaryExpression();
    if (IsComparison(binary.Op())) {
      const Expression* left = &binary.Left();
      const Expression* right = &binary.Right();
      BinaryOperation operation = binary.Op();
      if ((*left)->Type() == TypeTag::kConstantValue &&
          (*right)->Type() == TypeTag::kColumnValue) {
        std::swap(left, right);
        operation = Flip(operation);
      }
      if ((*left)->Type() == TypeTag::kColumnValue &&
          (*right)->Type() == TypeTag::kConstantValue) {
        const int offset =
            schema_.Offset((*left)->AsColumnValue().GetColumnName());
        const Value& value = (*right)->AsConstantValue().GetValue();
        if (offset >= 0) {
          const auto col_idx = static_cast<size_t>(offset);
          const Column& col_meta = schema_.GetColumn(col_idx);
          const ValueType col_type = col_meta.Type();
          if (value.type == col_type) {
            if ((col_type == ValueType::kInt64 ||
                 col_type == ValueType::kDate) &&
                !value.IsUnsigned() && !col_meta.IsUnsigned()) {
              simd_filter_ = SimdFilter{
                  .kind = SimdFilterKind::kInt64Const,
                  .column = col_idx,
                  .expected_type = col_type,
                  .operation = operation,
                  .int_constant = value.value.int_value,
                  .string_constant = {},
              };
            } else if (col_type == ValueType::kDouble) {
              simd_filter_ = SimdFilter{
                  .kind = SimdFilterKind::kDoubleConst,
                  .column = col_idx,
                  .expected_type = col_type,
                  .operation = operation,
                  .double_constant = value.value.double_value,
                  .string_constant = {},
              };
            } else if (col_type == ValueType::kVarChar && !value.IsInterval() &&
                       value.Collation() == 0 && !col_meta.IsInterval() &&
                       col_meta.GetCollation() == 0 &&
                       PlainStringComparable(value.value.varchar_value)) {
              simd_filter_ = SimdFilter{
                  .kind = SimdFilterKind::kStringConst,
                  .column = col_idx,
                  .expected_type = col_type,
                  .operation = operation,
                  .string_constant = std::string(value.value.varchar_value),
              };
            }
          }
        }
      } else if ((*left)->Type() == TypeTag::kColumnValue &&
                 (*right)->Type() == TypeTag::kColumnValue) {
        const int left_offset =
            schema_.Offset((*left)->AsColumnValue().GetColumnName());
        const int right_offset =
            schema_.Offset((*right)->AsColumnValue().GetColumnName());
        if (left_offset >= 0 && right_offset >= 0) {
          const auto lhs_idx = static_cast<size_t>(left_offset);
          const auto rhs_idx = static_cast<size_t>(right_offset);
          const Column& lhs_meta = schema_.GetColumn(lhs_idx);
          const Column& rhs_meta = schema_.GetColumn(rhs_idx);
          if (lhs_meta.Type() == rhs_meta.Type()) {
            const ValueType col_type = lhs_meta.Type();
            if ((col_type == ValueType::kInt64 ||
                 col_type == ValueType::kDate) &&
                !lhs_meta.IsUnsigned() && !rhs_meta.IsUnsigned()) {
              simd_filter_ = SimdFilter{
                  .kind = SimdFilterKind::kInt64ColCol,
                  .column = lhs_idx,
                  .rhs_column = rhs_idx,
                  .expected_type = col_type,
                  .operation = operation,
                  .string_constant = {},
              };
            } else if (col_type == ValueType::kDouble) {
              simd_filter_ = SimdFilter{
                  .kind = SimdFilterKind::kDoubleColCol,
                  .column = lhs_idx,
                  .rhs_column = rhs_idx,
                  .expected_type = col_type,
                  .operation = operation,
                  .string_constant = {},
              };
            } else if (col_type == ValueType::kVarChar &&
                       !lhs_meta.IsInterval() && !rhs_meta.IsInterval() &&
                       lhs_meta.GetCollation() == 0 &&
                       rhs_meta.GetCollation() == 0) {
              simd_filter_ = SimdFilter{
                  .kind = SimdFilterKind::kStringColCol,
                  .column = lhs_idx,
                  .rhs_column = rhs_idx,
                  .expected_type = col_type,
                  .operation = operation,
                  .string_constant = {},
              };
            }
          }
        }
      }
    }
  }
  // The JIT kernel below is derived from the compiled program, so disabling
  // bytecode also disables the filter JIT (differential-testing hook).
  bytecode_ = BytecodeEnabled()
                  ? BytecodeCompiler::Compile(
                        exp_, schema_, BytecodeCompiler::Context::kFilter)
                  : std::nullopt;
  // When the whole predicate cannot compile (a single IS NOT NULL / IN over
  // a function / LIKE conjunct is enough), compile the conjuncts that CAN be
  // lowered so NextBatch evaluates them batch-wise and pays the per-row AST
  // walk only for the conjuncts that need it and the rows that survive.
  const bool enable_polar_conjuncts =
      PolarRouterEnabled() && conjuncts_.size() >= 2 &&
      conjuncts_.size() <= PolarAdaptiveRouter::kMaxPredicates;
  if (BytecodeEnabled() && conjuncts_.size() >= 2 &&
      (!bytecode_ || enable_polar_conjuncts)) {
    conjunct_plans_.reserve(conjuncts_.size());
    bool any_compiled = false;
    for (size_t c = 0; c < conjuncts_.size(); ++c) {
      const Expression& conjunct = conjuncts_[c];
      ConjunctPlan plan;
      if (conjunct) {
        plan.program = BytecodeCompiler::Compile(
            conjunct, schema_, BytecodeCompiler::Context::kFilter);
        if (plan.program.has_value()) {
          any_compiled = true;
          polar_compiled_indices_.push_back(c);
        } else {
          polar_uncompiled_indices_.push_back(c);
        }
      }
      conjunct_plans_.push_back(std::move(plan));
    }
    if (!any_compiled) {
      conjunct_plans_.clear();
      polar_compiled_indices_.clear();
    }
  }
  if (enable_polar_conjuncts) {
    if (polar_compiled_indices_.size() >= 2 &&
        polar_compiled_indices_.size() <= PolarAdaptiveRouter::kMaxPredicates) {
      polar_compiled_router_.emplace(polar_compiled_indices_.size());
    }
    if (!bytecode_ && conjunct_plans_.empty()) {
      polar_uncompiled_indices_.clear();
      for (size_t c = 0; c < conjuncts_.size(); ++c) {
        polar_uncompiled_indices_.push_back(c);
      }
    }
    if (polar_uncompiled_indices_.size() >= 2 &&
        polar_uncompiled_indices_.size() <=
            PolarAdaptiveRouter::kMaxPredicates) {
      polar_per_row_router_.emplace(polar_uncompiled_indices_.size());
      polar_ordered_exprs_.reserve(polar_uncompiled_indices_.size());
    }
  }
}

size_t Selection::NextBatch(DataChunk* destination, size_t max_rows) {
  destination->Reset(schema_, max_rows);
  while (destination->Size() < max_rows) {
    if (const Status st = Transaction::CheckThreadStatementTimeout();
        st != Status::kSuccess) {
      destination->Reset();
      FailWith(st);
      return 0;
    }
    const size_t requested = max_rows - destination->Size();
    if (src_->NextBatch(&input_batch_, requested) == 0) {
      if (src_->GetStatus() != Status::kSuccess) {
        destination->Reset();
        FailWith(src_->GetStatus());
        return 0;
      }
      break;
    }
    AppendSelected(input_batch_, destination);
    if (GetStatus() != Status::kSuccess) {
      destination->Reset();
      return 0;
    }
  }
  return destination->Size();
}

void Selection::AppendSelected(const DataChunk& input, DataChunk* destination) {
  AppendSelectedImpl(input, {}, /*use_projection=*/false, destination);
}

void Selection::AppendSelectedProjected(const DataChunk& input,
                                        std::span<const size_t> projected_cols,
                                        DataChunk* destination) {
  AppendSelectedImpl(input, projected_cols, /*use_projection=*/true,
                     destination);
}

void Selection::AppendSelectedImpl(const DataChunk& input,
                                   std::span<const size_t> projected_cols,
                                   bool use_projection,
                                   DataChunk* destination) {
  auto gather_matching = [&](const uint32_t* indices, size_t count) {
    if (use_projection) {
      for (size_t dst_c = 0;
           dst_c < destination->ColumnCount() && dst_c < projected_cols.size();
           ++dst_c) {
        const size_t src_c = projected_cols[dst_c];
        if (src_c < input.ColumnCount() &&
            input.ColumnAt(src_c).IsHeterogeneous()) {
          destination->ColumnAt(dst_c).SetAllowHeterogeneous(true);
        }
      }
      rows_selected_ += count;
      destination->AppendGatherProjected(input, indices, count, projected_cols);
      return;
    }
    for (size_t c = 0;
         c < destination->ColumnCount() && c < input.ColumnCount(); ++c) {
      if (input.ColumnAt(c).IsHeterogeneous()) {
        destination->ColumnAt(c).SetAllowHeterogeneous(true);
      }
    }
    rows_selected_ += count;
    destination->AppendGather(input, indices, count);
  };
  if (!BatchMayMatch(exp_, schema_, input)) {
    ++skipped_batches_;
    return;
  }
  std::optional<ColumnVector> predicates;
  rows_seen_ += input.Size();
  if (simd_filter_.kind != SimdFilterKind::kNone &&
      input.HasNamedLayout(schema_)) {
    const auto clear_nulls = [](ValidityBitmap* mask, const ColumnVector& col) {
      const auto& null_words = col.NullBitmap();
      if (!null_words.empty()) {
        auto& mask_words = mask->Words();
        const size_t nwords = std::min(mask_words.size(), null_words.size());
        for (size_t w = 0; w < nwords; ++w) {
          mask_words[w] &= ~null_words[w];
        }
      }
    };
    ValidityBitmap mask;
    bool handled = false;
    switch (simd_filter_.kind) {
      case SimdFilterKind::kInt64Const: {
        const ColumnVector& col = input.ColumnAt(simd_filter_.column);
        if (col.Type() == simd_filter_.expected_type && !col.IsUnsigned() &&
            !col.IsHeterogeneous() && col.IntegerData().size() == col.Size()) {
          SimdComparisonKernel::CompareInt64(col.IntegerData().data(),
                                             col.Size(), simd_filter_.operation,
                                             simd_filter_.int_constant, &mask);
          clear_nulls(&mask, col);
          handled = true;
        }
        break;
      }
      case SimdFilterKind::kDoubleConst: {
        const ColumnVector& col = input.ColumnAt(simd_filter_.column);
        if (col.Type() == ValueType::kDouble && !col.IsHeterogeneous() &&
            col.DoubleData().size() == col.Size()) {
          SimdComparisonKernel::CompareDouble(
              col.DoubleData().data(), col.Size(), simd_filter_.operation,
              simd_filter_.double_constant, &mask);
          clear_nulls(&mask, col);
          handled = true;
        }
        break;
      }
      case SimdFilterKind::kStringConst: {
        const ColumnVector& col = input.ColumnAt(simd_filter_.column);
        if (col.Type() == ValueType::kVarChar && !col.IsHeterogeneous() &&
            col.ColumnCollation() == Collation::kNone &&
            !col.HasMixedCollation() && col.StringData().size() == col.Size()) {
          const auto& strings = col.StringData();
          simd_lhs_views_.resize(strings.size());
          for (size_t i = 0; i < strings.size(); ++i) {
            simd_lhs_views_[i] = strings[i];
          }
          SimdComparisonKernel::CompareString(
              simd_lhs_views_.data(), simd_lhs_views_.size(),
              simd_filter_.operation, simd_filter_.string_constant, &mask);
          clear_nulls(&mask, col);
          handled = true;
        }
        break;
      }
      case SimdFilterKind::kInt64ColCol: {
        const ColumnVector& lhs = input.ColumnAt(simd_filter_.column);
        const ColumnVector& rhs = input.ColumnAt(simd_filter_.rhs_column);
        if (lhs.Type() == simd_filter_.expected_type &&
            rhs.Type() == simd_filter_.expected_type && !lhs.IsUnsigned() &&
            !rhs.IsUnsigned() && !lhs.IsHeterogeneous() &&
            !rhs.IsHeterogeneous() && lhs.IntegerData().size() == lhs.Size() &&
            rhs.IntegerData().size() == rhs.Size() &&
            lhs.Size() == rhs.Size()) {
          SimdComparisonKernel::CompareInt64Vectors(
              lhs.IntegerData().data(), rhs.IntegerData().data(), lhs.Size(),
              simd_filter_.operation, &mask);
          clear_nulls(&mask, lhs);
          clear_nulls(&mask, rhs);
          handled = true;
        }
        break;
      }
      case SimdFilterKind::kDoubleColCol: {
        const ColumnVector& lhs = input.ColumnAt(simd_filter_.column);
        const ColumnVector& rhs = input.ColumnAt(simd_filter_.rhs_column);
        if (lhs.Type() == ValueType::kDouble &&
            rhs.Type() == ValueType::kDouble && !lhs.IsHeterogeneous() &&
            !rhs.IsHeterogeneous() && lhs.DoubleData().size() == lhs.Size() &&
            rhs.DoubleData().size() == rhs.Size() && lhs.Size() == rhs.Size()) {
          SimdComparisonKernel::CompareDoubleVectors(
              lhs.DoubleData().data(), rhs.DoubleData().data(), lhs.Size(),
              simd_filter_.operation, &mask);
          clear_nulls(&mask, lhs);
          clear_nulls(&mask, rhs);
          handled = true;
        }
        break;
      }
      case SimdFilterKind::kStringColCol: {
        const ColumnVector& lhs = input.ColumnAt(simd_filter_.column);
        const ColumnVector& rhs = input.ColumnAt(simd_filter_.rhs_column);
        if (lhs.Type() == ValueType::kVarChar &&
            rhs.Type() == ValueType::kVarChar && !lhs.IsHeterogeneous() &&
            !rhs.IsHeterogeneous() &&
            lhs.ColumnCollation() == Collation::kNone &&
            !lhs.HasMixedCollation() &&
            rhs.ColumnCollation() == Collation::kNone &&
            !rhs.HasMixedCollation() && lhs.StringData().size() == lhs.Size() &&
            rhs.StringData().size() == rhs.Size() && lhs.Size() == rhs.Size()) {
          const auto& l_strings = lhs.StringData();
          const auto& r_strings = rhs.StringData();
          const size_t n = l_strings.size();
          simd_lhs_views_.resize(n);
          simd_rhs_views_.resize(n);
          bool has_special_pair = false;
          for (size_t i = 0; i < n; ++i) {
            simd_lhs_views_[i] = l_strings[i];
            simd_rhs_views_[i] = r_strings[i];
            if (!lhs.IsNull(i) && !rhs.IsNull(i) &&
                !PlainStringComparable(simd_lhs_views_[i]) &&
                !PlainStringComparable(simd_rhs_views_[i])) {
              has_special_pair = true;
              break;
            }
          }
          if (!has_special_pair) {
            SimdComparisonKernel::CompareStringVectors(
                simd_lhs_views_.data(), simd_rhs_views_.data(), n,
                simd_filter_.operation, &mask);
            clear_nulls(&mask, lhs);
            clear_nulls(&mask, rhs);
            handled = true;
          }
        }
        break;
      }
      case SimdFilterKind::kNone:
        break;
    }
    if (handled) {
      ++simd_batches_;
      mask.ToSelectionVector(&simd_selection_vector_);
      if (!simd_selection_vector_.Empty()) {
        gather_matching(simd_selection_vector_.Data(),
                        simd_selection_vector_.Size());
      }
      return;
    }
  }
  // Early promotion OR-condition: once the scan has streamed enough full
  // batches, its estimated row count dwarfs the JIT break-even point
  // (docs/jit_profile.md), so compiling now pays off long before the
  // cumulative threshold would fire.  That cumulative threshold remains as
  // the fallback for short or fragmented scans.
  if (bytecode_ && !jit_attempted_ &&
      (rows_seen_ >= jit_threshold_rows_ ||
       (rows_seen_ >= jit_early_promotion_rows_ &&
        input.Size() >= kDefaultVectorSize))) {
    jit_attempted_ = true;
    const auto& instructions = bytecode_->Instructions();
    // The operand fields are only meaningful once the opcodes match;
    // reading them before validation would index the constant pool with
    // a garbage uint16_t.
    // The bytecode compiler emits operands left-to-right, so a literal on
    // the left ("5 < x") is LoadConstant->LoadColumn. Accept both orders
    // like the zone-map and SIMD gates above, flipping the operation.
    // A bare column/constant predicate compiles to a single kLoadColumn /
    // kLoadConstant instruction; guard the second read just like the
    // size()==3 guard below guards the third.
    const bool has_two_insns = instructions.size() >= 2;
    const bool column_first =
        has_two_insns && instructions[0].opcode == BytecodeOp::kLoadColumn &&
        instructions[1].opcode == BytecodeOp::kLoadConstant;
    const bool constant_first =
        has_two_insns && instructions[0].opcode == BytecodeOp::kLoadConstant &&
        instructions[1].opcode == BytecodeOp::kLoadColumn;
    const size_t column_insn = column_first ? 0 : 1;
    const size_t constant_insn = column_first ? 1 : 0;
    const bool simple_int_cmp =
        instructions.size() == 3 && (column_first || constant_first) &&
        instructions[2].opcode == BytecodeOp::kBinaryInt64 &&
        instructions[constant_insn].operand < bytecode_->Constants().size() &&
        bytecode_->Constants()[instructions[constant_insn].operand].type ==
            ValueType::kInt64;
    // The JIT kernel compares with signed integer semantics. Any unsigned
    // involvement (UINT64 column or constant) must stay on the
    // unsigned-aware bytecode path (cf. the aggregation SUM guard).
    const bool constant_unsigned =
        simple_int_cmp &&
        bytecode_->Constants()[instructions[constant_insn].operand]
            .IsUnsigned();
    const bool column_unsigned =
        simple_int_cmp &&
        instructions[column_insn].operand < schema_.ColumnCount() &&
        schema_.GetColumn(instructions[column_insn].operand).IsUnsigned();
    if (simple_int_cmp && !constant_unsigned && !column_unsigned) {
      jit_column_ = instructions[column_insn].operand;
      jit_constant_ =
          bytecode_->Constants()[instructions[constant_insn].operand]
              .value.int_value;
      jit_operation_ = constant_first ? Flip(instructions[2].binary)
                                      : instructions[2].binary;
      jit_filter_ = JitInt64Kernels::CompileFilter(jit_operation_);
    }
    // Lean proof: lean/TinylambOpt/BranchlessJitCodegen.lean
    //   (if_conversion_sound_and_complete, jit_3vl_lane_sound)
    jit_branchless_ = JitBranchlessProgram::Compile(*bytecode_, schema_);
    if (jit_branchless_) {
      jit_null_scratch_.resize(jit_branchless_->ReferencedColumns().size());
    }
  }
  // The JIT kernel compares with signed integer semantics over raw int64
  // storage.  Only fire when the runtime batch really carries a signed
  // INT64 layout: an unsigned column under a signed schema would compare
  // UINT64 > INT64_MAX keys wrong with ICmpSLT/SGT.  When the zone map is
  // uninitialized (e.g. a producer populated the column without updating
  // zone maps), verify zero NULLs directly from the column's null bitmap.
  const auto column_has_no_nulls = [](const DataChunk& chunk,
                                      size_t col_idx) -> bool {
    const ZoneMap& zone = chunk.ZoneMapAt(col_idx);
    if (zone.Initialized()) {
      return zone.NullCount() == 0;
    }
    const ColumnVector& col = chunk.ColumnAt(col_idx);
    const auto& bitmap = col.NullBitmap();
    const size_t full_words = std::min(col.Size() / 64, bitmap.size());
    for (size_t w = 0; w < full_words; ++w) {
      if (bitmap[w] != 0) {
        return false;
      }
    }
    const size_t rem = col.Size() % 64;
    return rem == 0 || full_words >= bitmap.size() ||
           (bitmap[full_words] & ((uint64_t{1} << rem) - 1)) == 0;
  };
  if (jit_filter_ && input.HasNamedLayout(schema_) &&
      input.ColumnAt(jit_column_).Type() == ValueType::kInt64 &&
      !input.ColumnAt(jit_column_).IsUnsigned() &&
      !input.ColumnAt(jit_column_).IsHeterogeneous() &&
      column_has_no_nulls(input, jit_column_)) {
    jit_keep_bytes_.resize(input.Size());
    jit_filter_->Filter(input.ColumnAt(jit_column_).IntegerData().data(),
                        jit_keep_bytes_.data(), jit_keep_bytes_.size(),
                        jit_constant_);
    selection_vector_.clear();
    for (size_t i = 0; i < jit_keep_bytes_.size(); ++i) {
      if (jit_keep_bytes_[i] != 0) {
        selection_vector_.push_back(static_cast<uint32_t>(i));
      }
    }
    ++jit_batches_;
    if (!selection_vector_.empty()) {
      gather_matching(selection_vector_.data(), selection_vector_.size());
    }
    return;
  }
  const auto try_fused_bytecode = [&]() {
    if (!bytecode_) {
      return;
    }
    if (polar_compiled_router_.has_value()) {
      // Explore every POLAR arm during cold-start and re-probe once every 8
      // chunks; run fused whole-expression bytecode on steady-state batches.
      const size_t n_arms = polar_compiled_router_->NumArms();
      const uint64_t router_batches = polar_compiled_router_->TotalBatches();
      const size_t batch_idx = rows_seen_ / kDefaultVectorSize;
      if (router_batches < n_arms) {
        return;
      }
      if ((batch_idx & 7U) == 0 && batch_idx != 0 &&
          router_batches < n_arms + (batch_idx >> 3)) {
        return;
      }
    }
    StatusOr<ColumnVector> batch = bytecode_->TryEvaluateBatch(input);
    if (batch.HasValue()) {
      predicates.emplace(batch.MoveValue());
    }
  };
  if (jit_branchless_ && input.HasNamedLayout(schema_)) {
    const auto& ref_cols = jit_branchless_->ReferencedColumns();
    bool layout_ok = true;
    for (uint16_t col_idx : ref_cols) {
      const ColumnVector& col = input.ColumnAt(col_idx);
      if (col.Type() != ValueType::kInt64 || col.IsUnsigned() ||
          col.IsHeterogeneous()) {
        layout_ok = false;
        break;
      }
    }
    if (layout_ok) {
      const size_t n_rows = input.Size();
      jit_col_inputs_.resize(ref_cols.size());
      for (size_t u = 0; u < ref_cols.size(); ++u) {
        const uint16_t col_idx = ref_cols[u];
        const ColumnVector& col = input.ColumnAt(col_idx);
        const ZoneMap& zone = input.ZoneMapAt(col_idx);
        const bool has_nulls = !zone.Initialized() || zone.NullCount() > 0;
        const uint8_t* null_ptr = nullptr;
        if (has_nulls) {
          jit_null_scratch_[u].resize(n_rows);
          UnpackNullBitmapToBytes(col.NullBitmap(), n_rows,
                                  jit_null_scratch_[u].data());
          null_ptr = jit_null_scratch_[u].data();
        }
        const bool has_bounds =
            zone.Initialized() && zone.ValueCount() > 0 &&
            zone.Minimum().has_value() && zone.Maximum().has_value() &&
            zone.Minimum()->type == ValueType::kInt64 &&
            zone.Maximum()->type == ValueType::kInt64 &&
            !zone.Minimum()->IsUnsigned() && !zone.Maximum()->IsUnsigned();
        jit_col_inputs_[u] = {
            .values = col.IntegerData().data(),
            .nulls = null_ptr,
            .has_nulls = has_nulls,
            .has_bounds = has_bounds,
            .min_value = has_bounds ? zone.Minimum()->value.int_value : 0,
            .max_value = has_bounds ? zone.Maximum()->value.int_value : 0};
      }
      jit_keep_bytes_.resize(n_rows);
      if (jit_branchless_->Filter(jit_col_inputs_, n_rows,
                                  jit_keep_bytes_.data())) {
        selection_vector_.clear();
        for (size_t i = 0; i < n_rows; ++i) {
          if (jit_keep_bytes_[i] != 0) {
            selection_vector_.push_back(static_cast<uint32_t>(i));
          }
        }
        ++jit_batches_;
        if (!selection_vector_.empty()) {
          gather_matching(selection_vector_.data(), selection_vector_.size());
        }
        return;
      }
      // When `Filter` returns false, at least one row raised an unguarded
      // arithmetic/domain error. Fall straight to the tolerant per-row
      // conjunct path below (skipping whole-expression `TryEvaluateBatch`,
      // which would fail on the same row anyway).
    } else {
      try_fused_bytecode();
    }
  } else {
    try_fused_bytecode();
    // A batch-level error does not decide any single row: the compiled
    // program is one left-to-right AND tree, but WHERE semantics are
    // commutative (a conjunct that cleanly rejects the row suppresses
    // sibling errors), so on failure the row loop below must evaluate
    // conjunct-wise instead of propagating the error.
  }
  selection_vector_.clear();
  if (!predicates && !conjunct_plans_.empty()) {
    // Two-tier conjunct evaluation: tier 1 batch-evaluates every compiled
    // conjunct (ordered adaptively by POLAR when >= 2 compiled conjuncts
    // exist) and drops rows where any of them is FALSE or NULL; tier 2 runs
    // the remaining conjuncts per row (also POLAR-ordered when >= 2) only on
    // the survivors.
    selection_vector_.reserve(input.Size());
    for (uint32_t i = 0; i < input.Size(); ++i) {
      selection_vector_.push_back(i);
    }
    std::vector<size_t> per_row;
    per_row.reserve(conjunct_plans_.size());
    bool compiled_fallback_added = false;
    auto eval_compiled_conjunct = [&](size_t c) {
      const std::optional<BytecodeProgram>& program =
          conjunct_plans_[c].program;
      if (!program) {
        per_row.push_back(c);
        return;
      }
      StatusOr<ColumnVector> batch = program->TryEvaluateBatch(input);
      if (!batch.HasValue()) {
        per_row.push_back(c);
        compiled_fallback_added = true;
        return;
      }
      const ColumnVector& column = batch.Value();
      scratch_indices_.clear();
      if (column.Type() == ValueType::kInt64) {
        const std::vector<int64_t>& bits = column.IntegerData();
        for (uint32_t idx : selection_vector_) {
          if (!column.IsNull(idx) && bits[idx] != 0) {
            scratch_indices_.push_back(idx);
          }
        }
      } else {
        for (uint32_t idx : selection_vector_) {
          const Value predicate_value = column.ValueAt(idx);
          if (!predicate_value.IsNull() && predicate_value.Truthy()) {
            scratch_indices_.push_back(idx);
          }
        }
      }
      selection_vector_.swap(scratch_indices_);
    };
    if (polar_compiled_router_.has_value()) {
      const size_t arm = polar_compiled_router_->SelectArm();
      // Copy the arm permutation before iterating: for m >= 4,
      // RecordPredicateObservation() refreshes arms_.back() via in-place
      // std::sort, which would mutate a const reference mid-loop and skip
      // conjuncts (PAPER-01).
      const auto& arm_order = polar_compiled_router_->ArmOrder(arm);
      std::array<size_t, PolarAdaptiveRouter::kMaxPredicates> order_buf{};
      const size_t order_len =
          std::min(arm_order.size(), PolarAdaptiveRouter::kMaxPredicates);
      std::copy_n(arm_order.begin(), order_len, order_buf.begin());
      const uint64_t router_batches = polar_compiled_router_->TotalBatches();
      const bool observe_all = (router_batches & 7U) == 0;
      const bool observe_lead = !observe_all && router_batches < order_len;
      const auto t0 = std::chrono::steady_clock::now();
      for (size_t oi = 0; oi < order_len; ++oi) {
        if (selection_vector_.empty()) {
          break;
        }
        const size_t local_idx = order_buf[oi];
        const bool record_pred = observe_all || (observe_lead && oi == 0);
        const size_t in_n = selection_vector_.size();
        const auto pt0 = record_pred ? std::chrono::steady_clock::now()
                                     : std::chrono::steady_clock::time_point{};
        eval_compiled_conjunct(polar_compiled_indices_[local_idx]);
        if (record_pred) {
          const double p_ns = std::chrono::duration<double, std::nano>(
                                  std::chrono::steady_clock::now() - pt0)
                                  .count();
          polar_compiled_router_->RecordPredicateObservation(
              local_idx, in_n, selection_vector_.size(), p_ns);
        }
      }
      const double elapsed_ns = std::chrono::duration<double, std::nano>(
                                    std::chrono::steady_clock::now() - t0)
                                    .count();
      polar_compiled_router_->RecordFeedback(arm, input.Size(), elapsed_ns);
      RecordPolarRouterActivation();
      for (size_t c : polar_uncompiled_indices_) {
        per_row.push_back(c);
      }
    } else {
      for (size_t c = 0; c < conjunct_plans_.size(); ++c) {
        if (selection_vector_.empty()) {
          break;
        }
        eval_compiled_conjunct(c);
      }
    }
    if (!per_row.empty() && !selection_vector_.empty()) {
      const bool use_polar_row =
          polar_per_row_router_.has_value() && !compiled_fallback_added &&
          per_row.size() == polar_uncompiled_indices_.size();
      size_t row_arm = 0;
      polar_ordered_exprs_.clear();
      if (use_polar_row) {
        row_arm = polar_per_row_router_->SelectArm();
        for (size_t local_idx : polar_per_row_router_->ArmOrder(row_arm)) {
          polar_ordered_exprs_.push_back(
              conjuncts_[polar_uncompiled_indices_[local_idx]]);
        }
      } else {
        for (size_t c : per_row) {
          polar_ordered_exprs_.push_back(conjuncts_[c]);
        }
      }
      const size_t survivors_in = selection_vector_.size();
      const auto t0 = use_polar_row ? std::chrono::steady_clock::now()
                                    : std::chrono::steady_clock::time_point{};
      scratch_indices_.clear();
      for (uint32_t idx : selection_vector_) {
        StatusOr<bool> pass = relational_detail::EvaluateConjunctsTolerant(
            polar_ordered_exprs_, [&](const Expression& conjunct) {
              return conjunct->TryEvaluate(input.RowAt(idx), schema_);
            });
        if (!pass.HasValue()) {
          FailWith(pass.GetStatus());
          return;
        }
        if (pass.Value()) {
          scratch_indices_.push_back(idx);
        }
      }
      if (use_polar_row) {
        const double elapsed_ns = std::chrono::duration<double, std::nano>(
                                      std::chrono::steady_clock::now() - t0)
                                      .count();
        polar_per_row_router_->RecordFeedback(row_arm, survivors_in,
                                              elapsed_ns);
        RecordPolarRouterActivation();
      }
      selection_vector_.swap(scratch_indices_);
    }
    if (!selection_vector_.empty()) {
      gather_matching(selection_vector_.data(), selection_vector_.size());
    }
    return;
  }
  if (predicates && predicates->Type() == ValueType::kInt64) {
    // Batch-evaluated predicates: read the boolean column straight from
    // typed storage instead of boxing one Value per row.
    const std::vector<int64_t>& bits = predicates->IntegerData();
    for (size_t i = 0; i < input.Size(); ++i) {
      if (!predicates->IsNull(i) && bits[i] != 0) {
        selection_vector_.push_back(static_cast<uint32_t>(i));
      }
    }
  } else if (predicates) {
    for (size_t i = 0; i < input.Size(); ++i) {
      const Value predicate = predicates->ValueAt(i);
      if (!predicate.IsNull() && predicate.Truthy()) {
        selection_vector_.push_back(static_cast<uint32_t>(i));
      }
    }
  } else if (polar_per_row_router_.has_value()) {
    const size_t row_arm = polar_per_row_router_->SelectArm();
    polar_ordered_exprs_.clear();
    for (size_t local_idx : polar_per_row_router_->ArmOrder(row_arm)) {
      polar_ordered_exprs_.push_back(
          conjuncts_[polar_uncompiled_indices_[local_idx]]);
    }
    const auto t0 = std::chrono::steady_clock::now();
    for (size_t i = 0; i < input.Size(); ++i) {
      StatusOr<bool> pass = relational_detail::EvaluateConjunctsTolerant(
          polar_ordered_exprs_, [&](const Expression& conjunct) {
            return conjunct->TryEvaluate(input.RowAt(i), schema_);
          });
      if (!pass.HasValue()) {
        FailWith(pass.GetStatus());
        return;
      }
      if (pass.Value()) {
        selection_vector_.push_back(static_cast<uint32_t>(i));
      }
    }
    const double elapsed_ns = std::chrono::duration<double, std::nano>(
                                  std::chrono::steady_clock::now() - t0)
                                  .count();
    polar_per_row_router_->RecordFeedback(row_arm, input.Size(), elapsed_ns);
    RecordPolarRouterActivation();
  } else {
    for (size_t i = 0; i < input.Size(); ++i) {
      StatusOr<bool> pass = relational_detail::EvaluateConjunctsTolerant(
          conjuncts_, [&](const Expression& conjunct) {
            return conjunct->TryEvaluate(input.RowAt(i), schema_);
          });
      if (!pass.HasValue()) {
        FailWith(pass.GetStatus());
        return;
      }
      if (pass.Value()) {
        selection_vector_.push_back(static_cast<uint32_t>(i));
      }
    }
  }
  // Gather-append the surviving rows in one bulk copy.
  if (!selection_vector_.empty()) {
    gather_matching(selection_vector_.data(), selection_vector_.size());
  }
}

void Selection::DumpHeader(std::ostream& o, int indent,
                           bool leading_indent) const {
  // A null expression is tolerated by the rest of the operator (conjuncts_
  // may be empty), so Dump must not dereference it unconditionally.
  std::string predicate = exp_ ? exp_->ToString() : "<no predicate>";
  if (exp_ && exp_->Type() == TypeTag::kBinaryExp) {
    const BinaryOperation op = exp_->AsBinaryExpression().Op();
    if (op == BinaryOperation::kIsDistinctFrom) {
      predicate = "NullSafeNotEqual";
    } else if (op == BinaryOperation::kIsNotDistinctFrom) {
      predicate = "NullSafeEqual";
    }
  }
  const std::string pad = Indent(static_cast<size_t>(std::max(0, indent)));
  if (leading_indent) {
    o << pad;
  }
  o << "Selection: " << predicate << " (zone-map skipped=" << skipped_batches_
    << ", jit batches=" << jit_batches_ << ")";
  // EXPLAIN (without ANALYZE) calls Dump before this operator has consumed
  // anything.  Runtime-only counters must not turn a logical plan's
  // `Filter` text into a false profile or break plan-shape assertions.
  if (rows_seen_ > 0) {
    o << "\n"
      << pad << "SelectionStats rows_evaluated=" << rows_seen_
      << " rows_selected=" << rows_selected_ << "\n"
      << pad << "ZoneMap blocks_skipped=" << skipped_batches_;
  }
}

void Selection::Dump(std::ostream& o, int indent) const {
  DumpHeader(o, indent, /*leading_indent=*/false);
  o << "\n" << Indent(static_cast<size_t>(indent) + 2);
  src_->Dump(o, indent + 2);
}

}  // namespace tinylamb
