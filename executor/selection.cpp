/** Copyright 2023 KUMAZAKI Hiroki. Licensed under Apache-2.0. */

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
  // Require matching named layout so slot-indexed zone maps remain valid.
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

bool ColumnHasNoNulls(const DataChunk& chunk, size_t col_idx) {
  const ZoneMap& zone = chunk.ZoneMapAt(col_idx);
  if (zone.Initialized()) {
    return zone.NullCount() == 0;
  }
  const ColumnVector& col = chunk.ColumnAt(col_idx);
  const auto& bitmap = col.NullBitmap();
  const size_t full = std::min(col.Size() / 64, bitmap.size());
  for (size_t w = 0; w < full; ++w) {
    if (bitmap[w] != 0) {
      return false;
    }
  }
  const size_t rem = col.Size() % 64;
  return rem == 0 || full >= bitmap.size() ||
         (bitmap[full] & ((uint64_t{1} << rem) - 1)) == 0;
}

bool TryPackBranchlessJitInputs(const DataChunk& input,
                                std::span<const uint16_t> ref_cols,
                                std::vector<std::vector<uint8_t>>& null_scratch,
                                std::vector<JitColumnInput>& col_inputs) {
  for (uint16_t col_idx : ref_cols) {
    const ColumnVector& col = input.ColumnAt(col_idx);
    if (col.Type() != ValueType::kInt64 || col.IsUnsigned() ||
        col.IsHeterogeneous()) {
      return false;
    }
  }
  const size_t n_rows = input.Size();
  col_inputs.resize(ref_cols.size());
  for (size_t u = 0; u < ref_cols.size(); ++u) {
    const uint16_t col_idx = ref_cols[u];
    const ColumnVector& col = input.ColumnAt(col_idx);
    const ZoneMap& zone = input.ZoneMapAt(col_idx);
    const bool has_nulls = !zone.Initialized() || zone.NullCount() > 0;
    const uint8_t* null_ptr = nullptr;
    if (has_nulls) {
      null_scratch[u].resize(n_rows);
      UnpackNullBitmapToBytes(col.NullBitmap(), n_rows, null_scratch[u].data());
      null_ptr = null_scratch[u].data();
    }
    const auto& zmin = zone.Minimum();
    const auto& zmax = zone.Maximum();
    const bool has_bounds = zone.Initialized() && zone.ValueCount() > 0 &&
                            zmin.has_value() && zmax.has_value() &&
                            zmin->type == ValueType::kInt64 &&
                            zmax->type == ValueType::kInt64 &&
                            !zmin->IsUnsigned() && !zmax->IsUnsigned();
    col_inputs[u] = {.values = col.IntegerData().data(),
                     .nulls = null_ptr,
                     .has_nulls = has_nulls,
                     .has_bounds = has_bounds,
                     .min_value = has_bounds ? zmin->value.int_value : 0,
                     .max_value = has_bounds ? zmax->value.int_value : 0};
  }
  return true;
}

double ElapsedNs(std::chrono::steady_clock::time_point t0) {
  return std::chrono::duration<double, std::nano>(
             std::chrono::steady_clock::now() - t0)
      .count();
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
      exp_->Type() == TypeTag::kBinaryExp &&
      IsComparison(exp_->AsBinaryExpression().Op())) {
    const BinaryExpression& binary = exp_->AsBinaryExpression();
    const Expression* left = &binary.Left();
    const Expression* right = &binary.Right();
    BinaryOperation operation = binary.Op();
    if ((*left)->Type() == TypeTag::kConstantValue &&
        (*right)->Type() == TypeTag::kColumnValue) {
      std::swap(left, right);
      operation = Flip(operation);
    }
    const int loff =
        (*left)->Type() == TypeTag::kColumnValue
            ? schema_.Offset((*left)->AsColumnValue().GetColumnName())
            : -1;
    if (loff >= 0) {
      const auto lidx = static_cast<size_t>(loff);
      const Column& lm = schema_.GetColumn(lidx);
      const ValueType ct = lm.Type();
      simd_filter_.column = lidx;
      simd_filter_.expected_type = ct;
      simd_filter_.operation = operation;
      if ((*right)->Type() == TypeTag::kConstantValue) {
        const Value& v = (*right)->AsConstantValue().GetValue();
        if (v.type == ct) {
          if ((ct == ValueType::kInt64 || ct == ValueType::kDate) &&
              !v.IsUnsigned() && !lm.IsUnsigned()) {
            simd_filter_.kind = SimdFilterKind::kInt64Const;
            simd_filter_.int_constant = v.value.int_value;
          } else if (ct == ValueType::kDouble) {
            simd_filter_.kind = SimdFilterKind::kDoubleConst;
            simd_filter_.double_constant = v.value.double_value;
          } else if (ct == ValueType::kVarChar && !v.IsInterval() &&
                     v.Collation() == 0 && !lm.IsInterval() &&
                     lm.GetCollation() == 0 &&
                     PlainStringComparable(v.value.varchar_value)) {
            simd_filter_.kind = SimdFilterKind::kStringConst;
            simd_filter_.string_constant = std::string(v.value.varchar_value);
          }
        }
      } else if ((*right)->Type() == TypeTag::kColumnValue) {
        const int roff =
            schema_.Offset((*right)->AsColumnValue().GetColumnName());
        if (roff >= 0 &&
            ct == schema_.GetColumn(static_cast<size_t>(roff)).Type()) {
          const auto ridx = static_cast<size_t>(roff);
          const Column& rm = schema_.GetColumn(ridx);
          simd_filter_.rhs_column = ridx;
          if ((ct == ValueType::kInt64 || ct == ValueType::kDate) &&
              !lm.IsUnsigned() && !rm.IsUnsigned()) {
            simd_filter_.kind = SimdFilterKind::kInt64ColCol;
          } else if (ct == ValueType::kDouble) {
            simd_filter_.kind = SimdFilterKind::kDoubleColCol;
          } else if (ct == ValueType::kVarChar && !lm.IsInterval() &&
                     !rm.IsInterval() && lm.GetCollation() == 0 &&
                     rm.GetCollation() == 0) {
            simd_filter_.kind = SimdFilterKind::kStringColCol;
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
  const bool enable_polar =
      PolarRouterEnabled() && conjuncts_.size() >= 2 &&
      conjuncts_.size() <= PolarAdaptiveRouter::kMaxPredicates;
  if (BytecodeEnabled() && conjuncts_.size() >= 2 &&
      (!bytecode_ || enable_polar)) {
    conjunct_plans_.reserve(conjuncts_.size());
    bool any_compiled = false;
    for (size_t c = 0; c < conjuncts_.size(); ++c) {
      ConjunctPlan plan;
      if (conjuncts_[c]) {
        plan.program = BytecodeCompiler::Compile(
            conjuncts_[c], schema_, BytecodeCompiler::Context::kFilter);
        any_compiled |= plan.program.has_value();
        (plan.program ? polar_compiled_indices_ : polar_uncompiled_indices_)
            .push_back(c);
      }
      conjunct_plans_.push_back(std::move(plan));
    }
    if (!any_compiled) {
      conjunct_plans_.clear();
      polar_compiled_indices_.clear();
    }
  }
  if (enable_polar) {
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
    const size_t n_dst =
        use_projection
            ? std::min(destination->ColumnCount(), projected_cols.size())
            : std::min(destination->ColumnCount(), input.ColumnCount());
    for (size_t dst_c = 0; dst_c < n_dst; ++dst_c) {
      const size_t src_c = use_projection ? projected_cols[dst_c] : dst_c;
      if (src_c < input.ColumnCount() &&
          input.ColumnAt(src_c).IsHeterogeneous()) {
        destination->ColumnAt(dst_c).SetAllowHeterogeneous(true);
      }
    }
    rows_selected_ += count;
    if (use_projection) {
      destination->AppendGatherProjected(input, indices, count, projected_cols);
    } else {
      destination->AppendGather(input, indices, count);
    }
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
    const auto int_ok = [&](const ColumnVector& c) {
      return c.Type() == simd_filter_.expected_type && !c.IsUnsigned() &&
             !c.IsHeterogeneous() && c.IntegerData().size() == c.Size();
    };
    const auto dbl_ok = [](const ColumnVector& c) {
      return c.Type() == ValueType::kDouble && !c.IsHeterogeneous() &&
             c.DoubleData().size() == c.Size();
    };
    const auto str_ok = [](const ColumnVector& c) {
      return c.Type() == ValueType::kVarChar && !c.IsHeterogeneous() &&
             c.ColumnCollation() == Collation::kNone &&
             !c.HasMixedCollation() && c.StringData().size() == c.Size();
    };
    const auto fill_views = [](const ColumnVector& c,
                               std::vector<std::string_view>* out) {
      const auto& s = c.StringData();
      out->assign(s.begin(), s.end());
    };
    ValidityBitmap mask;
    bool handled = false;
    const ColumnVector& lhs = input.ColumnAt(simd_filter_.column);
    const ColumnVector* rhs_clear = nullptr;
    const auto cmp_col = [&](const ColumnVector& r, auto ok_fn, auto cmp_fn) {
      handled = ok_fn(lhs) && ok_fn(r) && lhs.Size() == r.Size();
      if (handled) {
        cmp_fn(lhs, r, &mask);
        rhs_clear = &r;
      }
    };
    switch (simd_filter_.kind) {
      case SimdFilterKind::kInt64Const:
        handled = int_ok(lhs);
        if (handled) {
          SimdComparisonKernel::CompareInt64(lhs.IntegerData().data(),
                                             lhs.Size(), simd_filter_.operation,
                                             simd_filter_.int_constant, &mask);
        }
        break;
      case SimdFilterKind::kDoubleConst:
        handled = dbl_ok(lhs);
        if (handled) {
          SimdComparisonKernel::CompareDouble(
              lhs.DoubleData().data(), lhs.Size(), simd_filter_.operation,
              simd_filter_.double_constant, &mask);
        }
        break;
      case SimdFilterKind::kStringConst:
        handled = str_ok(lhs);
        if (handled) {
          fill_views(lhs, &simd_lhs_views_);
          SimdComparisonKernel::CompareString(
              simd_lhs_views_.data(), simd_lhs_views_.size(),
              simd_filter_.operation, simd_filter_.string_constant, &mask);
        }
        break;
      case SimdFilterKind::kInt64ColCol:
        cmp_col(input.ColumnAt(simd_filter_.rhs_column), int_ok,
                [&](const ColumnVector& a, const ColumnVector& b,
                    ValidityBitmap* m) {
                  SimdComparisonKernel::CompareInt64Vectors(
                      a.IntegerData().data(), b.IntegerData().data(), a.Size(),
                      simd_filter_.operation, m);
                });
        break;
      case SimdFilterKind::kDoubleColCol:
        cmp_col(input.ColumnAt(simd_filter_.rhs_column), dbl_ok,
                [&](const ColumnVector& a, const ColumnVector& b,
                    ValidityBitmap* m) {
                  SimdComparisonKernel::CompareDoubleVectors(
                      a.DoubleData().data(), b.DoubleData().data(), a.Size(),
                      simd_filter_.operation, m);
                });
        break;
      case SimdFilterKind::kStringColCol: {
        const ColumnVector& rhs = input.ColumnAt(simd_filter_.rhs_column);
        if (str_ok(lhs) && str_ok(rhs) && lhs.Size() == rhs.Size()) {
          fill_views(lhs, &simd_lhs_views_);
          fill_views(rhs, &simd_rhs_views_);
          const size_t n = simd_lhs_views_.size();
          bool special = false;
          for (size_t i = 0; i < n; ++i) {
            if (!lhs.IsNull(i) && !rhs.IsNull(i) &&
                !PlainStringComparable(simd_lhs_views_[i]) &&
                !PlainStringComparable(simd_rhs_views_[i])) {
              special = true;
              break;
            }
          }
          if (!special) {
            SimdComparisonKernel::CompareStringVectors(
                simd_lhs_views_.data(), simd_rhs_views_.data(), n,
                simd_filter_.operation, &mask);
            rhs_clear = &rhs;
            handled = true;
          }
        }
        break;
      }
      case SimdFilterKind::kNone:
        break;
    }
    if (handled) {
      clear_nulls(&mask, lhs);
      if (rhs_clear != nullptr) {
        clear_nulls(&mask, *rhs_clear);
      }
      ++simd_batches_;
      mask.ToSelectionVector(&simd_selection_vector_);
      if (!simd_selection_vector_.Empty()) {
        gather_matching(simd_selection_vector_.Data(),
                        simd_selection_vector_.Size());
      }
      return;
    }
  }
  if (bytecode_ && !jit_attempted_ &&
      (rows_seen_ >= jit_threshold_rows_ ||
       (rows_seen_ >= jit_early_promotion_rows_ &&
        input.Size() >= kDefaultVectorSize))) {
    jit_attempted_ = true;
    const auto& insns = bytecode_->Instructions();
    const bool col_first = insns.size() == 3 &&
                           insns[0].opcode == BytecodeOp::kLoadColumn &&
                           insns[1].opcode == BytecodeOp::kLoadConstant;
    const bool const_first = insns.size() == 3 &&
                             insns[0].opcode == BytecodeOp::kLoadConstant &&
                             insns[1].opcode == BytecodeOp::kLoadColumn;
    const size_t col_i = col_first ? 0 : 1, const_i = col_first ? 1 : 0;
    if ((col_first || const_first) &&
        insns[2].opcode == BytecodeOp::kBinaryInt64 &&
        insns[const_i].operand < bytecode_->Constants().size()) {
      const Value& cv = bytecode_->Constants()[insns[const_i].operand];
      if (cv.type == ValueType::kInt64 && !cv.IsUnsigned() &&
          insns[col_i].operand < schema_.ColumnCount() &&
          !schema_.GetColumn(insns[col_i].operand).IsUnsigned()) {
        jit_column_ = insns[col_i].operand;
        jit_constant_ = cv.value.int_value;
        jit_operation_ = const_first ? Flip(insns[2].binary) : insns[2].binary;
        jit_filter_ = JitInt64Kernels::CompileFilter(jit_operation_);
      }
    }
    jit_branchless_ = JitBranchlessProgram::Compile(*bytecode_, schema_);
    if (jit_branchless_) {
      jit_null_scratch_.resize(jit_branchless_->ReferencedColumns().size());
    }
  }
  auto emit_keep_bytes = [&](size_t n_rows) {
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
  };
  if (jit_filter_ && input.HasNamedLayout(schema_) &&
      input.ColumnAt(jit_column_).Type() == ValueType::kInt64 &&
      !input.ColumnAt(jit_column_).IsUnsigned() &&
      !input.ColumnAt(jit_column_).IsHeterogeneous() &&
      ColumnHasNoNulls(input, jit_column_)) {
    jit_keep_bytes_.resize(input.Size());
    jit_filter_->Filter(input.ColumnAt(jit_column_).IntegerData().data(),
                        jit_keep_bytes_.data(), jit_keep_bytes_.size(),
                        jit_constant_);
    emit_keep_bytes(jit_keep_bytes_.size());
    return;
  }
  const auto try_fused_bytecode = [&]() {
    if (!bytecode_) {
      return;
    }
    if (polar_compiled_router_.has_value()) {
      const size_t n_arms = polar_compiled_router_->NumArms();
      const uint64_t router_batches = polar_compiled_router_->TotalBatches();
      const size_t batch_idx = rows_seen_ / kDefaultVectorSize;
      if (router_batches < n_arms ||
          ((batch_idx & 7U) == 0 && batch_idx != 0 &&
           router_batches < n_arms + (batch_idx >> 3))) {
        return;
      }
    }
    if (StatusOr<ColumnVector> batch = bytecode_->TryEvaluateBatch(input);
        batch.HasValue()) {
      predicates.emplace(batch.MoveValue());
    }
  };
  if (jit_branchless_ && input.HasNamedLayout(schema_) &&
      TryPackBranchlessJitInputs(input, jit_branchless_->ReferencedColumns(),
                                 jit_null_scratch_, jit_col_inputs_)) {
    jit_keep_bytes_.resize(input.Size());
    if (jit_branchless_->Filter(jit_col_inputs_, input.Size(),
                                jit_keep_bytes_.data())) {
      emit_keep_bytes(input.Size());
      return;
    }
  } else {
    try_fused_bytecode();
  }
  auto eval_per_row = [&](const std::vector<Expression>& exprs, bool polar,
                          size_t arm, size_t in_rows, bool filter_existing) {
    const auto t0 = polar ? std::chrono::steady_clock::now()
                          : std::chrono::steady_clock::time_point{};
    auto* target = filter_existing ? &scratch_indices_ : &selection_vector_;
    target->clear();
    const size_t n = filter_existing ? selection_vector_.size() : input.Size();
    for (size_t k = 0; k < n; ++k) {
      const uint32_t idx =
          filter_existing ? selection_vector_[k] : static_cast<uint32_t>(k);
      StatusOr<bool> pass = relational_detail::EvaluateConjunctsTolerant(
          exprs, [&](const Expression& conjunct) {
            return conjunct->TryEvaluate(input.RowAt(idx), schema_);
          });
      if (!pass.HasValue()) {
        FailWith(pass.GetStatus());
        return false;
      }
      if (pass.Value()) {
        target->push_back(idx);
      }
    }
    if (polar) {
      polar_per_row_router_->RecordFeedback(arm, in_rows, ElapsedNs(t0));
      RecordPolarRouterActivation();
    }
    if (filter_existing) {
      selection_vector_.swap(scratch_indices_);
    }
    return true;
  };
  auto build_polar_row_exprs = [&](size_t arm) {
    polar_ordered_exprs_.clear();
    for (size_t local_idx : polar_per_row_router_->ArmOrder(arm)) {
      polar_ordered_exprs_.push_back(
          conjuncts_[polar_uncompiled_indices_[local_idx]]);
    }
  };
  auto filter_bool_col = [&](const ColumnVector& col,
                             std::vector<uint32_t>* out,
                             const std::vector<uint32_t>* candidates) {
    out->clear();
    const size_t n = candidates != nullptr ? candidates->size() : input.Size();
    const bool is_int = col.Type() == ValueType::kInt64;
    const auto* bits = is_int ? col.IntegerData().data() : nullptr;
    for (size_t k = 0; k < n; ++k) {
      const uint32_t idx =
          candidates != nullptr ? (*candidates)[k] : static_cast<uint32_t>(k);
      if (is_int) {
        if (!col.IsNull(idx) && bits[idx] != 0) {
          out->push_back(idx);
        }
      } else {
        const Value v = col.ValueAt(idx);
        if (!v.IsNull() && v.Truthy()) {
          out->push_back(idx);
        }
      }
    }
  };
  selection_vector_.clear();
  if (!predicates && !conjunct_plans_.empty()) {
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
      filter_bool_col(batch.Value(), &scratch_indices_, &selection_vector_);
      selection_vector_.swap(scratch_indices_);
    };
    if (polar_compiled_router_.has_value()) {
      const size_t arm = polar_compiled_router_->SelectArm();
      const auto& arm_order = polar_compiled_router_->ArmOrder(arm);
      std::array<size_t, PolarAdaptiveRouter::kMaxPredicates> order_buf{};
      const size_t order_len =
          std::min(arm_order.size(), PolarAdaptiveRouter::kMaxPredicates);
      std::copy_n(arm_order.begin(), order_len, order_buf.begin());
      const uint64_t rb = polar_compiled_router_->TotalBatches();
      const bool obs_all = (rb & 7U) == 0;
      const bool obs_lead = !obs_all && rb < order_len;
      const auto t0 = std::chrono::steady_clock::now();
      for (size_t oi = 0; oi < order_len && !selection_vector_.empty(); ++oi) {
        const size_t lidx = order_buf[oi];
        const bool rec = obs_all || (obs_lead && oi == 0);
        const size_t in_n = selection_vector_.size();
        const auto pt0 = rec ? std::chrono::steady_clock::now()
                             : std::chrono::steady_clock::time_point{};
        eval_compiled_conjunct(polar_compiled_indices_[lidx]);
        if (rec) {
          polar_compiled_router_->RecordPredicateObservation(
              lidx, in_n, selection_vector_.size(), ElapsedNs(pt0));
        }
      }
      polar_compiled_router_->RecordFeedback(arm, input.Size(), ElapsedNs(t0));
      RecordPolarRouterActivation();
      for (size_t c : polar_uncompiled_indices_) {
        per_row.push_back(c);
      }
    } else {
      for (size_t c = 0;
           c < conjunct_plans_.size() && !selection_vector_.empty(); ++c) {
        eval_compiled_conjunct(c);
      }
    }
    if (!per_row.empty() && !selection_vector_.empty()) {
      const bool use_polar = polar_per_row_router_.has_value() &&
                             !compiled_fallback_added &&
                             per_row.size() == polar_uncompiled_indices_.size();
      size_t row_arm = 0;
      if (use_polar) {
        row_arm = polar_per_row_router_->SelectArm();
        build_polar_row_exprs(row_arm);
      } else {
        polar_ordered_exprs_.clear();
        for (size_t c : per_row) {
          polar_ordered_exprs_.push_back(conjuncts_[c]);
        }
      }
      if (!eval_per_row(polar_ordered_exprs_, use_polar, row_arm,
                        selection_vector_.size(), true)) {
        return;
      }
    }
    if (!selection_vector_.empty()) {
      gather_matching(selection_vector_.data(), selection_vector_.size());
    }
    return;
  }
  if (predicates) {
    filter_bool_col(*predicates, &selection_vector_, nullptr);
  } else if (polar_per_row_router_.has_value()) {
    const size_t row_arm = polar_per_row_router_->SelectArm();
    build_polar_row_exprs(row_arm);
    if (!eval_per_row(polar_ordered_exprs_, true, row_arm, input.Size(),
                      false)) {
      return;
    }
  } else if (!eval_per_row(conjuncts_, false, 0, 0, false)) {
    return;
  }
  if (!selection_vector_.empty()) {
    gather_matching(selection_vector_.data(), selection_vector_.size());
  }
}

void Selection::DumpHeader(std::ostream& o, int indent,
                           bool leading_indent) const {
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
