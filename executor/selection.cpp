/** Copyright 2023 KUMAZAKI Hiroki. Licensed under Apache-2.0. */

#include "selection.hpp"

#include <algorithm>
#include <cassert>
#include <cstddef>
#include <cstdint>
#include <optional>
#include <ostream>
#include <string>
#include <utility>
#include <vector>

#include "common/constants.hpp"
#include "common/status_or.hpp"
#include "common/value_type.hpp"
#include "executor/detail/scan_filter.hpp"
#include "executor/simd_comparison.hpp"
#include "executor_base.hpp"
#include "expression/binary_expression.hpp"
#include "expression/bytecode.hpp"
#include "expression/column_value.hpp"
#include "expression/constant_value.hpp"
#include "expression/data_chunk.hpp"
#include "expression/expression.hpp"
#include "expression/in_expression.hpp"
#include "expression/jit.hpp"
#include "expression/rewrite.hpp"
#include "expression/unary_expression.hpp"
#include "page/row_position.hpp"
#include "transaction/transaction.hpp"
#include "type/type.hpp"
#include "type/value.hpp"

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
  if (!expression) {
    return true;
  }
  if (expression->Type() == TypeTag::kUnaryExp) {
    const auto& u = expression->AsUnaryExpression();
    if ((u.Op() == UnaryOperation::kIsNull ||
         u.Op() == UnaryOperation::kIsNotNull) &&
        u.Child() && u.Child()->Type() == TypeTag::kColumnValue &&
        chunk.HasNamedLayout(schema)) {
      const int offset =
          schema.Offset(u.Child()->AsColumnValue().GetColumnName());
      if (offset >= 0) {
        const ZoneMap& zm = chunk.ZoneMapAt(static_cast<size_t>(offset));
        if (zm.Initialized()) {
          if (u.Op() == UnaryOperation::kIsNull) {
            return zm.NullCount() > 0;
          }
          return zm.ValueCount() > 0;
        }
      }
    }
    return true;
  }
  if (expression->Type() == TypeTag::kInExp) {
    const auto& in_exp = expression->AsInExpression();
    if (!in_exp.child_ || in_exp.child_->Type() != TypeTag::kColumnValue ||
        !chunk.HasNamedLayout(schema)) {
      return true;
    }
    const int offset =
        schema.Offset(in_exp.child_->AsColumnValue().GetColumnName());
    if (offset < 0) {
      return true;
    }
    const auto slot = static_cast<size_t>(offset);
    const ColumnVector& values = chunk.ColumnAt(slot);
    if (values.IsHeterogeneous() || values.IsUnsigned() ||
        schema.GetColumn(slot).IsUnsigned()) {
      return true;
    }
    const ZoneMap& zm = chunk.ZoneMapAt(slot);
    for (const Expression& item : in_exp.List()) {
      if (!item || item->Type() != TypeTag::kConstantValue) {
        return true;
      }
      const Value& bound = item->AsConstantValue().GetValue();
      if (bound.IsNull() || bound.IsUnsigned()) {
        continue;
      }
      if (zm.MayMatch(BinaryOperation::kEquals, bound)) {
        return true;
      }
    }
    return false;
  }
  if (expression->Type() != TypeTag::kBinaryExp) {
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
  if (binary.Op() == BinaryOperation::kLike) {
    if (binary.Left()->Type() != TypeTag::kColumnValue ||
        binary.Right()->Type() != TypeTag::kConstantValue ||
        !chunk.HasNamedLayout(schema)) {
      return true;
    }
    const int offset =
        schema.Offset(binary.Left()->AsColumnValue().GetColumnName());
    if (offset < 0) {
      return true;
    }
    const auto slot = static_cast<size_t>(offset);
    const Column& col = schema.GetColumn(slot);
    const ColumnVector& values = chunk.ColumnAt(slot);
    const Value& pat = binary.Right()->AsConstantValue().GetValue();
    if (col.Type() != ValueType::kVarChar || col.GetCollation() != 0 ||
        col.IsInterval() || values.IsHeterogeneous() || pat.IsNull() ||
        pat.type != ValueType::kVarChar || pat.IsCaseInsensitive()) {
      return true;
    }
    const std::string_view sv = pat.value.varchar_value;
    const std::string_view raw = sv.substr(0, sv.find_first_of("%_\\"));
    if (raw.empty()) {
      return true;
    }
    for (const char ch : raw) {
      if (static_cast<unsigned char>(ch) >= 0x80) {
        return true;
      }
    }
    if (static_cast<unsigned char>(raw.back()) == 0x7f) {
      return true;
    }
    std::string lo(raw);
    std::string hi(raw);
    ++hi.back();
    const ZoneMap& zm = chunk.ZoneMapAt(slot);
    return zm.MayMatch(BinaryOperation::kGreaterThanEquals,
                       Value(std::move(lo))) &&
           zm.MayMatch(BinaryOperation::kLessThan, Value(std::move(hi)));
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

}  // namespace

Selection::Selection(Expression exp, Schema schema, Executor src,
                     size_t jit_threshold_rows)
    : exp_(std::move(exp)),
      conjuncts_(SplitConjuncts(exp_)),
      schema_(std::move(schema)),
      src_(std::move(src)),
      program_(exp_, schema_),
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
          if ((ct == ValueType::kInt64 || ct == ValueType::kDate ||
               ct == ValueType::kTime) &&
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
          if ((ct == ValueType::kInt64 || ct == ValueType::kDate ||
               ct == ValueType::kTime) &&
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
  if (!BytecodeEnabled() || !program_.Empty()) return;
  // When the whole predicate cannot compile (a single IS NOT NULL / IN over
  // a function / LIKE conjunct is enough), compile the conjuncts that CAN be
  // lowered so NextBatch evaluates them batch-wise and pays the per-row AST
  // walk only for the conjuncts that need it and the rows that survive.
  if (conjuncts_.size() >= 2) {
    conjunct_plans_.reserve(conjuncts_.size());
    bool any_compiled = false;
    for (const Expression& conjunct : conjuncts_) {
      conjunct_plans_.emplace_back(conjunct, schema_);
      any_compiled |= !conjunct_plans_.back().Empty();
    }
    if (!any_compiled) {
      conjunct_plans_.clear();
    }
  }
}

Selection::Selection(const Selection& prototype, Executor src)
    : exp_(prototype.exp_),
      conjuncts_(prototype.conjuncts_),
      schema_(prototype.schema_),
      src_(std::move(src)),
      program_(prototype.program_.CloneForWorker()),
      simd_filter_(prototype.simd_filter_),
      jit_threshold_rows_(prototype.jit_threshold_rows_),
      jit_early_promotion_rows_(prototype.jit_early_promotion_rows_) {
  conjunct_plans_.reserve(prototype.conjunct_plans_.size());
  for (const auto& plan : prototype.conjunct_plans_)
    conjunct_plans_.push_back(plan.CloneForWorker());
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
  auto rows = SelectRows(input);
  if (!rows.HasValue()) {
    FailWith(rows.GetStatus());
    return;
  }
  if (rows.Value().empty()) return;
  const size_t n_dst =
      std::min(destination->ColumnCount(),
               use_projection ? projected_cols.size() : input.ColumnCount());
  for (size_t dst_c = 0; dst_c < n_dst; ++dst_c) {
    const size_t src_c = use_projection ? projected_cols[dst_c] : dst_c;
    if (src_c < input.ColumnCount() &&
        input.ColumnAt(src_c).IsHeterogeneous()) {
      destination->ColumnAt(dst_c).SetAllowHeterogeneous(true);
    }
  }
  auto indices = rows.Value();
  if (use_projection)
    destination->AppendGatherProjected(input, indices.data(), indices.size(),
                                       projected_cols);
  else
    destination->AppendGather(input, indices.data(), indices.size());
}

Status Selection::SelectInPlace(DataChunk* input) {
  assert(!input->HasSelection());
  auto rows = SelectRows(*input);
  if (!rows.HasValue()) FailWith(rows.GetStatus());
  RETURN_IF_FAIL(GetStatus());
  if (rows.Value().size() != input->Size()) input->SetSelection(rows.Value());
  return Status::kSuccess;
}

StatusOr<std::span<const uint32_t>> Selection::SelectRows(
    const DataChunk& input) {
  if (input.Size() > UINT32_MAX) return Status::kInvalidArgument;
  if (!BatchMayMatch(exp_, schema_, input)) {
    ++skipped_batches_;
    return std::span<const uint32_t>{};
  }
  std::optional<ColumnVector> predicates;
  rows_seen_ += input.Size();
  if (!input.HasSelection() && simd_filter_.kind != SimdFilterKind::kNone &&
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
      rows_selected_ += simd_selection_vector_.Size();
      return std::span<const uint32_t>(simd_selection_vector_.Data(),
                                       simd_selection_vector_.Size());
    }
  }
  auto evaluate = [&](BatchExpression& program) {
    return program.Evaluate(input, schema_, jit_threshold_rows_,
                            jit_early_promotion_rows_, jit_batches_);
  };
  if (!program_.Empty()) {
    auto batch = evaluate(program_);
    if (batch.HasValue()) {
      predicates.emplace(batch.MoveValue());
    } else if (BatchExpression::MustAbort(batch.GetStatus())) {
      return batch.GetStatus();
    }
    // A false sibling can suppress an arithmetic error. Replay failed
    // batches with the tolerant row evaluator.
  }
  auto eval_per_row = [&](const std::vector<Expression>& exprs,
                          bool filter_existing) -> Status {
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
      if (!pass.HasValue()) return pass.GetStatus();
      if (pass.Value()) {
        target->push_back(idx);
      }
    }
    if (filter_existing) {
      selection_vector_.swap(scratch_indices_);
    }
    return Status::kSuccess;
  };
  auto filter_bool_col = [&](const ColumnVector& col,
                             std::vector<uint32_t>* out,
                             const std::vector<uint32_t>* candidates) {
    out->clear();
    const size_t n = candidates != nullptr ? candidates->size() : input.Size();
    const bool is_int = col.Type() == ValueType::kInt64 &&
                        !col.IsHeterogeneous() &&
                        col.IntegerData().size() == input.Size();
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
    std::vector<Expression> per_row;
    per_row.reserve(conjunct_plans_.size());
    for (size_t c = 0; c < conjunct_plans_.size() && !selection_vector_.empty();
         ++c) {
      auto& program = conjunct_plans_[c];
      if (program.Empty()) {
        per_row.push_back(conjuncts_[c]);
        continue;
      }
      auto batch = evaluate(program);
      if (!batch.HasValue()) {
        if (BatchExpression::MustAbort(batch.GetStatus())) {
          return batch.GetStatus();
        }
        per_row.push_back(conjuncts_[c]);
        continue;
      }
      filter_bool_col(batch.Value(), &scratch_indices_, &selection_vector_);
      selection_vector_.swap(scratch_indices_);
    }
    if (!per_row.empty() && !selection_vector_.empty())
      RETURN_IF_FAIL(eval_per_row(per_row, true));
  } else if (predicates) {
    filter_bool_col(*predicates, &selection_vector_, nullptr);
  } else {
    RETURN_IF_FAIL(eval_per_row(conjuncts_, false));
  }
  rows_selected_ += selection_vector_.size();
  return std::span<const uint32_t>(selection_vector_);
}

void Selection::DumpHeader(std::ostream& o, int indent,
                           bool leading_indent) const {
  DumpHeader(o, indent, leading_indent, exp_, rows_seen_, rows_selected_,
             skipped_batches_, jit_batches_);
}

void Selection::DumpHeader(std::ostream& o, int indent, bool leading_indent,
                           const Expression& expression, size_t seen,
                           size_t selected, size_t skipped,
                           size_t jit_batches) {
  std::string predicate =
      expression ? expression->ToString() : "<no predicate>";
  if (expression && expression->Type() == TypeTag::kBinaryExp) {
    const BinaryOperation op = expression->AsBinaryExpression().Op();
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
  o << "Selection: " << predicate << " (zone-map skipped=" << skipped
    << ", jit batches=" << jit_batches << ")";
  if (seen > 0) {
    o << "\n"
      << pad << "SelectionStats rows_evaluated=" << seen
      << " rows_selected=" << selected << "\n"
      << pad << "ZoneMap blocks_skipped=" << skipped;
  }
}

void Selection::Dump(std::ostream& o, int indent) const {
  DumpHeader(o, indent, /*leading_indent=*/false);
  o << "\n" << Indent(static_cast<size_t>(indent) + 2);
  src_->Dump(o, indent + 2);
}

}  // namespace tinylamb
