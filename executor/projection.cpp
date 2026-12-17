/** Copyright 2023 KUMAZAKI Hiroki. Licensed under Apache-2.0. */

#include "projection.hpp"

#include <algorithm>
#include <bit>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <numeric>
#include <optional>
#include <ostream>
#include <sstream>
#include <stdexcept>
#include <string>
#include <unordered_map>
#include <utility>
#include <vector>

#include "common/constants.hpp"
#include "common/encoder.hpp"
#include "common/status_or.hpp"
#include "common/value_type.hpp"
#include "executor/executor_base.hpp"
#include "expression/binary_expression.hpp"
#include "expression/bytecode.hpp"
#include "expression/case_expression.hpp"
#include "expression/column_value.hpp"
#include "expression/constant_value.hpp"
#include "expression/data_chunk.hpp"
#include "expression/expression.hpp"
#include "expression/jit.hpp"
#include "expression/named_expression.hpp"
#include "expression/rewrite.hpp"
#include "expression/unary_expression.hpp"
#include "page/row_position.hpp"
#include "transaction/transaction.hpp"
#include "type/row.hpp"
#include "type/type.hpp"
#include "type/value.hpp"

namespace tinylamb {
namespace {

bool IntConstant(const Expression& expression, int64_t* value) {
  if (!expression || expression->Type() != TypeTag::kConstantValue) {
    return false;
  }
  const Value constant = expression->AsConstantValue().GetValue();
  if (constant.type != ValueType::kInt64 || constant.IsUnsigned()) {
    return false;
  }
  *value = constant.value.int_value;
  return true;
}

bool Affine(  // NOLINT(misc-no-recursion)
    const Expression& expression, const Schema& schema, uint16_t* column,
    int64_t* multiplier, int64_t* addend) {
  if (!expression) {
    return false;
  }
  if (expression->Type() == TypeTag::kColumnValue) {
    const int offset =
        schema.Offset(expression->AsColumnValue().GetColumnName());
    if (offset < 0 ||
        schema.GetColumn(static_cast<size_t>(offset)).Type() !=
            ValueType::kInt64 ||
        schema.GetColumn(static_cast<size_t>(offset)).IsUnsigned()) {
      return false;
    }
    *column = static_cast<uint16_t>(offset);
    return true;
  }
  if (expression->Type() != TypeTag::kBinaryExp) {
    return false;
  }
  const auto& binary = expression->AsBinaryExpression();
  int64_t constant = 0;
  if (!IntConstant(binary.Right(), &constant)) {
    return false;
  }
  const bool bare_left = binary.Left()->Type() == TypeTag::kColumnValue;
  if (binary.Op() == BinaryOperation::kMultiply && bare_left &&
      Affine(binary.Left(), schema, column, multiplier, addend)) {
    *multiplier = constant;
    return true;
  }
  const bool mul_left =
      binary.Left()->Type() == TypeTag::kBinaryExp &&
      binary.Left()->AsBinaryExpression().Op() == BinaryOperation::kMultiply;
  if (binary.Op() == BinaryOperation::kAdd && (bare_left || mul_left) &&
      Affine(binary.Left(), schema, column, multiplier, addend)) {
    *addend = constant;
    return true;
  }
  return false;
}

bool TryEncodeCseSubtree(  // NOLINT(misc-no-recursion)
    const Expression& expression, const Schema& schema, Encoder* encoder) {
  if (!expression) {
    return false;
  }
  *encoder << static_cast<uint32_t>(expression->Type());
  switch (expression->Type()) {
    case TypeTag::kColumnValue: {
      const int offset =
          schema.Offset(expression->AsColumnValue().GetColumnName());
      if (offset < 0) {
        return false;
      }
      const Column& col = schema.GetColumn(static_cast<size_t>(offset));
      if (col.IsUnsigned() || col.IsInterval()) {
        return false;
      }
      *encoder << static_cast<uint64_t>(offset)
               << static_cast<uint8_t>(col.GetTextDomain());
      return true;
    }
    case TypeTag::kConstantValue: {
      const auto& constant = expression->AsConstantValue();
      const Value& val = constant.GetValue();
      if (val.IsUnsigned() || val.IsInterval() || val.Collation() != 0) {
        return false;
      }
      *encoder << val.IsNull() << static_cast<uint8_t>(val.type)
               << val.Collation()
               << static_cast<uint8_t>(constant.GetTextDomain());
      if (val.IsNull()) {
        return true;
      }
      switch (val.type) {
        case ValueType::kInt64:
        case ValueType::kDate:
          *encoder << val.value.int_value;
          return true;
        case ValueType::kDouble:
          *encoder << std::bit_cast<uint64_t>(val.value.double_value);
          return true;
        case ValueType::kVarChar:
          if (val.value.varchar_value.size() > 16384) {
            return false;
          }
          *encoder << val.value.varchar_value;
          return true;
        default:
          return false;
      }
    }
    case TypeTag::kBinaryExp: {
      const auto& binary = expression->AsBinaryExpression();
      *encoder << static_cast<uint32_t>(binary.Op());
      return TryEncodeCseSubtree(binary.Left(), schema, encoder) &&
             TryEncodeCseSubtree(binary.Right(), schema, encoder);
    }
    case TypeTag::kUnaryExp: {
      const auto& unary = expression->AsUnaryExpression();
      *encoder << static_cast<uint32_t>(unary.Op());
      return TryEncodeCseSubtree(unary.Child(), schema, encoder);
    }
    case TypeTag::kCaseExp: {
      const auto& cond = expression->AsCaseExpression();
      *encoder << cond.IsFromIf()
               << static_cast<uint64_t>(cond.when_clauses_.size());
      for (const auto& [c, t] : cond.when_clauses_) {
        if (!TryEncodeCseSubtree(c, schema, encoder) ||
            !TryEncodeCseSubtree(t, schema, encoder)) {
          return false;
        }
      }
      return TryEncodeCseSubtree(cond.else_clause_, schema, encoder);
    }
    default:
      return false;
  }
}

std::optional<std::string> BuildCseKey(const Expression& expression,
                                       const Schema& schema) {
  std::string key;
  key.reserve(64);
  Encoder encoder(key);
  if (!TryEncodeCseSubtree(expression, schema, &encoder) ||
      encoder.GetStatus() != Status::kSuccess) {
    return std::nullopt;
  }
  return key;
}

void CountCseCandidates(  // NOLINT(misc-no-recursion)
    const Expression& expression, const Schema& schema,
    std::unordered_map<std::string, size_t>* counts,
    std::unordered_map<std::string, Expression>* samples) {
  if (!expression) {
    return;
  }
  if (expression->Type() == TypeTag::kBinaryExp ||
      expression->Type() == TypeTag::kCaseExp) {
    if (const auto key = BuildCseKey(expression, schema); key.has_value()) {
      ++(*counts)[*key];
      samples->try_emplace(*key, expression);
    }
  }
  if (expression->Type() == TypeTag::kBinaryExp) {
    const auto& binary = expression->AsBinaryExpression();
    if (binary.Op() == BinaryOperation::kAnd ||
        binary.Op() == BinaryOperation::kOr) {
      CountCseCandidates(binary.Left(), schema, counts, samples);
      return;
    }
  } else if (expression->Type() != TypeTag::kUnaryExp) {
    return;
  }
  for (const Expression& child : ExpressionChildren(expression)) {
    CountCseCandidates(child, schema, counts, samples);
  }
}

size_t CountCaseNodes(  // NOLINT(misc-no-recursion)
    const Expression& expression) {
  if (!expression) {
    return 0;
  }
  size_t count = expression->Type() == TypeTag::kCaseExp ? 1 : 0;
  for (const Expression& child : ExpressionChildren(expression)) {
    count += CountCaseNodes(child);
  }
  return count;
}

Expression RewriteCse(  // NOLINT(misc-no-recursion)
    const Expression& expression, const Schema& schema,
    const std::unordered_map<std::string, std::string>& slots) {
  if (!expression) {
    return nullptr;
  }
  if (const auto key = BuildCseKey(expression, schema); key.has_value()) {
    if (const auto it = slots.find(*key); it != slots.end()) {
      return ColumnValueExp(ColumnName("", it->second));
    }
  }
  std::vector<Expression> children = ExpressionChildren(expression);
  bool changed = false;
  for (Expression& child : children) {
    Expression rewritten = RewriteCse(child, schema, slots);
    changed |= rewritten.get() != child.get();
    child = std::move(rewritten);
  }
  return changed ? WithExpressionChildren(expression, std::move(children))
                 : expression;
}

bool TryPackBranchlessInputs(const DataChunk& chunk,
                             std::span<const uint16_t> ref_cols,
                             std::vector<std::vector<uint8_t>>& null_scratch,
                             std::vector<JitColumnInput>& col_inputs,
                             bool* any_nulls) {
  for (uint16_t col_idx : ref_cols) {
    const ColumnVector& col = chunk.ColumnAt(col_idx);
    if (col.Type() != ValueType::kInt64 || col.IsUnsigned() ||
        col.IsHeterogeneous()) {
      return false;
    }
  }
  const size_t n_rows = chunk.Size();
  if (null_scratch.size() < ref_cols.size()) {
    null_scratch.resize(ref_cols.size());
  }
  col_inputs.resize(ref_cols.size());
  *any_nulls = false;
  for (size_t u = 0; u < ref_cols.size(); ++u) {
    const uint16_t col_idx = ref_cols[u];
    const ColumnVector& col = chunk.ColumnAt(col_idx);
    const ZoneMap& zone = chunk.ZoneMapAt(col_idx);
    const bool has_nulls = !zone.Initialized() || zone.NullCount() > 0;
    *any_nulls = *any_nulls || has_nulls;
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

}  // namespace

std::optional<Projection::Int64Affine> Projection::ResolveInt64Affine(
    const Expression& expression, const Schema& input_schema) {
  Int64Affine result;
  if (!expression || !Affine(expression, input_schema, &result.column,
                             &result.multiplier, &result.addend)) {
    return std::nullopt;
  }
  return result;
}

Projection::Projection(std::vector<NamedExpression> expressions,
                       Schema input_schema, Executor src,
                       size_t jit_threshold_rows)
    : expressions_(std::move(expressions)),
      input_schema_(std::move(input_schema)),
      src_(std::move(src)),
      jit_threshold_rows_(jit_threshold_rows),
      jit_early_promotion_rows_(JitEarlyPromotionRows()) {
  for (const NamedExpression& named : expressions_) {
    if (!named.expression ||
        named.expression->Type() != TypeTag::kColumnValue) {
      direct_columns_.clear();
      break;
    }
    const int slot =
        input_schema_.Offset(named.expression->AsColumnValue().GetColumnName());
    if (slot < 0) {
      direct_columns_.clear();
      break;
    }
    direct_columns_.push_back(static_cast<size_t>(slot));
  }
  std::unordered_map<std::string, size_t> counts;
  std::unordered_map<std::string, Expression> samples;
  for (const NamedExpression& expression : expressions_) {
    CountCseCandidates(expression.expression, input_schema_, &counts, &samples);
  }
  std::vector<std::string> keys;
  keys.reserve(counts.size());
  for (const auto& [key, count] : counts) {
    if (count >= 2 && BuildCseKey(samples.at(key), input_schema_).has_value()) {
      keys.push_back(key);
    }
  }
  std::ranges::sort(keys);
  std::unordered_map<std::string, std::string> slots;
  std::vector<Column> augmented_columns;
  augmented_columns.reserve(input_schema_.ColumnCount() + keys.size());
  for (size_t i = 0; i < input_schema_.ColumnCount(); ++i) {
    augmented_columns.push_back(input_schema_.GetColumn(i));
  }
  size_t next_slot_id = 0;
  for (const std::string& key : keys) {
    std::string slot;
    do {
      slot = "$cse" + std::to_string(next_slot_id++);
    } while (input_schema_.Offset(ColumnName("", slot)) >= 0);
    slots.emplace(key, slot);
    cse_names_.push_back(slot);
    cse_use_counts_.push_back(counts.at(key));
    cse_expressions_.push_back(samples.at(key));
    std::optional<BytecodeProgram> program =
        BytecodeEnabled()
            ? BytecodeCompiler::Compile(cse_expressions_.back(), input_schema_)
            : std::nullopt;
    if (!program) {
      cse_names_.pop_back();
      cse_use_counts_.pop_back();
      cse_expressions_.pop_back();
      slots.erase(key);
      continue;
    }
    augmented_columns.emplace_back(ColumnName("", slot), program->ResultType());
    cse_bytecodes_.push_back(std::move(program));
  }
  augmented_schema_ =
      Schema(input_schema_.Name(), std::move(augmented_columns));
  cse_input_batch_.Initialize(augmented_schema_);
  bytecodes_.reserve(expressions_.size());
  for (const NamedExpression& expression : expressions_) {
    const Expression rewritten =
        RewriteCse(expression.expression, input_schema_, slots);
    bytecodes_.push_back(BytecodeEnabled() ? BytecodeCompiler::Compile(
                                                 rewritten, augmented_schema_)
                                           : std::nullopt);
  }
  jit_states_.resize(expressions_.size());
  for (size_t index = 0; index < expressions_.size(); ++index) {
    JitProjectionState& state = jit_states_[index];
    state.eligible = BytecodeEnabled() &&
                     Affine(expressions_[index].expression, input_schema_,
                            &state.column, &state.multiplier, &state.addend);
    state.branchless_eligible =
        BytecodeEnabled() && bytecodes_[index].has_value() &&
        // Harness assumes success.
        // NOLINTNEXTLINE(bugprone-unchecked-optional-access)
        bytecodes_[index]->ResultType() == ValueType::kInt64;
  }
}

size_t Projection::NextBatch(DataChunk* destination, size_t max_rows) {
  destination->Reset();
  if (const Status st = Transaction::CheckThreadStatementTimeout();
      st != Status::kSuccess) {
    FailWith(st);
    return 0;
  }
  destination->Reserve(max_rows);
  if (src_->NextBatch(&input_batch_, max_rows) == 0) {
    if (src_->GetStatus() != Status::kSuccess) {
      FailWith(src_->GetStatus());
    }
    return 0;
  }
  return ProjectChunk(input_batch_, destination);
}

size_t Projection::ProjectChunk(const DataChunk& input,
                                DataChunk* destination) {
  if (!direct_columns_.empty() && input.HasLayout(input_schema_) &&
      input.Size() <= std::numeric_limits<uint32_t>::max()) {
    if (const Status status = Transaction::CheckThreadStatementTimeout();
        status != Status::kSuccess) {
      destination->Reset();
      FailWith(status);
      return 0;
    }
    direct_selection_.resize(input.Size());
    std::iota(direct_selection_.begin(), direct_selection_.end(), uint32_t{0});
    destination->AppendGatherProjected(input, direct_selection_.data(),
                                       direct_selection_.size(),
                                       direct_columns_);
    return destination->Size();
  }
  const DataChunk* expression_input = &input;
  if (!cse_bytecodes_.empty()) {
    std::vector<ColumnVector> cse_values;
    cse_values.reserve(cse_bytecodes_.size());
    for (const std::optional<BytecodeProgram>& program : cse_bytecodes_) {
      if (!program) {
        continue;
      }
      StatusOr<ColumnVector> batch = program->TryEvaluateBatch(input);
      if (!batch.HasValue()) {
        FailWith(batch.GetStatus());
        return 0;
      }
      cse_values.push_back(batch.MoveValue());
    }
    cse_input_batch_.Reset();
    std::vector<ColumnVector> combined;
    combined.reserve(input.ColumnCount() + cse_values.size());
    for (size_t i = 0; i < input.ColumnCount(); ++i) {
      if (input.HasSelection()) {
        ColumnVector col(input.ColumnAt(i).Type(), input.Size());
        col.AppendGatherFrom(input.ColumnAt(i), input.Selection().data(),
                             input.Size());
        combined.push_back(std::move(col));
      } else {
        combined.push_back(input.ColumnAt(i));
      }
    }
    for (ColumnVector& value : cse_values) {
      combined.push_back(std::move(value));
    }
    cse_input_batch_.AdoptColumns(std::move(combined), input.Size(), &input,
                                  /*populate_zone_maps=*/false);
    expression_input = &cse_input_batch_;
  }
  const Schema& active_schema =
      cse_bytecodes_.empty() ? input_schema_ : augmented_schema_;
  std::vector<std::optional<ColumnVector>> evaluated(expressions_.size());
  for (size_t index = 0; index < bytecodes_.size(); ++index) {
    JitProjectionState& jit = jit_states_[index];
    jit.rows_seen += expression_input->Size();
    if ((jit.eligible || jit.branchless_eligible) && !jit.attempted &&
        (jit.rows_seen >= jit_threshold_rows_ ||
         (jit.rows_seen >= jit_early_promotion_rows_ &&
          expression_input->Size() >= kDefaultVectorSize))) {
      jit.attempted = true;
      if (jit.eligible && cse_bytecodes_.empty()) {
        jit.kernel = JitInt64Kernels::CompileProjectionChecked();
        if (!jit.kernel) {
          jit.kernel = JitInt64Kernels::CompileProjection();
        }
      }
      // Lean proof: lean/TinylambOpt/BranchlessJitCodegen.lean
      //   (if_conversion_sound_and_complete,
      //   zonemap_interval_mul_4corners_sound)
      if (jit.branchless_eligible && bytecodes_[index].has_value()) {
        jit.branchless =
            JitBranchlessProgram::Compile(*bytecodes_[index], active_schema);
      }
    }
    bool any_col_nulls = false;
    if (jit.branchless && expression_input->HasLayout(active_schema) &&
        TryPackBranchlessInputs(
            *expression_input, jit.branchless->ReferencedColumns(),
            jit_null_scratch_, jit_col_inputs_, &any_col_nulls) &&
        (!jit.kernel.has_value() || any_col_nulls ||
         jit.branchless->ProveOverflowFree(jit_col_inputs_))) {
      const size_t n_rows = expression_input->Size();
      jit_out_values_.resize(n_rows);
      jit_out_nulls_.resize(n_rows);
      bool has_any_null = false;
      if (jit.branchless->Evaluate(jit_col_inputs_, n_rows,
                                   jit_out_values_.data(),
                                   jit_out_nulls_.data(), &has_any_null)) {
        ColumnVector& col = evaluated[index].emplace(ValueType::kInt64, n_rows);
        col.AppendIntBatch(ValueType::kInt64, false, jit_out_values_.data(),
                           has_any_null ? jit_out_nulls_.data() : nullptr,
                           n_rows);
        ++jit_batches_;
        continue;
      }
    }
    // The JIT kernel reads raw signed-int64 storage.  Fire only when the
    // runtime batch really has that layout (signed INT64, no NULLs);
    // otherwise fall through to the bytecode/AST paths below.  This mirrors
    // the aggregation SUM guard.  The kernel is only compiled when CSE is
    // empty, so the batch layout here matches input_schema_ (not the
    // CSE-augmented schema).
    if (jit.kernel && expression_input->HasLayout(input_schema_) &&
        expression_input->ColumnAt(jit.column).Type() == ValueType::kInt64 &&
        !expression_input->ColumnAt(jit.column).IsUnsigned() &&
        expression_input->ZoneMapAt(jit.column).Initialized() &&
        expression_input->ZoneMapAt(jit.column).NullCount() == 0) {
      jit_out_values_.resize(expression_input->Size());
      bool mul_overflow = false, add_overflow = false;
      try {
        jit.kernel->ProjectChecked(
            expression_input->ColumnAt(jit.column).IntegerData().data(),
            jit_out_values_.data(), jit_out_values_.size(), jit.multiplier,
            jit.addend, &mul_overflow, &add_overflow);
      } catch (const std::logic_error&) {
        const auto& inputs =
            expression_input->ColumnAt(jit.column).IntegerData();
        for (size_t r = 0; r < inputs.size() && !mul_overflow && !add_overflow;
             ++r) {
          int64_t prod = 0;
          mul_overflow =
              __builtin_mul_overflow(inputs[r], jit.multiplier, &prod);
          add_overflow =
              !mul_overflow &&
              __builtin_add_overflow(prod, jit.addend, &jit_out_values_[r]);
        }
      }
      if (mul_overflow || add_overflow) {
        FailWith(StatusError(StatusCode::kInvalidArgument,
                             mul_overflow ? "integer overflow on '*'"
                                          : "integer overflow on '+'"));
        return 0;
      }
      evaluated[index]
          .emplace(ValueType::kInt64, jit_out_values_.size())
          .AppendIntBatch(ValueType::kInt64, false, jit_out_values_.data(),
                          nullptr, jit_out_values_.size());
      ++jit_batches_;
    } else if (const auto& program = bytecodes_[index]) {
      StatusOr<ColumnVector> batch =
          program->TryEvaluateBatch(*expression_input);
      if (!batch.HasValue()) {
        FailWith(batch.GetStatus());
        return 0;
      }
      evaluated[index].emplace(batch.MoveValue());
    }
  }
  bool all_evaluated = true;
  for (const auto& col : evaluated) {
    if (!col) {
      all_evaluated = false;
      break;
    }
  }
  if (all_evaluated) {
    std::vector<ColumnVector> out_cols;
    out_cols.reserve(evaluated.size());
    for (auto& col : evaluated) {
      out_cols.push_back(std::move(*col));
    }
    destination->AdoptColumns(std::move(out_cols), expression_input->Size(),
                              &input, /*populate_zone_maps=*/true);
    return destination->Size();
  }
  for (size_t r = 0; r < expression_input->Size(); ++r) {
    if ((r & 1023U) == 0) {
      if (const Status st = Transaction::CheckThreadStatementTimeout();
          st != Status::kSuccess) {
        destination->Reset();
        FailWith(st);
        return 0;
      }
    }
    std::vector<Value> result;
    result.reserve(expressions_.size());
    std::optional<Row> row;
    auto abort_row = [&](const Status& st) -> size_t {
      destination->Reset();
      FailWith(st);
      return 0;
    };
    for (size_t i = 0; i < expressions_.size(); ++i) {
      if (evaluated[i]) {
        result.push_back(evaluated[i]->ValueAt(r));
        continue;
      }
      const Expression& expr = expressions_[i].expression;
      if (!expr) {
        return abort_row(StatusError(StatusCode::kInvalidArgument,
                                     "projection expression is null"));
      }
      if (expr->Type() == TypeTag::kColumnValue) {
        const int off =
            augmented_schema_.Offset(expr->AsColumnValue().GetColumnName());
        if (off >= 0) {
          result.push_back(
              expression_input->ColumnAt(static_cast<size_t>(off)).ValueAt(r));
          continue;
        }
      }
      if (!row) {
        row = expression_input->RowAt(r);
      }
      StatusOr<Value> val = expr->TryEvaluate(*row, augmented_schema_);
      if (!val.HasValue()) {
        return abort_row(val.GetStatus());
      }
      result.push_back(val.MoveValue());
    }
    destination->Append(Row(std::move(result)), input.PositionAt(r));
  }
  return destination->Size();
}

void Projection::DumpHeader(std::ostream& o, int indent,
                            bool leading_indent) const {
  std::unordered_map<std::string, size_t> dump_cse_counts;
  std::unordered_map<std::string, Expression> dump_cse_samples;
  size_t case_count = 0;
  for (const NamedExpression& expression : expressions_) {
    CountCseCandidates(expression.expression, input_schema_, &dump_cse_counts,
                       &dump_cse_samples);
    case_count += CountCaseNodes(expression.expression);
  }
  std::string repeated_key;
  for (const auto& [key, count] : dump_cse_counts) {
    if (count >= 2 && (repeated_key.empty() || key < repeated_key)) {
      repeated_key = key;
    }
  }
  const std::string pad = Indent(static_cast<size_t>(std::max(0, indent)));
  bool first_line = true;
  auto write_line = [&](const auto&... args) {
    if (!first_line || leading_indent) {
      o << pad;
    }
    first_line = false;
    (o << ... << args);
  };
  if (case_count >= 2) {
    write_line("ComputeScalar CASE uses=", case_count, "\n");
  } else if (!repeated_key.empty()) {
    const TypeTag type = dump_cse_samples.at(repeated_key)->Type();
    write_line(type == TypeTag::kCaseExp ? "ComputeScalar CASE uses="
                                         : "ComputeScalar slots=1 uses=",
               dump_cse_counts.at(repeated_key), "\n");
  }
  write_line("Projection: [");
  for (size_t i = 0; i < expressions_.size(); ++i) {
    if (0 < i) {
      o << ", ";
    }
    o << expressions_[i];
  }
  o << "]";
}

void Projection::Dump(std::ostream& o, int indent) const {
  std::ostringstream child_dump;
  src_->Dump(child_dump, indent + 2);
  DumpHeader(o, indent, /*leading_indent=*/false);
  o << "\n" << Indent(static_cast<size_t>(indent) + 2) << child_dump.str();
}

}  // namespace tinylamb
