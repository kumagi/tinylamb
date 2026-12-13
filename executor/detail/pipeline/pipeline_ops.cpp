/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "executor/detail/pipeline/pipeline_ops.hpp"

#include <algorithm>
#include <array>
#include <utility>

#include "common/platform/process.hpp"
#include "expression/constant_value.hpp"

namespace tinylamb {

StatusOr<bool> ChunkVectorSource::NextBatch(PipelineContext* /*ctx*/,
                                            DataChunk* out, size_t max_rows) {
  out->Reset();
  // A zero-row request produces no batch; false here means "no rows emitted
  // by this call", not that the input is exhausted. State is deliberately left
  // untouched so a later call with a positive limit still drains the remaining
  // chunks, matching the other pipeline sources' contract.
  if (max_rows == 0) {
    return false;
  }
  while (idx_ < chunks_.size() &&
         (chunks_[idx_].Empty() || row_in_chunk_ >= chunks_[idx_].Size())) {
    ++idx_;
    row_in_chunk_ = 0;
  }
  if (idx_ >= chunks_.size()) {
    chunks_.clear();
    return false;
  }
  DataChunk& cur = chunks_[idx_];
  if (row_in_chunk_ == 0 && cur.Size() <= max_rows) {
    *out = std::move(cur);
    ++idx_;
    if (idx_ >= chunks_.size()) {
      chunks_.clear();
    }
    return true;
  }
  const size_t end =
      row_in_chunk_ + std::min(cur.Size() - row_in_chunk_, max_rows);
  // Append column-wise from the source so ColumnVector metadata (collation,
  // unsigned flag, heterogeneous layout) is carried over through
  // ObserveSourceCollation; RowAt()+Append() would infer it from the row's
  // per-value tags only and lose a column-level collation.
  for (size_t r = row_in_chunk_; r < end; ++r) {
    out->AppendFrom(cur, r);
  }
  row_in_chunk_ = end;
  if (row_in_chunk_ >= cur.Size()) {
    cur.Reset();
    ++idx_;
    row_in_chunk_ = 0;
    if (idx_ >= chunks_.size()) {
      chunks_.clear();
    }
  }
  return true;
}

StatusOr<bool> SpillableStoreSource::NextBatch(PipelineContext* /*ctx*/,
                                               DataChunk* out,
                                               size_t max_rows) {
  out->Reset();
  if (!store_) {
    return StatusError(StatusCode::kRuntimeError,
                       "SpillableStoreSource has null store");
  }
  // As with ChunkVectorSource, a zero-row request is "no rows this call", not
  // end of input: do not consume or clear the store, so a later positive-limit
  // call can still read from where this one stopped.
  if (max_rows == 0) {
    return false;
  }
  while (active_row_ >= active_chunk_.Size()) {
    active_chunk_.Reset();
    active_row_ = 0;
    ASSIGN_OR_RETURN(bool, has, store_->NextChunk(&active_chunk_));
    if (!has) {
      return false;
    }
  }
  if (active_row_ == 0 && active_chunk_.Size() <= max_rows) {
    *out = std::move(active_chunk_);
    active_chunk_.Reset();
    return true;
  }
  const size_t end =
      active_row_ + std::min(active_chunk_.Size() - active_row_, max_rows);
  // Append column-wise from the source so ColumnVector metadata (collation,
  // unsigned flag, heterogeneous layout) is carried over through
  // ObserveSourceCollation; RowAt()+Append() would infer it from the row's
  // per-value tags only and lose a column-level collation.
  for (size_t r = active_row_; r < end; ++r) {
    out->AppendFrom(active_chunk_, r);
  }
  active_row_ = end;
  if (active_row_ >= active_chunk_.Size()) {
    active_chunk_.Reset();
    active_row_ = 0;
  }
  return true;
}

StatusOr<bool> RowVectorSource::NextBatch(PipelineContext* /*ctx*/,
                                          DataChunk* out, size_t max_rows) {
  out->Reset();
  if (max_rows == 0) {
    return false;
  }
  if (idx_ >= rows_.size()) {
    std::vector<Row>().swap(rows_);
    idx_ = 0;
    if (grant_cache_.has_value()) {
      grant_cache_->ReleaseAll();
      grant_cache_.reset();
    }
    guard_.reset();
    return false;
  }
  const size_t end = idx_ + std::min(rows_.size() - idx_, max_rows);
  out->Reserve(end - idx_);
  for (size_t i = idx_; i < end; ++i) {
    out->Append(std::move(rows_[i]));
  }
  idx_ = end;
  if (idx_ >= rows_.size()) {
    std::vector<Row>().swap(rows_);
    idx_ = 0;
    if (grant_cache_.has_value()) {
      grant_cache_->ReleaseAll();
      grant_cache_.reset();
    }
    guard_.reset();
  }
  return true;
}

FilterOp::FilterOp(Expression predicate, Schema input_schema)
    : predicate_(std::move(predicate)),
      input_schema_(std::move(input_schema)),
      selection_(
          std::make_unique<Selection>(predicate_, input_schema_, nullptr)) {
  if (predicate_ && predicate_->Type() == TypeTag::kConstantValue) {
    const Value& v = predicate_->AsConstantValue().GetValue();
    if (!v.IsNull() && v.Truthy()) {
      always_true_ = true;
    } else {
      always_false_ = true;
    }
  } else if (predicate_ && BytecodeEnabled()) {
    bytecode_ = BytecodeCompiler::Compile(predicate_, input_schema_,
                                          BytecodeCompiler::Context::kFilter);
  }
}

Status FilterOp::Process(PipelineContext* ctx, const DataChunk& input,
                         DataChunk* output, bool* exhausted) {
  bool passed_through = false;
  RETURN_IF_FAIL(
      ProcessPassThrough(ctx, input, output, exhausted, &passed_through));
  if (passed_through) {
    *output = input;
  }
  return Status::kSuccess;
}

Status FilterOp::ProcessPassThrough(PipelineContext* /*ctx*/,
                                    const DataChunk& input, DataChunk* output,
                                    bool* exhausted, bool* passed_through) {
  (void)exhausted;
  *passed_through = false;
  output->Reset();
  if (input.Empty()) {
    return Status::kSuccess;
  }
  const size_t n = input.Size();
  const bool matching_width =
      (input.ColumnCount() == input_schema_.ColumnCount());
  if (always_false_) {
    ++empty_batches_;
    if (selection_ != nullptr) {
      selection_->RecordEvaluated(n, 0);
    }
    return Status::kSuccess;
  }
  if (always_true_ && matching_width) {
    *passed_through = true;
    ++all_pass_batches_;
    if (selection_ != nullptr) {
      selection_->RecordEvaluated(n, n);
    }
    return Status::kSuccess;
  }
  if (bytecode_ && matching_width) {
    StatusOr<ColumnVector> batch = bytecode_->TryEvaluateBatch(input);
    if (batch.HasValue()) {
      const ColumnVector& column = batch.Value();
      selection_vector_.clear();
      selection_vector_.reserve(n);
      if (column.Type() == ValueType::kInt64 && !column.IsHeterogeneous() &&
          column.IntegerData().size() == n) {
        const int64_t* bits = column.IntegerData().data();
        if (column.NullBitmap().empty()) {
          for (size_t i = 0; i < n; ++i) {
            if (bits[i] != 0) {
              selection_vector_.push_back(static_cast<uint32_t>(i));
            }
          }
        } else {
          for (size_t i = 0; i < n; ++i) {
            if (!column.IsNull(i) && bits[i] != 0) {
              selection_vector_.push_back(static_cast<uint32_t>(i));
            }
          }
        }
      } else {
        for (size_t i = 0; i < n; ++i) {
          const Value v = column.ValueAt(i);
          if (!v.IsNull() && v.Truthy()) {
            selection_vector_.push_back(static_cast<uint32_t>(i));
          }
        }
      }
      if (selection_ != nullptr) {
        selection_->RecordEvaluated(n, selection_vector_.size());
      }
      if (selection_vector_.empty()) {
        ++empty_batches_;
        return Status::kSuccess;
      }
      if (selection_vector_.size() == n) {
        *passed_through = true;
        ++all_pass_batches_;
        return Status::kSuccess;
      }
      output->Reset(input_schema_, selection_vector_.size());
      for (size_t c = 0; c < output->ColumnCount() && c < input.ColumnCount();
           ++c) {
        if (input.ColumnAt(c).IsHeterogeneous()) {
          output->ColumnAt(c).SetAllowHeterogeneous(true);
        }
      }
      output->AppendGather(input, selection_vector_.data(),
                           selection_vector_.size());
      return Status::kSuccess;
    }
  }
  output->Reset(input_schema_, n);
  selection_->AppendSelected(input, output);
  if (selection_->GetStatus() != Status::kSuccess) {
    return selection_->GetStatus();
  }
  if (output->Empty()) {
    ++empty_batches_;
  } else if (output->Size() == n) {
    ++all_pass_batches_;
  }
  return Status::kSuccess;
}

void FilterOp::DumpExplain(std::ostream& out, int indent) const {
  if (selection_ != nullptr) {
    selection_->DumpHeader(out, indent, /*leading_indent=*/true);
    out << "\n";
  } else {
    out << std::string(static_cast<size_t>(std::max(0, indent)), ' ')
        << Describe() << "\n";
  }
}

ProjectOp::ProjectOp(std::vector<NamedExpression> expressions,
                     Schema input_schema)
    : expressions_(std::move(expressions)),
      input_schema_(std::move(input_schema)),
      projection_(
          std::make_unique<Projection>(expressions_, input_schema_, nullptr)) {}

Status ProjectOp::Process(PipelineContext* /*ctx*/, const DataChunk& input,
                          DataChunk* output, bool* exhausted) {
  (void)exhausted;
  output->Reset();
  if (input.Empty()) {
    return Status::kSuccess;
  }
  output->Reserve(input.Size());
  projection_->ProjectChunk(input, output);
  if (projection_->GetStatus() != Status::kSuccess) {
    return projection_->GetStatus();
  }
  return Status::kSuccess;
}

void ProjectOp::DumpExplain(std::ostream& out, int indent) const {
  if (projection_ != nullptr) {
    projection_->DumpHeader(out, indent, /*leading_indent=*/true);
    out << "\n";
  } else {
    out << std::string(static_cast<size_t>(std::max(0, indent)), ' ')
        << Describe() << "\n";
  }
}

FusedFilterProjectOp::FusedFilterProjectOp(
    Expression predicate, std::vector<NamedExpression> expressions,
    std::vector<size_t> projected_cols, Schema input_schema,
    Schema output_schema)
    : FusedFilterProjectOp(std::move(predicate), std::move(expressions),
                           std::move(projected_cols), std::move(input_schema),
                           Schema("", {}), std::move(output_schema),
                           /*evaluate_expressions=*/false) {}

FusedFilterProjectOp::FusedFilterProjectOp(
    Expression predicate, std::vector<NamedExpression> expressions,
    std::vector<size_t> needed_cols, Schema input_schema, Schema narrow_schema,
    Schema output_schema, bool evaluate_expressions)
    : predicate_(std::move(predicate)),
      expressions_(std::move(expressions)),
      projected_cols_(std::move(needed_cols)),
      input_schema_(std::move(input_schema)),
      narrow_schema_(std::move(narrow_schema)),
      output_schema_(std::move(output_schema)),
      evaluate_expressions_(evaluate_expressions),
      selection_(
          std::make_unique<Selection>(predicate_, input_schema_, nullptr)),
      projection_(std::make_unique<Projection>(
          expressions_, evaluate_expressions_ ? narrow_schema_ : input_schema_,
          nullptr)) {
  if (BytecodeEnabled() &&
      ::tinylamb::platform::GetEnv("TINYLAMB_DISABLE_STAGE_JIT") == nullptr &&
      !expressions_.empty()) {
    bool output_types_ok = true;
    if (output_schema_.ColumnCount() == expressions_.size()) {
      for (size_t i = 0; i < output_schema_.ColumnCount(); ++i) {
        const Column& col = output_schema_.GetColumn(i);
        if (col.Type() != ValueType::kInt64 || col.IsUnsigned()) {
          output_types_ok = false;
          break;
        }
      }
    } else if (output_schema_.ColumnCount() != 0) {
      output_types_ok = false;
    }
    if (output_types_ok) {
      std::vector<Expression> proj_exprs;
      proj_exprs.reserve(expressions_.size());
      bool all_nonnull = true;
      for (const NamedExpression& named : expressions_) {
        if (!named.expression) {
          all_nonnull = false;
          break;
        }
        proj_exprs.push_back(named.expression);
      }
      if (all_nonnull) {
        if (auto compiled = JitStageProgram::TryCompileFilterProject(
                predicate_, proj_exprs, input_schema_);
            compiled.has_value()) {
          stage_jit_ =
              std::make_shared<const JitStageProgram>(std::move(*compiled));
          if (output_schema_.ColumnCount() == expressions_.size()) {
            jit_output_schema_ = output_schema_;
          } else {
            std::vector<Column> cols;
            cols.reserve(expressions_.size());
            for (size_t i = 0; i < expressions_.size(); ++i) {
              std::string col_name = expressions_[i].name.empty()
                                         ? ("col_" + std::to_string(i))
                                         : expressions_[i].name;
              cols.emplace_back(std::move(col_name), ValueType::kInt64);
            }
            jit_output_schema_ = Schema("", std::move(cols));
          }
        }
      }
    }
  }
}

FusedFilterProjectOp::FusedFilterProjectOp(
    Expression predicate, std::vector<NamedExpression> expressions,
    std::vector<size_t> needed_cols, Schema input_schema, Schema narrow_schema,
    Schema output_schema, bool evaluate_expressions,
    std::shared_ptr<const JitStageProgram> shared_jit, Schema jit_output_schema)
    : predicate_(std::move(predicate)),
      expressions_(std::move(expressions)),
      projected_cols_(std::move(needed_cols)),
      input_schema_(std::move(input_schema)),
      narrow_schema_(std::move(narrow_schema)),
      output_schema_(std::move(output_schema)),
      evaluate_expressions_(evaluate_expressions),
      selection_(
          std::make_unique<Selection>(predicate_, input_schema_, nullptr)),
      projection_(std::make_unique<Projection>(
          expressions_, evaluate_expressions_ ? narrow_schema_ : input_schema_,
          nullptr)),
      stage_jit_(std::move(shared_jit)),
      jit_output_schema_(std::move(jit_output_schema)) {}

std::unique_ptr<PipelineOperator> FusedFilterProjectOp::CloneForWorker() const {
  return std::unique_ptr<FusedFilterProjectOp>(new FusedFilterProjectOp(
      predicate_, expressions_, projected_cols_, input_schema_, narrow_schema_,
      output_schema_, evaluate_expressions_, stage_jit_, jit_output_schema_));
}

bool FusedFilterProjectOp::TryProcessJit(const DataChunk& input,
                                         DataChunk* output) {
  if (stage_jit_ == nullptr ||
      input.ColumnCount() < input_schema_.ColumnCount()) {
    return false;
  }
  const size_t n = input.Size();
  const auto& refs = stage_jit_->ReferencedColumns();
  const size_t k = refs.size();
  const size_t m = stage_jit_->OutputCount();

  if (jit_in_nulls_.size() < k) {
    jit_in_nulls_.resize(k);
  }
  jit_col_inputs_.resize(k);
  for (size_t u = 0; u < k; ++u) {
    const uint16_t col_idx = refs[u];
    if (col_idx >= input.ColumnCount()) {
      return false;
    }
    const ColumnVector& cv = input.ColumnAt(col_idx);
    if (cv.Type() != ValueType::kInt64 || cv.IsUnsigned() ||
        cv.IsHeterogeneous() || cv.IntegerData().size() != n) {
      return false;
    }
    JitColumnInput ci{};
    ci.values = cv.IntegerData().data();
    ci.encoding = JitColumnEncoding::kFlat;
    if (!cv.NullBitmap().empty()) {
      jit_in_nulls_[u].resize(n);
      UnpackNullBitmapToBytes(cv.NullBitmap(), n, jit_in_nulls_[u].data());
      ci.nulls = jit_in_nulls_[u].data();
      ci.has_nulls = true;
    } else {
      ci.nulls = nullptr;
      ci.has_nulls = false;
    }
    jit_col_inputs_[u] = ci;
  }

  if (jit_out_values_.size() < m) {
    jit_out_values_.resize(m);
    jit_out_nulls_.resize(m);
  }
  jit_any_nulls_.assign(m, 0);
  jit_out_val_ptrs_.resize(m);
  jit_out_null_ptrs_.resize(m);
  for (size_t j = 0; j < m; ++j) {
    if (jit_out_values_[j].size() < n) {
      jit_out_values_[j].resize(n);
    }
    if (jit_out_nulls_[j].size() < n) {
      jit_out_nulls_[j].resize(n);
    }
    jit_out_val_ptrs_[j] = jit_out_values_[j].data();
    jit_out_null_ptrs_[j] = jit_out_nulls_[j].data();
  }

  bool has_valid_positions = false;
  for (size_t i = 0; i < n; ++i) {
    if (input.PositionAt(i).IsValid()) {
      has_valid_positions = true;
      break;
    }
  }
  if (has_valid_positions && jit_selected_indices_.size() < n) {
    jit_selected_indices_.resize(n);
  }

  size_t out_count = 0;
  if (!stage_jit_->ExecuteFilterProject(
          jit_col_inputs_, n, jit_out_val_ptrs_, jit_out_null_ptrs_, &out_count,
          jit_any_nulls_,
          has_valid_positions ? jit_selected_indices_.data() : nullptr)) {
    return false;
  }
  output->Reset(jit_output_schema_, out_count);
  if (out_count > 0) {
    for (size_t j = 0; j < m; ++j) {
      const uint8_t* nulls =
          jit_any_nulls_[j] != 0 ? jit_out_nulls_[j].data() : nullptr;
      output->ColumnAt(j).AppendIntBatch(
          ValueType::kInt64,
          /*is_unsigned=*/false, jit_out_values_[j].data(), nulls, out_count,
          output->MutableZoneMapAt(j));
    }
    output->CommitBatchAppend(out_count);
    if (has_valid_positions) {
      for (size_t i = 0; i < out_count; ++i) {
        output->SetPositionAt(i, input.PositionAt(jit_selected_indices_[i]));
      }
    }
  }
  ++jit_batches_;
  return true;
}

Status FusedFilterProjectOp::Process(PipelineContext* /*ctx*/,
                                     const DataChunk& input, DataChunk* output,
                                     bool* exhausted) {
  (void)exhausted;
  output->Reset();
  if (input.Empty()) {
    return Status::kSuccess;
  }
  if (stage_jit_ != nullptr && TryProcessJit(input, output)) {
    selection_->RecordEvaluated(input.Size(), output->Size());
    return Status::kSuccess;
  }
  output->Reset();
  if (!evaluate_expressions_) {
    output->Reset(output_schema_, input.Size());
    selection_->AppendSelectedProjected(input, projected_cols_, output);
    if (selection_->GetStatus() != Status::kSuccess) {
      return selection_->GetStatus();
    }
    return Status::kSuccess;
  }
  narrow_scratch_.Reset(narrow_schema_, input.Size());
  selection_->AppendSelectedProjected(input, projected_cols_, &narrow_scratch_);
  if (selection_->GetStatus() != Status::kSuccess) {
    return selection_->GetStatus();
  }
  if (narrow_scratch_.Empty()) {
    return Status::kSuccess;
  }
  projection_->ProjectChunk(narrow_scratch_, output);
  if (projection_->GetStatus() != Status::kSuccess) {
    return projection_->GetStatus();
  }
  return Status::kSuccess;
}

void FusedFilterProjectOp::DumpExplain(std::ostream& out, int indent) const {
  if (projection_ != nullptr) {
    projection_->DumpHeader(out, indent, /*leading_indent=*/true);
    out << "\n";
  }
  if (selection_ != nullptr) {
    selection_->DumpHeader(out, indent + 2, /*leading_indent=*/true);
    out << "\n";
  }
}

void RenameOp::DumpExplain(std::ostream& out, int indent) const {
  out << std::string(static_cast<size_t>(std::max(0, indent)), ' ')
      << "Rename: ";
  if (!physical_.empty()) {
    out << physical_ << " AS ";
  }
  out << relation_ << "\n";
}

Status LimitOp::Open(PipelineContext* /*ctx*/) {
  skipped_ = 0;
  emitted_ = 0;
  consumed_rows_ = 0;
  early_stop_ = false;
  return Status::kSuccess;
}

Status LimitOp::Process(PipelineContext* ctx, const DataChunk& input,
                        DataChunk* output, bool* exhausted) {
  bool passed_through = false;
  RETURN_IF_FAIL(
      ProcessPassThrough(ctx, input, output, exhausted, &passed_through));
  if (passed_through) {
    *output = input;
  }
  return Status::kSuccess;
}

Status LimitOp::ProcessPassThrough(PipelineContext* /*ctx*/,
                                   const DataChunk& input, DataChunk* output,
                                   bool* exhausted, bool* passed_through) {
  *passed_through = false;
  output->Reset();
  if (has_limit_ && emitted_ >= limit_) {
    early_stop_ = true;
    *exhausted = true;
    return Status::kSuccess;
  }
  const size_t in_rows = input.Size();
  size_t start = 0;
  if (skipped_ < offset_) {
    const size_t need_skip = offset_ - skipped_;
    if (in_rows <= need_skip) {
      skipped_ += in_rows;
      consumed_rows_ += in_rows;
      return Status::kSuccess;
    }
    start = need_skip;
    consumed_rows_ += need_skip;
    skipped_ = offset_;
  }
  size_t take = in_rows - start;
  if (has_limit_) {
    const size_t rem = limit_ - emitted_;
    if (take >= rem) {
      take = rem;
      early_stop_ = true;
      *exhausted = true;
    }
  }
  if (start == 0 && take == in_rows) {
    *passed_through = true;
  } else {
    for (size_t i = 0; i < take; ++i) {
      output->AppendFrom(input, start + i);
    }
  }
  consumed_rows_ += take;
  emitted_ += take;
  return Status::kSuccess;
}

std::string LimitOp::Describe() const {
  if (!has_limit_) {
    return "Offset count=" + std::to_string(offset_);
  }
  return "Limit count=" + std::to_string(limit_) +
         (offset_ > 0 ? " offset=" + std::to_string(offset_) : "");
}

void LimitOp::Explain(std::ostream& out, int indent) const {
  const std::string pad(static_cast<size_t>(std::max(0, indent)), ' ');
  const size_t lim = has_limit_ ? limit_ : 0;
  out << pad << "Limit: " << lim << " offset " << offset_
      << " (Limit count=" << lim << " offset=" << offset_ << ")\n";
}

void LimitOp::DumpExplain(std::ostream& out, int indent) const {
  Explain(out, indent);
  if (early_stop_) {
    const std::string pad(static_cast<size_t>(std::max(0, indent)), ' ');
    out << pad << "Limit early_stop=true consumed_rows=" << consumed_rows_
        << "\n";
  }
}

Status AdjacentDistinctOp::Open(PipelineContext* /*ctx*/) {
  have_prev_ = false;
  prev_ = Row();
  return Status::kSuccess;
}

Status AdjacentDistinctOp::Process(PipelineContext* /*ctx*/,
                                   const DataChunk& input, DataChunk* output,
                                   bool* /*exhausted*/) {
  output->Reset();
  output->Reserve(input.Size());
  for (size_t r = 0; r < input.Size(); ++r) {
    Row row = input.RowAt(r);
    if (!have_prev_ || !DistinctRowEqual{}(prev_, row)) {
      prev_ = row;
      have_prev_ = true;
      output->Append(std::move(row), input.PositionAt(r));
    }
  }
  return Status::kSuccess;
}

}  // namespace tinylamb
