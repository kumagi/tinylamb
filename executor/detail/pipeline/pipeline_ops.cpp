/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "executor/detail/pipeline/pipeline_ops.hpp"

#include <algorithm>
#include <array>
#include <bit>
#include <limits>
#include <utility>

#include "common/platform/process.hpp"
#include "database/transaction_context.hpp"
#include "executor/detail/polar_adaptive_router.hpp"
#include "expression/binary_expression.hpp"
#include "expression/constant_value.hpp"
#include "table/tlcs_file.hpp"
#include "transaction/transaction.hpp"
#include "type/collation.hpp"

namespace tinylamb {

namespace {

bool ChunkColumnCellEquals(const ColumnVector& col, size_t r1, size_t r2) {
  if (col.IsHeterogeneous()) {
    return EqualUnderCollation(col.ValueAt(r1), col.ValueAt(r2));
  }
  const bool n1 = col.IsNull(r1);
  const bool n2 = col.IsNull(r2);
  if (n1 != n2) {
    return false;
  }
  if (n1) {
    return true;
  }
  switch (col.Type()) {
    case ValueType::kInt64:
    case ValueType::kDate:
      return col.IntegerData()[r1] == col.IntegerData()[r2];
    case ValueType::kVarChar:
      if (col.HasMixedCollation() ||
          col.ColumnCollation() != Collation::kNone) {
        return EqualUnderCollation(col.ValueAt(r1), col.ValueAt(r2));
      }
      return col.StringData()[r1] == col.StringData()[r2];
    default:
      return EqualUnderCollation(col.ValueAt(r1), col.ValueAt(r2));
  }
}

bool AdjacentChunkRowsEqual(const DataChunk& chunk, size_t r1, size_t r2) {
  for (size_t c = 0; c < chunk.ColumnCount(); ++c) {
    if (!ChunkColumnCellEquals(chunk.ColumnAt(c), r1, r2)) {
      return false;
    }
  }
  return true;
}

bool RowEqualsChunkRow(const Row& prev, const DataChunk& chunk, size_t r) {
  if (prev.values_.size() != chunk.ColumnCount()) {
    return false;
  }
  for (size_t c = 0; c < chunk.ColumnCount(); ++c) {
    const ColumnVector& col = chunk.ColumnAt(c);
    const Value& pv = prev.values_[c];
    if (!col.IsHeterogeneous()) {
      const bool cn = col.IsNull(r);
      if (pv.IsNull() != cn) {
        return false;
      }
      if (cn) {
        continue;
      }
      if ((col.Type() == ValueType::kInt64 && pv.type == ValueType::kInt64 &&
           col.IsUnsigned() == pv.IsUnsigned()) ||
          (col.Type() == ValueType::kDate && pv.type == ValueType::kDate)) {
        if (col.IntegerData()[r] != pv.value.int_value) {
          return false;
        }
        continue;
      }
      if (col.Type() == ValueType::kVarChar && pv.type == ValueType::kVarChar &&
          !col.HasMixedCollation() &&
          col.ColumnCollation() == Collation::kNone && pv.Collation() == 0) {
        if (col.StringData()[r] != pv.value.varchar_value) {
          return false;
        }
        continue;
      }
    }
    if (!EqualUnderCollation(pv, col.ValueAt(r))) {
      return false;
    }
  }
  return true;
}

struct ScanBatchedRejectCounts {
  static constexpr size_t kInline = 8;
  std::array<uint64_t, kInline> inline_counts{};
  std::vector<uint64_t> extra_counts;

  void Add(size_t idx) {
    if (idx < kInline) {
      ++inline_counts[idx];
    } else {
      const size_t extra_idx = idx - kInline;
      if (extra_counts.size() <= extra_idx) {
        extra_counts.resize(extra_idx + 1, 0);
      }
      ++extra_counts[extra_idx];
    }
  }

  template <typename Entries>
  void Flush(const Entries& entries) {
    const size_t n = std::min(entries.size(), kInline);
    for (size_t i = 0; i < n; ++i) {
      if (inline_counts[i] != 0) {
        entries[i].group->RecordRejected(inline_counts[i]);
        inline_counts[i] = 0;
      }
    }
    for (size_t i = 0; i < extra_counts.size() && i + kInline < entries.size();
         ++i) {
      if (extra_counts[i] != 0) {
        entries[i + kInline].group->RecordRejected(extra_counts[i]);
        extra_counts[i] = 0;
      }
    }
  }
};

bool CanDecodeTypedParallelScan(
    const Schema& schema,
    const std::optional<std::vector<slot_t>>& projection) {
  const auto supported = [](const Column& column) {
    const ValueType type = column.Type();
    return !column.IsInterval() && !column.IsVector() &&
           column.GetCollation() == 0 &&
           (type == ValueType::kInt64 || type == ValueType::kDate ||
            type == ValueType::kDouble || type == ValueType::kVarChar ||
            type == ValueType::kBytes);
  };
  if (projection.has_value()) {
    if (projection->empty()) {
      return false;
    }
    std::optional<slot_t> previous;
    for (const slot_t slot : *projection) {
      if (slot >= schema.ColumnCount() ||
          (previous.has_value() && *previous >= slot) ||
          !supported(schema.GetColumn(slot))) {
        return false;
      }
      previous = slot;
    }
    return true;
  }
  for (size_t i = 0; i < schema.ColumnCount(); ++i) {
    if (!supported(schema.GetColumn(i))) {
      return false;
    }
  }
  return schema.ColumnCount() != 0;
}

template <typename T, typename OpFn>
void FilterSimpleIndices(size_t n, bool has_nulls, const ColumnVector& col,
                         const T* data, bool first_pred,
                         std::vector<uint32_t>* sel, OpFn&& cmp) {
  if (first_pred) {
    sel->reserve(n);
    if (!has_nulls) {
      for (size_t i = 0; i < n; ++i) {
        if (cmp(data[i])) {
          sel->push_back(static_cast<uint32_t>(i));
        }
      }
    } else {
      for (size_t i = 0; i < n; ++i) {
        if (!col.IsNull(i) && cmp(data[i])) {
          sel->push_back(static_cast<uint32_t>(i));
        }
      }
    }
    return;
  }
  size_t write = 0;
  if (!has_nulls) {
    for (const uint32_t r : *sel) {
      if (cmp(data[r])) {
        (*sel)[write++] = r;
      }
    }
  } else {
    for (const uint32_t r : *sel) {
      if (!col.IsNull(r) && cmp(data[r])) {
        (*sel)[write++] = r;
      }
    }
  }
  sel->resize(write);
}

bool TryFilterTypedChunkSimple(
    const DataChunk& chunk, const relational_detail::CompiledScanFilter& filter,
    std::vector<uint32_t>* out_sel) {
  if (!filter.residual.empty() || !filter.disjunctive_branches.empty() ||
      !filter.prefix_in.empty() || !filter.prebuilt_membership.empty() ||
      !filter.prebuilt_scalar_compare.empty() ||
      filter.compile_decided_reject || filter.simple.empty()) {
    return false;
  }
  const size_t n = chunk.Size();
  for (const auto& p : filter.simple) {
    if (p.column >= chunk.ColumnCount() || p.date_string_payload ||
        p.constant.IsNull()) {
      return false;
    }
    const ColumnVector& col = chunk.ColumnAt(p.column);
    if (col.IsHeterogeneous() || col.Size() != n) {
      return false;
    }
    const bool valid_op = p.op == BinaryOperation::kEquals ||
                          p.op == BinaryOperation::kNotEquals ||
                          p.op == BinaryOperation::kLessThan ||
                          p.op == BinaryOperation::kLessThanEquals ||
                          p.op == BinaryOperation::kGreaterThan ||
                          p.op == BinaryOperation::kGreaterThanEquals;
    if (!valid_op) {
      return false;
    }
    if (p.column_payload) {
      if (p.right_column >= chunk.ColumnCount()) {
        return false;
      }
      const ColumnVector& rcol = chunk.ColumnAt(p.right_column);
      const bool int_pair =
          (col.Type() == ValueType::kInt64 &&
           rcol.Type() == ValueType::kInt64 && !col.IsUnsigned() &&
           !rcol.IsUnsigned() && col.IntegerData().size() >= n &&
           rcol.IntegerData().size() >= n) ||
          (col.Type() == ValueType::kDate && rcol.Type() == ValueType::kDate &&
           col.IntegerData().size() >= n && rcol.IntegerData().size() >= n);
      if (rcol.IsHeterogeneous() || rcol.Size() != n || !int_pair) {
        return false;
      }
    } else if (p.int_payload) {
      const bool ok_int =
          ((col.Type() == ValueType::kInt64 && !col.IsUnsigned() &&
            p.constant.type == ValueType::kInt64 && !p.constant.IsUnsigned()) ||
           (col.Type() == ValueType::kDate &&
            p.constant.type == ValueType::kDate)) &&
          col.IntegerData().size() >= n;
      if (!ok_int) {
        return false;
      }
    } else if (p.double_payload) {
      if (col.Type() != ValueType::kDouble ||
          p.constant.type != ValueType::kDouble ||
          col.DoubleData().size() < n) {
        return false;
      }
    } else {
      return false;
    }
  }

  auto has_nulls = [](const ColumnVector& cv) noexcept {
    for (const uint64_t word : cv.NullBitmap()) {
      if (word != 0ULL) {
        return true;
      }
    }
    return false;
  };
  out_sel->clear();
  for (size_t pi = 0; pi < filter.simple.size(); ++pi) {
    const auto& p = filter.simple[pi];
    const ColumnVector& col = chunk.ColumnAt(p.column);
    const bool lnulls = has_nulls(col);
    const bool first = (pi == 0);
    if (p.column_payload) {
      const ColumnVector& rcol = chunk.ColumnAt(p.right_column);
      const bool rnulls = has_nulls(rcol);
      const int64_t* ld = col.IntegerData().data();
      const int64_t* rd = rcol.IntegerData().data();
      if (first) {
        out_sel->reserve(n);
        for (size_t r = 0; r < n; ++r) {
          if ((lnulls && col.IsNull(r)) || (rnulls && rcol.IsNull(r))) {
            continue;
          }
          if (relational_detail::ComparePositional(p.op, ld[r], rd[r])) {
            out_sel->push_back(static_cast<uint32_t>(r));
          }
        }
      } else {
        size_t write = 0;
        for (const uint32_t r : *out_sel) {
          if ((lnulls && col.IsNull(r)) || (rnulls && rcol.IsNull(r))) {
            continue;
          }
          if (relational_detail::ComparePositional(p.op, ld[r], rd[r])) {
            (*out_sel)[write++] = r;
          }
        }
        out_sel->resize(write);
      }
    } else if (p.int_payload) {
      const int64_t* ld = col.IntegerData().data();
      const int64_t rhs = p.int_constant;
      switch (p.op) {
        case BinaryOperation::kEquals:
          FilterSimpleIndices(n, lnulls, col, ld, first, out_sel,
                              [rhs](int64_t v) noexcept { return v == rhs; });
          break;
        case BinaryOperation::kNotEquals:
          FilterSimpleIndices(n, lnulls, col, ld, first, out_sel,
                              [rhs](int64_t v) noexcept { return v != rhs; });
          break;
        case BinaryOperation::kLessThan:
          FilterSimpleIndices(n, lnulls, col, ld, first, out_sel,
                              [rhs](int64_t v) noexcept { return v < rhs; });
          break;
        case BinaryOperation::kLessThanEquals:
          FilterSimpleIndices(n, lnulls, col, ld, first, out_sel,
                              [rhs](int64_t v) noexcept { return v <= rhs; });
          break;
        case BinaryOperation::kGreaterThan:
          FilterSimpleIndices(n, lnulls, col, ld, first, out_sel,
                              [rhs](int64_t v) noexcept { return v > rhs; });
          break;
        case BinaryOperation::kGreaterThanEquals:
          FilterSimpleIndices(n, lnulls, col, ld, first, out_sel,
                              [rhs](int64_t v) noexcept { return v >= rhs; });
          break;
        default:
          return false;
      }
    } else {
      const double* ld = col.DoubleData().data();
      const double rhs = p.double_constant;
      const BinaryOperation op = p.op;
      FilterSimpleIndices(
          n, lnulls, col, ld, first, out_sel, [op, rhs](double v) noexcept {
            return relational_detail::ComparePositional(op, v, rhs);
          });
    }
    if (out_sel->empty()) {
      return true;
    }
  }
  return true;
}

}  // namespace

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
    std::vector<DataChunk>().swap(chunks_);
    if (grant_cache_.has_value()) {
      grant_cache_->ReleaseAll();
      grant_cache_.reset();
    }
    guard_.reset();
    return false;
  }
  DataChunk& cur = chunks_[idx_];
  if (row_in_chunk_ == 0 && cur.Size() <= max_rows) {
    *out = std::move(cur);
    ++idx_;
    if (idx_ >= chunks_.size()) {
      std::vector<DataChunk>().swap(chunks_);
      if (grant_cache_.has_value()) {
        grant_cache_->ReleaseAll();
        grant_cache_.reset();
      }
      guard_.reset();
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
      std::vector<DataChunk>().swap(chunks_);
      if (grant_cache_.has_value()) {
        grant_cache_->ReleaseAll();
        grant_cache_.reset();
      }
      guard_.reset();
    }
  }
  return true;
}

Status ChunkVectorSource::OpenParallel(PipelineContext* /*ctx*/,
                                       size_t worker_count) {
  const size_t wcount = std::max<size_t>(1, worker_count);
  parallel_worker_count_ = wcount;
  finished_workers_.store(0, std::memory_order_relaxed);
  worker_cursors_.assign(wcount, WorkerCursor{});
  for (size_t w = 0; w < wcount; ++w) {
    worker_cursors_[w].next_chunk = idx_ + w;
  }
  return Status::kSuccess;
}

StatusOr<bool> ChunkVectorSource::NextBatchParallel(PipelineContext* /*ctx*/,
                                                    size_t worker_id,
                                                    DataChunk* out,
                                                    size_t max_rows) {
  out->Reset();
  if (max_rows == 0) {
    return false;
  }
  if (worker_id >= worker_cursors_.size()) {
    return StatusError(StatusCode::kInvalidArgument,
                       "ChunkVectorSource worker_id out of range");
  }
  WorkerCursor& wc = worker_cursors_[worker_id];
  while (true) {
    if (wc.chunk_idx < chunks_.size()) {
      DataChunk& cur = chunks_[wc.chunk_idx];
      if (wc.row_in_chunk < cur.Size()) {
        const size_t end =
            wc.row_in_chunk + std::min(cur.Size() - wc.row_in_chunk, max_rows);
        for (size_t r = wc.row_in_chunk; r < end; ++r) {
          out->AppendFrom(cur, r);
        }
        wc.row_in_chunk = end;
        if (wc.row_in_chunk >= cur.Size()) {
          cur.Reset();
          wc.chunk_idx = std::numeric_limits<size_t>::max();
          wc.row_in_chunk = 0;
        }
        return true;
      }
      cur.Reset();
      wc.chunk_idx = std::numeric_limits<size_t>::max();
      wc.row_in_chunk = 0;
    }
    const size_t c = wc.next_chunk;
    if (c >= chunks_.size()) {
      if (!wc.finished) {
        wc.finished = true;
        if (finished_workers_.fetch_add(1, std::memory_order_acq_rel) + 1 >=
            parallel_worker_count_) {
          std::vector<DataChunk>().swap(chunks_);
          if (grant_cache_.has_value()) {
            grant_cache_->ReleaseAll();
            grant_cache_.reset();
          }
          guard_.reset();
        }
      }
      return false;
    }
    wc.next_chunk = (chunks_.size() - c <= parallel_worker_count_)
                        ? chunks_.size()
                        : (c + parallel_worker_count_);
    DataChunk& cur = chunks_[c];
    if (cur.Empty()) {
      continue;
    }
    if (cur.Size() <= max_rows) {
      *out = std::move(cur);
      return true;
    }
    wc.chunk_idx = c;
    wc.row_in_chunk = 0;
  }
}

StatusOr<bool> SpillableStoreSource::NextBatch(PipelineContext* /*ctx*/,
                                               DataChunk* out,
                                               size_t max_rows) {
  out->Reset();
  if (eof_) {
    return false;
  }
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
  while (active_view_ == nullptr || active_row_ >= active_view_->Size()) {
    active_chunk_.Reset();
    active_view_ = nullptr;
    active_row_ = 0;
    ASSIGN_OR_RETURN(bool, has,
                     store_->NextChunkView(&active_view_, &active_chunk_));
    if (!has) {
      active_view_ = nullptr;
      active_chunk_.Reset();
      store_.reset();
      eof_ = true;
      return false;
    }
  }
  if (active_row_ == 0 && active_view_->Size() <= max_rows) {
    if (active_view_ == &active_chunk_) {
      *out = std::move(active_chunk_);
      active_chunk_.Reset();
    } else {
      *out = *active_view_;
    }
    active_view_ = nullptr;
    return true;
  }
  const size_t end =
      active_row_ + std::min(active_view_->Size() - active_row_, max_rows);
  // Append column-wise from the source so ColumnVector metadata (collation,
  // unsigned flag, heterogeneous layout) is carried over through
  // ObserveSourceCollation; RowAt()+Append() would infer it from the row's
  // per-value tags only and lose a column-level collation.
  for (size_t r = active_row_; r < end; ++r) {
    out->AppendFrom(*active_view_, r);
  }
  active_row_ = end;
  if (active_row_ >= active_view_->Size()) {
    if (active_view_ == &active_chunk_) {
      active_chunk_.Reset();
    }
    active_view_ = nullptr;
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

Status RowVectorSource::OpenParallel(PipelineContext* /*ctx*/,
                                     size_t worker_count) {
  const size_t wcount = std::max<size_t>(1, worker_count);
  parallel_worker_count_ = wcount;
  finished_workers_.store(0, std::memory_order_relaxed);
  const size_t total = rows_.size();
  const size_t start_idx = std::min(idx_, total);
  const size_t rem = total - start_idx;
  worker_cursors_.assign(wcount, WorkerCursor{});
  for (size_t w = 0; w < wcount; ++w) {
    worker_cursors_[w] = WorkerCursor{
        .next_row = start_idx + (rem * w) / wcount,
        .end_row = start_idx + (rem * (w + 1)) / wcount,
    };
  }
  return Status::kSuccess;
}

StatusOr<bool> RowVectorSource::NextBatchParallel(PipelineContext* /*ctx*/,
                                                  size_t worker_id,
                                                  DataChunk* out,
                                                  size_t max_rows) {
  out->Reset();
  if (max_rows == 0) {
    return false;
  }
  if (worker_id >= worker_cursors_.size()) {
    return StatusError(StatusCode::kInvalidArgument,
                       "RowVectorSource worker_id out of range");
  }
  WorkerCursor& wc = worker_cursors_[worker_id];
  if (wc.next_row >= wc.end_row) {
    if (!wc.finished) {
      wc.finished = true;
      if (finished_workers_.fetch_add(1, std::memory_order_acq_rel) + 1 >=
          parallel_worker_count_) {
        std::vector<Row>().swap(rows_);
        idx_ = 0;
        if (grant_cache_.has_value()) {
          grant_cache_->ReleaseAll();
          grant_cache_.reset();
        }
        guard_.reset();
      }
    }
    return false;
  }
  const size_t end = std::min(wc.end_row, wc.next_row + max_rows);
  out->Reserve(end - wc.next_row);
  for (size_t i = wc.next_row; i < end; ++i) {
    out->Append(std::move(rows_[i]));
  }
  wc.next_row = end;
  return true;
}

// --- ParallelTableScanSource (`PIPE-02`) ---

ParallelTableScanSource::ParallelTableScanSource(
    const Table* table, Schema output_schema,
    std::optional<std::vector<slot_t>> projection,
    std::vector<IntegerPeekCompare> peek_compares, size_t pages_per_morsel,
    bool explain_as_parallel, std::optional<uint64_t> estimated_rows,
    std::string label)
    : table_(table),
      output_schema_(std::move(output_schema)),
      projection_(std::move(projection)),
      peek_compares_(std::move(peek_compares)),
      base_peek_compare_count_(peek_compares_.size()),
      pages_per_morsel_(std::max<size_t>(1, pages_per_morsel)),
      explain_as_parallel_(explain_as_parallel),
      typed_decode_ok_(
          table_ != nullptr &&
          CanDecodeTypedParallelScan(table_->GetSchema(), projection_)),
      estimated_rows_(estimated_rows),
      label_(std::move(label)) {}

bool ParallelTableScanSource::AttachRuntimeFilter(
    const std::shared_ptr<const RuntimeFilterGroup>& group, slot_t column,
    ValueType type) {
  if (opened_ || table_ == nullptr || group == nullptr || group->empty()) {
    return false;
  }
  const size_t output_cols = OutputColumnCount();
  if (column >= output_cols) {
    return false;
  }
  const slot_t table_column = TableColumnSlot(column);
  const Schema& schema = table_->GetSchema();
  if (table_column >= schema.ColumnCount()) {
    return false;
  }
  const ValueType declared = schema.GetColumn(table_column).Type();
  if (declared == ValueType::kVarChar) {
    if (!group->HasStringFilter() && !group->RejectsAll()) {
      return false;
    }
    if (type != ValueType::kNull && type != ValueType::kVarChar) {
      return false;
    }
    constexpr size_t kMaxVarcharRuntimeFilters = 7;
    if (varchar_runtime_filters_.size() >= kMaxVarcharRuntimeFilters) {
      return false;
    }
    varchar_runtime_filters_.push_back(VarcharRuntimeFilterEntry{
        .group = group, .table_col = table_column, .output_col = column});
    RecordRuntimeFilterPushdown(std::string(schema.Name()), {table_column},
                                /*is_string=*/true, /*is_composite=*/false,
                                group);
    return true;
  }
  if (declared != ValueType::kInt64 && declared != ValueType::kDate) {
    return false;
  }
  if (type != ValueType::kNull && declared != type) {
    return false;
  }
  constexpr size_t kMaxIntRuntimeFilters = 8;
  if (runtime_filters_.size() >= kMaxIntRuntimeFilters) {
    return false;
  }
  runtime_filters_.push_back(IntRuntimeFilterEntry{.group = group,
                                                   .table_col = table_column,
                                                   .output_col = column,
                                                   .type = type});
  RecordRuntimeFilterPushdown(std::string(schema.Name()), {table_column},
                              /*is_string=*/false, /*is_composite=*/false,
                              group);
  return true;
}

bool ParallelTableScanSource::AttachCompositeRuntimeFilter(
    const std::shared_ptr<const RuntimeFilterGroup>& group,
    const std::vector<slot_t>& columns, const std::vector<ValueType>& types,
    const std::vector<bool>& case_insensitive) {
  if (opened_ || table_ == nullptr || group == nullptr || group->empty() ||
      columns.size() < 2 || columns.size() != types.size() ||
      columns.size() != case_insensitive.size()) {
    return false;
  }
  if (!group->HasStringFilter() && !group->RejectsAll()) {
    return false;
  }
  const Schema& schema = table_->GetSchema();
  const size_t output_cols = OutputColumnCount();
  std::vector<slot_t> table_cols;
  table_cols.reserve(columns.size());
  for (size_t i = 0; i < columns.size(); ++i) {
    const slot_t out_col = columns[i];
    if (out_col >= output_cols) {
      return false;
    }
    const slot_t tcol = TableColumnSlot(out_col);
    if (tcol >= schema.ColumnCount()) {
      return false;
    }
    const Column& cdef = schema.GetColumn(tcol);
    if (cdef.IsUnsigned() ||
        (cdef.Type() != ValueType::kInt64 && cdef.Type() != ValueType::kDate &&
         cdef.Type() != ValueType::kVarChar)) {
      return false;
    }
    if (types[i] != ValueType::kNull && types[i] != cdef.Type()) {
      return false;
    }
    table_cols.push_back(tcol);
  }
  constexpr size_t kMaxCompositeRuntimeFilters = 7;
  if (composite_runtime_filters_.size() >= kMaxCompositeRuntimeFilters) {
    return false;
  }
  composite_runtime_filters_.push_back(CompositeRuntimeFilterEntry{
      .group = group,
      .table_cols = table_cols,
      .output_cols = columns,
      .types = types,
      .case_insensitive = case_insensitive,
  });
  RecordRuntimeFilterPushdown(std::string(schema.Name()), std::move(table_cols),
                              /*is_string=*/true, /*is_composite=*/true, group);
  return true;
}

void ParallelTableScanSource::SetRowFilter(
    std::vector<Expression> conjuncts,
    relational_detail::CompiledScanFilter filter,
    relational_detail::WorkerScanFilterPrograms programs) {
  if (opened_ || table_ == nullptr) {
    return;
  }
  const auto peeks = relational_detail::BuildIntegerPeeks(
      filter, projection_ ? &*projection_ : nullptr, table_->GetSchema());
  peek_compares_.insert(peek_compares_.end(), peeks.begin(), peeks.end());
  row_filter_conjuncts_ = std::move(conjuncts);
  row_filter_bytecode_.reset();
  if (!row_filter_conjuncts_.empty() && BytecodeEnabled()) {
    Expression combined = row_filter_conjuncts_[0];
    for (size_t i = 1; i < row_filter_conjuncts_.size(); ++i) {
      if (combined && row_filter_conjuncts_[i]) {
        combined =
            BinaryExpressionExp(std::move(combined), BinaryOperation::kAnd,
                                row_filter_conjuncts_[i]);
      } else {
        combined.reset();
        break;
      }
    }
    if (combined) {
      row_filter_bytecode_ = BytecodeCompiler::Compile(
          combined, output_schema_, BytecodeCompiler::Context::kFilter);
    }
  }
  row_filter_ = std::make_unique<relational_detail::CompiledScanFilter>(
      std::move(filter));
  row_filter_programs_ =
      std::make_unique<relational_detail::WorkerScanFilterPrograms>(
          std::move(programs));
}

void ParallelTableScanSource::ClearRowFilter() noexcept {
  if (opened_) {
    return;
  }
  if (peek_compares_.size() > base_peek_compare_count_) {
    peek_compares_.resize(base_peek_compare_count_);
  }
  row_filter_conjuncts_.clear();
  row_filter_bytecode_.reset();
  row_filter_.reset();
  row_filter_programs_.reset();
}

std::optional<uint64_t> ParallelTableScanSource::TryExactUnfilteredRowCount(
    PipelineContext* ctx) const {
  if (opened_ || row_filter_ != nullptr || HasRuntimeFilters() ||
      !peek_compares_.empty() || table_ == nullptr || ctx == nullptr ||
      ctx->txn == nullptr) {
    return std::nullopt;
  }
  Transaction& txn = ctx->txn->txn_;
  if (txn.IsFailed() || !(txn.IsReadOnly() || txn.WriteSetEmpty()) ||
      txn.HasAnyPageVersionChains() || table_->RowsRewrittenInPlace()) {
    return std::nullopt;
  }
  if (const auto tlcs = table_->GetBackingTlcsStore();
      tlcs != nullptr &&
      tlcs->LayoutGeneration() == table_->LayoutGeneration() &&
      tlcs->FirstPageId() == table_->FirstPageId()) {
    return tlcs->TotalRows();
  }
  return std::nullopt;
}

bool ParallelTableScanSource::RejectedByIntegerMembership(
    const Transaction& txn) const noexcept {
  return lstable_store_ != nullptr && !txn.HasAnyPageVersionChains() &&
         lstable_store_->layout_generation == table_->LayoutGeneration() &&
         std::ranges::any_of(peek_compares_, [&](const auto& compare) {
           return compare.op == BinaryOperation::kEquals &&
                  !lstable_store_->MayContainInteger(compare.column,
                                                     compare.constant);
         });
}

Status ParallelTableScanSource::PrepareMorsels(PipelineContext* ctx) {
  if (morsels_built_) {
    return morsel_status_;
  }
  morsels_built_ = true;
  if (table_ == nullptr || ctx == nullptr || ctx->txn == nullptr) {
    morsel_status_ = StatusError(StatusCode::kInvalidArgument,
                                 "ParallelTableScanSource missing table/txn");
    return morsel_status_;
  }
  Transaction& txn = ctx->txn->txn_;
  if (projection_.has_value()) {
    const size_t width = table_->GetSchema().ColumnCount();
    for (size_t i = 0; i < projection_->size(); ++i) {
      if ((*projection_)[i] >= width ||
          (i > 0 && (*projection_)[i - 1] >= (*projection_)[i])) {
        morsel_status_ =
            StatusError(StatusCode::kInvalidArgument,
                        "scan projection must be ascending and in range");
        return morsel_status_;
      }
    }
  }
  StatusOr<TableLease> lease = table_->AcquireLease(txn.ID());
  if (!lease.HasValue()) {
    morsel_status_ = lease.GetStatus();
    return morsel_status_;
  }
  table_lease_ = lease.MoveValue();

  if (!HasRuntimeFilters() && lstable_store_ == nullptr) {
    PrepareLSTableStore(txn);
  }
  if (rejected_by_membership_) {
    morsels_.clear();
    morsel_status_ = Status::kSuccess;
    return Status::kSuccess;
  }
  std::shared_ptr<const LSTableStore> scheduling_store = lstable_store_;
  if (!scheduling_store && (txn.IsReadOnly() || txn.WriteSetEmpty()) &&
      !txn.HasAnyPageVersionChains()) {
    scheduling_store = table_->GetProjectedLSTableStore();
    if (scheduling_store != nullptr &&
        (scheduling_store->uncommitted_owner_txn != 0 ||
         scheduling_store->layout_generation != table_->LayoutGeneration() ||
         scheduling_store->first_pid != table_->FirstPageId())) {
      scheduling_store.reset();
    }
  }
  if (scheduling_store != nullptr) {
    const size_t step = pages_per_morsel_;
    morsels_.reserve((scheduling_store->page_ids.size() + step - 1) / step);
    for (size_t i = 0; i < scheduling_store->page_ids.size(); i += step) {
      const size_t end = std::min(scheduling_store->page_ids.size(), i + step);
      Table::ScanMorsel morsel(
          scheduling_store->page_ids.begin() + static_cast<ptrdiff_t>(i),
          scheduling_store->page_ids.begin() + static_cast<ptrdiff_t>(end));
      morsels_.push_back(std::move(morsel));
    }
    morsel_status_ = Status::kSuccess;
  } else {
    Status ms = Status::kSuccess;
    morsels_ = table_->BuildScanMorsels(txn, pages_per_morsel_, &ms);
    morsel_status_ = ms;
  }
  return morsel_status_;
}

std::optional<size_t> ParallelTableScanSource::MaxParallelWorkers(
    PipelineContext* ctx) {
  if (ctx == nullptr || ctx->txn == nullptr) {
    return std::nullopt;
  }
  // Small (<65536-row) TLCS tables with runtime filters and no pushed row
  // filter run best single-threaded via `BeginFullScan`
  // (`use_full_scan_tlcs_`), preserving stub point-decode late materialization
  // without eagerly warming the LSTable column cache.
  if (table_ != nullptr && row_filter_ == nullptr && HasRuntimeFilters()) {
    if (const auto tlcs = table_->GetBackingTlcsStore();
        tlcs != nullptr && tlcs->TotalRows() < 65536) {
      const Transaction& txn = ctx->txn->txn_;
      if ((txn.IsReadOnly() || txn.WriteSetEmpty()) &&
          !txn.HasAnyPageVersionChains()) {
        return size_t{1};
      }
    }
  }
  if (!PrepareMorsels(ctx).ok()) {
    return size_t{1};
  }
  return std::max<size_t>(1, morsels_.size());
}

Status ParallelTableScanSource::Open(PipelineContext* ctx) {
  return OpenParallel(ctx, 1);
}

void ParallelTableScanSource::PrepareLSTableStore(Transaction& txn) {
  lstable_store_.reset();
  rejected_by_membership_ = false;
  if (table_ == nullptr || !((txn.IsReadOnly() || txn.WriteSetEmpty()) &&
                             !txn.HasAnyPageVersionChains())) {
    return;
  }
  std::vector<slot_t> needed;
  if (projection_.has_value()) {
    needed = *projection_;
    for (const auto& compare : peek_compares_) {
      needed.push_back(compare.column);
    }
    for (const auto& rf : runtime_filters_) {
      needed.push_back(rf.table_col);
    }
    for (const auto& vf : varchar_runtime_filters_) {
      needed.push_back(vf.table_col);
    }
    for (const auto& cf : composite_runtime_filters_) {
      needed.insert(needed.end(), cf.table_cols.begin(), cf.table_cols.end());
    }
    std::sort(needed.begin(), needed.end());
    needed.erase(std::unique(needed.begin(), needed.end()), needed.end());
  }
  lstable_store_ = GetOrBuildLSTableStore(txn, *table_, true,
                                          projection_ ? &needed : nullptr);
  if (lstable_store_ != nullptr &&
      (lstable_store_->uncommitted_owner_txn != 0 ||
       lstable_store_->layout_generation != table_->LayoutGeneration() ||
       lstable_store_->first_pid != table_->FirstPageId())) {
    lstable_store_.reset();
  }
  rejected_by_membership_ = RejectedByIntegerMembership(txn);
}

bool ParallelTableScanSource::CanUseLSTableFastPath(
    const Transaction& txn) const noexcept {
  if (table_ == nullptr || lstable_store_ == nullptr ||
      lstable_store_->is_block_lazy || lstable_store_->blocks.empty() ||
      lstable_store_->has_unsigned_column || HasRuntimeFilters() ||
      !typed_decode_ok_) {
    return false;
  }
  if (!(txn.IsReadOnly() || txn.WriteSetEmpty()) ||
      txn.HasAnyPageVersionChains() || table_->RowsRewrittenInPlace() ||
      lstable_store_->uncommitted_owner_txn != 0 ||
      lstable_store_->layout_generation != table_->LayoutGeneration() ||
      lstable_store_->first_pid != table_->FirstPageId()) {
    return false;
  }
  const size_t col_count = output_schema_.ColumnCount();
  if (col_count == 0) {
    return false;
  }
  for (size_t oc = 0; oc < col_count; ++oc) {
    const Column& col = output_schema_.GetColumn(oc);
    const ValueType t = col.Type();
    if (col.IsUnsigned() || col.IsInterval() || col.IsVector() ||
        col.GetCollation() != 0 ||
        (t != ValueType::kInt64 && t != ValueType::kDate &&
         t != ValueType::kDouble && t != ValueType::kVarChar)) {
      return false;
    }
    if (!lstable_store_->HasColumn(TableColumnSlot(oc))) {
      return false;
    }
  }
  for (const auto& compare : peek_compares_) {
    if (!lstable_store_->HasColumn(compare.column)) {
      return false;
    }
  }
  for (const LSTablePageBlock& block : lstable_store_->blocks) {
    if (block.row_count == 0) {
      continue;
    }
    if (capture_positions_ && !block.identity_slots &&
        block.slots.size() < block.row_count) {
      return false;
    }
    for (size_t oc = 0; oc < col_count; ++oc) {
      const slot_t tc = TableColumnSlot(oc);
      if (!block.columns.Contains(tc)) {
        return false;
      }
      const LSTableColumnBlock& cb = block.columns[tc];
      if (cb.is_unsigned) {
        return false;
      }
      if (cb.has_null && cb.Nulls().size() < block.row_count) {
        return false;
      }
      const ValueType expected = output_schema_.GetColumn(oc).Type();
      if (cb.type == ValueType::kNull) {
        if (!cb.has_null || cb.Nulls().size() < block.row_count) {
          return false;
        }
        continue;
      }
      if (cb.type != expected) {
        return false;
      }
      if (expected == ValueType::kVarChar) {
        const bool has_dict =
            cb.dict != nullptr &&
            (cb.dict->active || cb.dict->packed_code_bits != 0 ||
             cb.dict->wide_code_bytes != 0);
        if (!has_dict && cb.VarcharEnds().size() < block.row_count) {
          return false;
        }
      } else if (expected == ValueType::kDouble) {
        if (cb.int_cells.size() < block.row_count) {
          return false;
        }
      } else {
        if (cb.int_cells.size() < block.row_count) {
          const bool valid_for =
              cb.dict == nullptr &&
              ((cb.for_width == 0 && cb.has_min_max &&
                cb.min_int == cb.max_int && cb.min_int == cb.for_base) ||
               ((cb.for_width == 1 || cb.for_width == 2 || cb.for_width == 4) &&
                cb.for_bytes.size() >=
                    static_cast<size_t>(block.row_count) * cb.for_width));
          if (!valid_for) {
            return false;
          }
        }
      }
    }
  }
  return true;
}

Status ParallelTableScanSource::OpenParallel(PipelineContext* ctx,
                                             size_t worker_count) {
  lstable_store_.reset();
  rejected_by_membership_ = false;
  use_full_scan_tlcs_ = false;
  lstable_fast_path_ = false;
  next_lstable_block_.store(0, std::memory_order_relaxed);
  lstable_fast_generation_ = 0;
  lstable_fast_first_pid_ = 0;
  if (worker_count <= 1 && table_ != nullptr && ctx != nullptr &&
      ctx->txn != nullptr && table_->GetBackingTlcsStore() != nullptr &&
      HasRuntimeFilters() && row_filter_ == nullptr) {
    // Preserve TLCS point-decode late materialization when runtime filters
    // (especially composite/varchar filters) are attached on a TLCS table.
    Transaction& txn = ctx->txn->txn_;
    TableScanOptions opts;
    opts.projection = projection_;
    opts.typed_batches_only = false;
    active_workers_ = 1;
    workers_.clear();
    workers_.resize(1);
    workers_[0].iter.emplace(table_->BeginFullScan(txn, opts));
    if (!runtime_filters_.empty()) {
      workers_[0].iter->SetRuntimeFilter(runtime_filters_[0].group.get(),
                                         runtime_filters_[0].table_col,
                                         runtime_filters_[0].type);
      for (size_t i = 1; i < runtime_filters_.size(); ++i) {
        workers_[0].iter->AddExtraRuntimeFilter(runtime_filters_[i].group.get(),
                                                runtime_filters_[i].table_col,
                                                runtime_filters_[i].type);
      }
    }
    for (const auto& vf : varchar_runtime_filters_) {
      workers_[0].iter->AddVarcharRuntimeFilter(vf.group.get(), vf.table_col);
    }
    for (const auto& cf : composite_runtime_filters_) {
      std::vector<uint8_t> ci_bytes(cf.case_insensitive.begin(),
                                    cf.case_insensitive.end());
      workers_[0].iter->AddCompositeRuntimeFilter(cf.group.get(), cf.table_cols,
                                                  ci_bytes);
    }
    use_full_scan_tlcs_ = true;
    opened_ = true;
    return Status::kSuccess;
  }
  if (!HasRuntimeFilters() && ctx != nullptr && ctx->txn != nullptr) {
    PrepareLSTableStore(ctx->txn->txn_);
  }
  RETURN_IF_FAIL(PrepareMorsels(ctx));
  active_workers_ = std::max<size_t>(1, worker_count);
  workers_.clear();
  workers_.resize(active_workers_);
  for (size_t w = 0; w < active_workers_; ++w) {
    workers_[w].next_morsel = w;
  }
  if (!rejected_by_membership_ && CanUseLSTableFastPath(ctx->txn->txn_)) {
    lstable_fast_path_ = true;
    lstable_fast_generation_ =
        lstable_store_->layout_generation.load(std::memory_order_acquire);
    lstable_fast_first_pid_ = lstable_store_->first_pid;
  }
  opened_ = true;
  return Status::kSuccess;
}

Status ParallelTableScanSource::Reset(PipelineContext* ctx) {
  (void)ctx;
  workers_.clear();
  morsels_.clear();
  lstable_store_.reset();
  table_lease_.reset();
  morsels_built_ = false;
  rejected_by_membership_ = false;
  use_full_scan_tlcs_ = false;
  lstable_fast_path_ = false;
  next_lstable_block_.store(0, std::memory_order_relaxed);
  lstable_fast_generation_ = 0;
  lstable_fast_first_pid_ = 0;
  morsel_status_ = Status::kSuccess;
  opened_ = false;
  active_workers_ = 1;
  return Status::kSuccess;
}

Status ParallelTableScanSource::FillTypedBatch(Iterator* iter,
                                               TypedCellBatch* batch,
                                               DataChunk* out,
                                               size_t max_rows) const {
  const size_t limit = std::min(max_rows, kDefaultVectorSize);
  batch->capture_positions = capture_positions_;
  const size_t count = iter->DecodeNextTypedBatch(batch, limit);
  iter->DropPageLatch();
  if (const Status st = iter->GetStatus(); !st.ok()) {
    return st;
  }
  if (count == 0) {
    return Status::kSuccess;
  }
  out->Reset(output_schema_, count);
  std::array<int64_t, kDefaultVectorSize> ints;
  std::array<double, kDefaultVectorSize> doubles;
  std::array<uint8_t, kDefaultVectorSize> nulls;
  std::array<std::string_view, kDefaultVectorSize> strings;
  size_t variable_slot = 0;
  for (size_t col = 0; col < batch->stride; ++col) {
    const ValueType type = batch->slot_types[col];
    ColumnVector& values = out->ColumnAt(col);
    ZoneMap* zone = out->MutableZoneMapAt(col);
    bool any_null = false;
    for (size_t row = 0, cell = col; row < count;
         ++row, cell += batch->stride) {
      const uint8_t is_null = batch->nulls[cell];
      nulls[row] = is_null;
      any_null |= (is_null != 0U);
    }
    const uint8_t* null_ptr = any_null ? nulls.data() : nullptr;
    if (type == ValueType::kVarChar || type == ValueType::kBytes) {
      for (size_t row = 0; row < count; ++row) {
        strings[row] = batch->Varchar(row, variable_slot);
      }
      ++variable_slot;
      if (type == ValueType::kVarChar) {
        values.AppendStringViewBatch(strings.data(), null_ptr, count, zone);
      } else {
        for (size_t row = 0; row < count; ++row) {
          Value value =
              (nulls[row] != 0U) ? Value() : Value::Bytes(strings[row]);
          zone->Add(value);
          values.Append(std::move(value));
        }
      }
    } else if (type == ValueType::kDouble) {
      for (size_t row = 0, cell = col; row < count;
           ++row, cell += batch->stride) {
        doubles[row] = (nulls[row] != 0U)
                           ? 0.0
                           : std::bit_cast<double>(batch->cells[cell]);
      }
      values.AppendDoubleBatch(doubles.data(), null_ptr, count, zone);
    } else {
      if (batch->stride == 1 && !any_null) {
        values.AppendIntBatch(type, batch->slot_unsigned[col],
                              batch->cells.data(), nullptr, count, zone);
      } else {
        for (size_t row = 0, cell = col; row < count;
             ++row, cell += batch->stride) {
          ints[row] = (nulls[row] != 0U) ? 0 : batch->cells[cell];
        }
        values.AppendIntBatch(type, batch->slot_unsigned[col], ints.data(),
                              null_ptr, count, zone);
      }
    }
  }
  out->CommitBatchAppend(count);
  if (capture_positions_) {
    for (size_t row = 0; row < count; ++row) {
      out->SetPositionAt(row, batch->positions[row]);
    }
  }
  return Status::kSuccess;
}

StatusOr<bool> ParallelTableScanSource::NextBatch(PipelineContext* ctx,
                                                  DataChunk* out,
                                                  size_t max_rows) {
  if (!opened_) {
    RETURN_IF_FAIL(Open(ctx));
  }
  return NextBatchWorker(ctx, 0, out, max_rows);
}

StatusOr<bool> ParallelTableScanSource::NextBatchParallel(PipelineContext* ctx,
                                                          size_t worker_id,
                                                          DataChunk* out,
                                                          size_t max_rows) {
  return NextBatchWorker(ctx, worker_id, out, max_rows);
}

Status ParallelTableScanSource::FilterChunkRows(const DataChunk& chunk,
                                                WorkerState* w) const {
  const size_t n = chunk.Size();
  w->filter_sel.clear();
  const bool fast_simple_done =
      TryFilterTypedChunkSimple(chunk, *row_filter_, &w->filter_sel);
  bool used_bytecode = fast_simple_done;
  if (!fast_simple_done && row_filter_bytecode_.has_value() &&
      chunk.ColumnCount() == output_schema_.ColumnCount()) {
    w->filter_sel.reserve(n);
    StatusOr<ColumnVector> eval_or =
        row_filter_bytecode_->TryEvaluateBatch(chunk);
    if (eval_or.HasValue()) {
      used_bytecode = true;
      const ColumnVector& col = eval_or.Value();
      if (col.Type() == ValueType::kInt64 && !col.IsHeterogeneous() &&
          col.IntegerData().size() == n) {
        const int64_t* bits = col.IntegerData().data();
        if (col.NullBitmap().empty()) {
          for (size_t i = 0; i < n; ++i) {
            if (bits[i] != 0) {
              w->filter_sel.push_back(static_cast<uint32_t>(i));
            }
          }
        } else {
          for (size_t i = 0; i < n; ++i) {
            if (!col.IsNull(i) && bits[i] != 0) {
              w->filter_sel.push_back(static_cast<uint32_t>(i));
            }
          }
        }
      } else {
        for (size_t i = 0; i < n; ++i) {
          const Value v = col.ValueAt(i);
          if (!v.IsNull() && v.Truthy()) {
            w->filter_sel.push_back(static_cast<uint32_t>(i));
          }
        }
      }
    }
  }
  if (!used_bytecode) {
    w->filter_sel.reserve(n);
    for (size_t i = 0; i < n; ++i) {
      const Row row = chunk.RowAt(i);
      const int verdict = relational_detail::MatchScanFilterWorker(
          row, output_schema_, *row_filter_, *row_filter_programs_);
      if (verdict == 1) {
        w->filter_sel.push_back(static_cast<uint32_t>(i));
      } else if (verdict == 2) {
        ASSIGN_OR_RETURN(bool, matched,
                         relational_detail::EvaluateConjunctsTolerant(
                             row_filter_conjuncts_,
                             [&](const Expression& e) -> StatusOr<Value> {
                               return e->TryEvaluate(row, output_schema_);
                             }));
        if (matched) {
          w->filter_sel.push_back(static_cast<uint32_t>(i));
        }
      }
    }
  }
  return Status::kSuccess;
}

Status ParallelTableScanSource::AppendLSTableBlockSlice(
    const LSTablePageBlock& block, uint32_t r0, size_t take,
    DataChunk* dst) const {
  if (take == 0) {
    return Status::kSuccess;
  }
  const size_t base_pos = dst->Size();
  const size_t col_count = output_schema_.ColumnCount();
  std::array<int64_t, kDefaultVectorSize> ints;
  std::array<double, kDefaultVectorSize> doubles;
  std::array<std::string_view, kDefaultVectorSize> strings;
  for (size_t oc = 0; oc < col_count; ++oc) {
    const slot_t tc = TableColumnSlot(oc);
    const ValueType col_type = output_schema_.GetColumn(oc).Type();
    const LSTableColumnBlock& cb = block.columns[tc];
    ColumnVector& values = dst->ColumnAt(oc);
    ZoneMap* zone = dst->MutableZoneMapAt(oc);
    const uint8_t* null_ptr = (cb.has_null && cb.Nulls().size() >= r0 + take)
                                  ? (cb.Nulls().data() + r0)
                                  : nullptr;
    if (cb.type == ValueType::kNull) {
      values.AppendNullBatch(take, zone);
      continue;
    }
    if (col_type == ValueType::kVarChar) {
      for (size_t i = 0; i < take; ++i) {
        strings[i] = (null_ptr != nullptr && null_ptr[i] != 0U)
                         ? std::string_view{}
                         : cb.VarcharAt(r0 + i);
      }
      values.AppendStringViewBatch(strings.data(), null_ptr, take, zone);
    } else if (col_type == ValueType::kDouble) {
      const int64_t* raw = cb.int_cells.data() + r0;
      if (null_ptr == nullptr) {
        values.AppendDoubleBatch(reinterpret_cast<const double*>(raw), nullptr,
                                 take, zone);
      } else {
        for (size_t i = 0; i < take; ++i) {
          doubles[i] =
              (null_ptr[i] != 0U) ? 0.0 : std::bit_cast<double>(raw[i]);
        }
        values.AppendDoubleBatch(doubles.data(), null_ptr, take, zone);
      }
    } else {
      if (!cb.int_cells.empty()) {
        values.AppendIntBatch(col_type, /*is_unsigned=*/false,
                              cb.int_cells.data() + r0, null_ptr, take, zone);
      } else {
        cb.MaterializeIntSlice(r0, take, ints.data());
        values.AppendIntBatch(col_type, /*is_unsigned=*/false, ints.data(),
                              null_ptr, take, zone);
      }
    }
  }
  dst->CommitBatchAppend(take);
  if (capture_positions_) {
    for (size_t i = 0; i < take; ++i) {
      dst->SetPositionAt(
          base_pos + i,
          RowPosition{block.page_id,
                      block.SlotAt(static_cast<uint32_t>(r0 + i))});
    }
  }
  return Status::kSuccess;
}

bool ParallelTableScanSource::TryFilterLSTableBlockSimple(
    const LSTablePageBlock& block, uint32_t r0, size_t take,
    std::vector<uint32_t>* out_sel) const {
  if (row_filter_ == nullptr || !row_filter_->residual.empty() ||
      !row_filter_->disjunctive_branches.empty() ||
      !row_filter_->prefix_in.empty() ||
      !row_filter_->prebuilt_membership.empty() ||
      !row_filter_->prebuilt_scalar_compare.empty() ||
      row_filter_->compile_decided_reject || row_filter_->simple.empty()) {
    return false;
  }
  const size_t col_count = output_schema_.ColumnCount();
  for (const auto& p : row_filter_->simple) {
    if (p.column >= col_count || p.date_string_payload || p.constant.IsNull() ||
        p.column_payload) {
      return false;
    }
    const bool valid_op = p.op == BinaryOperation::kEquals ||
                          p.op == BinaryOperation::kNotEquals ||
                          p.op == BinaryOperation::kLessThan ||
                          p.op == BinaryOperation::kLessThanEquals ||
                          p.op == BinaryOperation::kGreaterThan ||
                          p.op == BinaryOperation::kGreaterThanEquals;
    if (!valid_op) {
      return false;
    }
    const Column& sc = output_schema_.GetColumn(p.column);
    const LSTableColumnBlock& cb = block.columns[TableColumnSlot(p.column)];
    if (cb.type == ValueType::kNull) {
      continue;
    }
    if (p.int_payload) {
      const bool ok_int =
          (sc.Type() == ValueType::kInt64 && !sc.IsUnsigned() &&
           p.constant.type == ValueType::kInt64 && !p.constant.IsUnsigned()) ||
          (sc.Type() == ValueType::kDate &&
           p.constant.type == ValueType::kDate);
      if (!ok_int) {
        return false;
      }
    } else if (p.double_payload) {
      if (sc.Type() != ValueType::kDouble ||
          p.constant.type != ValueType::kDouble ||
          cb.int_cells.size() < r0 + take) {
        return false;
      }
    } else {
      return false;
    }
  }
  out_sel->clear();
  std::array<int64_t, kDefaultVectorSize> tmp_ints;
  for (size_t pi = 0; pi < row_filter_->simple.size(); ++pi) {
    const auto& p = row_filter_->simple[pi];
    const LSTableColumnBlock& cb = block.columns[TableColumnSlot(p.column)];
    if (cb.type == ValueType::kNull) {
      out_sel->clear();
      return true;
    }
    const uint8_t* nulls = (cb.has_null && cb.Nulls().size() >= r0 + take)
                               ? (cb.Nulls().data() + r0)
                               : nullptr;
    const bool first = (pi == 0);
    if (p.int_payload) {
      const int64_t* data = nullptr;
      if (!cb.int_cells.empty()) {
        data = cb.int_cells.data() + r0;
      } else {
        cb.MaterializeIntSlice(r0, take, tmp_ints.data());
        data = tmp_ints.data();
      }
      const BinaryOperation op = p.op;
      const int64_t rhs = p.int_constant;
      auto match_int = [op, rhs](int64_t v) noexcept {
        return relational_detail::ComparePositional(op, v, rhs);
      };
      if (first) {
        out_sel->reserve(take);
        if (nulls == nullptr) {
          for (size_t i = 0; i < take; ++i) {
            if (match_int(data[i])) {
              out_sel->push_back(static_cast<uint32_t>(i));
            }
          }
        } else {
          for (size_t i = 0; i < take; ++i) {
            if (nulls[i] == 0U && match_int(data[i])) {
              out_sel->push_back(static_cast<uint32_t>(i));
            }
          }
        }
      } else {
        size_t w = 0;
        if (nulls == nullptr) {
          for (const uint32_t r : *out_sel) {
            if (match_int(data[r])) {
              (*out_sel)[w++] = r;
            }
          }
        } else {
          for (const uint32_t r : *out_sel) {
            if (nulls[r] == 0U && match_int(data[r])) {
              (*out_sel)[w++] = r;
            }
          }
        }
        out_sel->resize(w);
      }
    } else {
      const auto* data =
          reinterpret_cast<const double*>(cb.int_cells.data() + r0);
      const BinaryOperation op = p.op;
      const double rhs = p.double_constant;
      auto match_dbl = [op, rhs](double v) noexcept {
        return relational_detail::ComparePositional(op, v, rhs);
      };
      if (first) {
        out_sel->reserve(take);
        if (nulls == nullptr) {
          for (size_t i = 0; i < take; ++i) {
            if (match_dbl(data[i])) {
              out_sel->push_back(static_cast<uint32_t>(i));
            }
          }
        } else {
          for (size_t i = 0; i < take; ++i) {
            if (nulls[i] == 0U && match_dbl(data[i])) {
              out_sel->push_back(static_cast<uint32_t>(i));
            }
          }
        }
      } else {
        size_t w = 0;
        if (nulls == nullptr) {
          for (const uint32_t r : *out_sel) {
            if (match_dbl(data[r])) {
              (*out_sel)[w++] = r;
            }
          }
        } else {
          for (const uint32_t r : *out_sel) {
            if (nulls[r] == 0U && match_dbl(data[r])) {
              (*out_sel)[w++] = r;
            }
          }
        }
        out_sel->resize(w);
      }
    }
    if (out_sel->empty()) {
      return true;
    }
  }
  return true;
}

Status ParallelTableScanSource::AppendLSTableBlockGather(
    const LSTablePageBlock& block, uint32_t r0,
    const std::vector<uint32_t>& rel_sel, DataChunk* dst) const {
  const size_t count = rel_sel.size();
  if (count == 0) {
    return Status::kSuccess;
  }
  const size_t base_pos = dst->Size();
  const size_t col_count = output_schema_.ColumnCount();
  std::array<int64_t, kDefaultVectorSize> ints;
  std::array<double, kDefaultVectorSize> doubles;
  std::array<std::string_view, kDefaultVectorSize> strings;
  std::array<uint8_t, kDefaultVectorSize> gathered_nulls;
  for (size_t oc = 0; oc < col_count; ++oc) {
    const slot_t tc = TableColumnSlot(oc);
    const ValueType col_type = output_schema_.GetColumn(oc).Type();
    const LSTableColumnBlock& cb = block.columns[tc];
    ColumnVector& values = dst->ColumnAt(oc);
    ZoneMap* zone = dst->MutableZoneMapAt(oc);
    if (cb.type == ValueType::kNull) {
      values.AppendNullBatch(count, zone);
      continue;
    }
    const uint8_t* src_nulls = (cb.has_null && cb.Nulls().size() >= r0 + 1)
                                   ? (cb.Nulls().data() + r0)
                                   : nullptr;
    const uint8_t* null_ptr = nullptr;
    if (src_nulls != nullptr) {
      bool any_null = false;
      for (size_t i = 0; i < count; ++i) {
        const uint8_t nbit = src_nulls[rel_sel[i]];
        gathered_nulls[i] = nbit;
        any_null |= (nbit != 0U);
      }
      if (any_null) {
        null_ptr = gathered_nulls.data();
      }
    }
    if (col_type == ValueType::kVarChar) {
      for (size_t i = 0; i < count; ++i) {
        strings[i] = (null_ptr != nullptr && null_ptr[i] != 0U)
                         ? std::string_view{}
                         : cb.VarcharAt(r0 + rel_sel[i]);
      }
      values.AppendStringViewBatch(strings.data(), null_ptr, count, zone);
    } else if (col_type == ValueType::kDouble) {
      const auto* raw =
          reinterpret_cast<const double*>(cb.int_cells.data() + r0);
      if (null_ptr == nullptr) {
        for (size_t i = 0; i < count; ++i) {
          doubles[i] = raw[rel_sel[i]];
        }
      } else {
        for (size_t i = 0; i < count; ++i) {
          doubles[i] = (null_ptr[i] != 0U) ? 0.0 : raw[rel_sel[i]];
        }
      }
      values.AppendDoubleBatch(doubles.data(), null_ptr, count, zone);
    } else {
      if (!cb.int_cells.empty()) {
        const int64_t* raw = cb.int_cells.data() + r0;
        for (size_t i = 0; i < count; ++i) {
          ints[i] = raw[rel_sel[i]];
        }
      } else {
        for (size_t i = 0; i < count; ++i) {
          ints[i] = cb.IntAt(r0 + rel_sel[i]);
        }
      }
      values.AppendIntBatch(col_type, /*is_unsigned=*/false, ints.data(),
                            null_ptr, count, zone);
    }
  }
  dst->CommitBatchAppend(count);
  if (capture_positions_) {
    for (size_t i = 0; i < count; ++i) {
      dst->SetPositionAt(
          base_pos + i,
          RowPosition{block.page_id,
                      block.SlotAt(static_cast<uint32_t>(r0 + rel_sel[i]))});
    }
  }
  return Status::kSuccess;
}

std::optional<size_t> ParallelTableScanSource::NextLSTableBlockForWorker(
    WorkerState* w, size_t total_blocks) const noexcept {
  while (true) {
    if (w->lstable_block_next < w->lstable_block_end) {
      w->lstable_started = true;
      return w->lstable_block_next++;
    }
    const size_t step = std::max<size_t>(1, pages_per_morsel_);
    const size_t morsel_count = (total_blocks + step - 1) / step;
    const size_t morsel_idx = w->next_morsel;
    if (morsel_idx >= morsel_count) {
      return std::nullopt;
    }
    w->next_morsel = (morsel_count - morsel_idx <= active_workers_)
                         ? morsel_count
                         : (morsel_idx + active_workers_);
    w->lstable_block_next = morsel_idx * step;
    w->lstable_block_end = std::min(total_blocks, w->lstable_block_next + step);
  }
}

StatusOr<bool> ParallelTableScanSource::NextBatchLSTableFast(
    PipelineContext* ctx, size_t worker_id, DataChunk* out, size_t max_rows) {
  WorkerState& w = workers_[worker_id];
  if (row_filter_ != nullptr && row_filter_->compile_decided_reject) {
    w.eof = true;
    return false;
  }
  Transaction& txn = ctx->txn->txn_;
  const size_t total_blocks = lstable_store_->blocks.size();
  const size_t chunk_cap = std::min(max_rows, kDefaultVectorSize);
  while (true) {
    RETURN_IF_FAIL(ctx->CheckCancelled());
    if (!(txn.IsReadOnly() || txn.WriteSetEmpty()) ||
        txn.HasAnyPageVersionChains() || table_->RowsRewrittenInPlace() ||
        lstable_store_->layout_generation.load(std::memory_order_acquire) !=
            lstable_fast_generation_ ||
        table_->LayoutGeneration() != lstable_fast_generation_ ||
        table_->FirstPageId() != lstable_fast_first_pid_) {
      if (active_workers_ == 1 && !w.lstable_started && !w.has_lstable_block &&
          out->Empty()) {
        Status ms = Status::kSuccess;
        morsels_ = table_->BuildScanMorsels(txn, pages_per_morsel_, &ms);
        RETURN_IF_FAIL(ms);
        lstable_fast_path_ = false;
        w.next_morsel = 0;
        return NextBatchWorker(ctx, worker_id, out, max_rows);
      }
      if (!w.has_lstable_block || w.lstable_row_cursor == 0) {
        w.lstable_mvcc_fallback = true;
        if (w.has_lstable_block) {
          w.has_lstable_block = false;
          w.iter.emplace(table_->BeginMorselScan(
              txn,
              Table::ScanMorsel{
                  lstable_store_->blocks[w.lstable_block_idx].page_id},
              projection_, nullptr, std::nullopt,
              peek_compares_.empty() ? nullptr : &peek_compares_));
          if (const Status st = w.iter->GetStatus(); !st.ok()) {
            w.iter.reset();
            return st;
          }
        }
        return NextBatchWorker(ctx, worker_id, out, max_rows);
      }
      return StatusError(StatusCode::kConflicts,
                         "table modified concurrently during columnar scan");
    }
    if (!w.has_lstable_block) {
      const std::optional<size_t> bi_opt =
          NextLSTableBlockForWorker(&w, total_blocks);
      if (!bi_opt.has_value()) {
        w.eof = true;
        return !out->Empty();
      }
      const size_t bi = *bi_opt;
      const LSTablePageBlock& blk = lstable_store_->blocks[bi];
      if (blk.row_count == 0 ||
          (!peek_compares_.empty() &&
           !blk.MatchesZoneMaps(&peek_compares_, nullptr, std::nullopt))) {
        continue;
      }
      w.lstable_block_idx = bi;
      w.lstable_row_cursor = 0;
      w.has_lstable_block = true;
    }

    const LSTablePageBlock& blk = lstable_store_->blocks[w.lstable_block_idx];
    if (w.lstable_row_cursor >= blk.row_count) {
      w.has_lstable_block = false;
      continue;
    }

    if (row_filter_ == nullptr) {
      if (out->Empty()) {
        out->Reset(output_schema_, chunk_cap);
      }
      const size_t space = std::min(max_rows, kDefaultVectorSize) - out->Size();
      const size_t avail =
          static_cast<size_t>(blk.row_count - w.lstable_row_cursor);
      const size_t take = std::min(space, avail);
      RETURN_IF_FAIL(
          AppendLSTableBlockSlice(blk, w.lstable_row_cursor, take, out));
      w.lstable_row_cursor += static_cast<uint32_t>(take);
      if (w.lstable_row_cursor >= blk.row_count) {
        w.has_lstable_block = false;
      }
      if (out->Size() >= chunk_cap) {
        return true;
      }
      continue;
    }

    const size_t remaining = max_rows - out->Size();
    if (remaining == 0) {
      return !out->Empty();
    }
    {
      const size_t avail =
          static_cast<size_t>(blk.row_count - w.lstable_row_cursor);
      const size_t direct_take = std::min(avail, chunk_cap);
      if (TryFilterLSTableBlockSimple(blk, w.lstable_row_cursor, direct_take,
                                      &w.filter_sel)) {
        const size_t sel_n = w.filter_sel.size();
        const size_t out_space =
            std::min(max_rows, kDefaultVectorSize) - out->Size();
        if (sel_n <= out_space) {
          if (sel_n > 0) {
            if (out->Empty()) {
              out->Reset(output_schema_, chunk_cap);
            }
            if (sel_n == direct_take) {
              RETURN_IF_FAIL(AppendLSTableBlockSlice(blk, w.lstable_row_cursor,
                                                     direct_take, out));
            } else {
              RETURN_IF_FAIL(AppendLSTableBlockGather(blk, w.lstable_row_cursor,
                                                      w.filter_sel, out));
            }
          }
          w.lstable_row_cursor += static_cast<uint32_t>(direct_take);
          if (w.lstable_row_cursor >= blk.row_count) {
            w.has_lstable_block = false;
          }
          if (out->Size() >= max_rows || out->Size() >= 512) {
            return true;
          }
          continue;
        }
        // Surviving rows exceed remaining space in `out`: return `out` now
        // without advancing `w.lstable_row_cursor` so the next call gets them.
        if (!out->Empty()) {
          return true;
        }
      }
    }
    const size_t decode_cap = std::min(remaining, kDefaultVectorSize);
    w.typed_chunk.Reset(output_schema_, decode_cap);
    while (w.typed_chunk.Size() < decode_cap) {
      if (!w.has_lstable_block) {
        const std::optional<size_t> bi_opt =
            NextLSTableBlockForWorker(&w, total_blocks);
        if (!bi_opt.has_value()) {
          break;
        }
        const size_t bi = *bi_opt;
        const LSTablePageBlock& next_blk = lstable_store_->blocks[bi];
        if (next_blk.row_count == 0 ||
            (!peek_compares_.empty() &&
             !next_blk.MatchesZoneMaps(&peek_compares_, nullptr,
                                       std::nullopt))) {
          continue;
        }
        w.lstable_block_idx = bi;
        w.lstable_row_cursor = 0;
        w.has_lstable_block = true;
      }
      const LSTablePageBlock& cur_blk =
          lstable_store_->blocks[w.lstable_block_idx];
      const size_t avail =
          static_cast<size_t>(cur_blk.row_count - w.lstable_row_cursor);
      const size_t space = decode_cap - w.typed_chunk.Size();
      const size_t take = std::min(space, avail);
      RETURN_IF_FAIL(AppendLSTableBlockSlice(cur_blk, w.lstable_row_cursor,
                                             take, &w.typed_chunk));
      w.lstable_row_cursor += static_cast<uint32_t>(take);
      if (w.lstable_row_cursor >= cur_blk.row_count) {
        w.has_lstable_block = false;
      }
    }
    if (w.typed_chunk.Empty()) {
      w.eof = true;
      return !out->Empty();
    }
    const size_t n = w.typed_chunk.Size();
    RETURN_IF_FAIL(FilterChunkRows(w.typed_chunk, &w));
    if (w.filter_sel.size() == n && out->Empty()) {
      std::swap(*out, w.typed_chunk);
      w.typed_chunk.Reset();
      return true;
    }
    if (!w.filter_sel.empty()) {
      out->AppendGather(w.typed_chunk, w.filter_sel.data(),
                        w.filter_sel.size());
    }
    w.typed_chunk.Reset();
    if (out->Size() >= max_rows || out->Size() >= 512) {
      return true;
    }
  }
}

StatusOr<bool> ParallelTableScanSource::NextBatchWorker(PipelineContext* ctx,
                                                        size_t worker_id,
                                                        DataChunk* out,
                                                        size_t max_rows) {
  out->Reset();
  if (max_rows == 0) {
    return false;
  }
  if (ctx == nullptr || ctx->txn == nullptr) {
    return StatusError(StatusCode::kInvalidArgument,
                       "ParallelTableScanSource missing pipeline context");
  }
  if (worker_id >= workers_.size()) {
    return StatusError(StatusCode::kInvalidArgument,
                       "ParallelTableScanSource worker_id out of range");
  }
  if (rejected_by_membership_) {
    return false;
  }
  WorkerState& w = workers_[worker_id];
  if (w.eof) {
    return false;
  }
  if (lstable_fast_path_ && lstable_store_ != nullptr &&
      !w.lstable_mvcc_fallback) {
    return NextBatchLSTableFast(ctx, worker_id, out, max_rows);
  }
  Transaction& txn = ctx->txn->txn_;
  const bool use_typed_fast_path = typed_decode_ok_ &&
                                   varchar_runtime_filters_.empty() &&
                                   composite_runtime_filters_.empty();

  ScanBatchedRejectCounts varchar_rejected;
  ScanBatchedRejectCounts composite_rejected;
  struct RejectFlushGuard {
    ScanBatchedRejectCounts& vc;
    ScanBatchedRejectCounts& cc;
    const std::vector<VarcharRuntimeFilterEntry>& vf;
    const std::vector<CompositeRuntimeFilterEntry>& cf;
    ~RejectFlushGuard() {
      if (!vf.empty()) {
        vc.Flush(vf);
      }
      if (!cf.empty()) {
        cc.Flush(cf);
      }
    }
  } reject_flush_guard{varchar_rejected, composite_rejected,
                       varchar_runtime_filters_, composite_runtime_filters_};

  bool chunk_initialized = false;
  while (true) {
    RETURN_IF_FAIL(ctx->CheckCancelled());
    if (!w.iter.has_value() || !w.iter->IsValid()) {
      if (w.iter.has_value()) {
        const Status st = w.iter->GetStatus();
        w.iter.reset();
        if (!st.ok()) {
          return st;
        }
      }
      if (use_full_scan_tlcs_) {
        w.eof = true;
        return !out->Empty();
      }
      Table::ScanMorsel morsel;
      if (w.lstable_mvcc_fallback && lstable_store_ != nullptr) {
        const std::optional<size_t> bi_opt =
            NextLSTableBlockForWorker(&w, lstable_store_->blocks.size());
        if (!bi_opt.has_value()) {
          w.eof = true;
          return !out->Empty();
        }
        morsel.push_back(lstable_store_->blocks[*bi_opt].page_id);
      } else {
        const size_t morsel_idx = w.next_morsel;
        if (morsel_idx >= morsels_.size()) {
          w.eof = true;
          return !out->Empty();
        }
        w.next_morsel = (morsels_.size() - morsel_idx <= active_workers_)
                            ? morsels_.size()
                            : (morsel_idx + active_workers_);
        morsel = morsels_[morsel_idx];
      }
      w.iter.emplace(table_->BeginMorselScan(
          txn, morsel, projection_, nullptr, std::nullopt,
          peek_compares_.empty() ? nullptr : &peek_compares_));
      for (size_t ri = 0; ri < runtime_filters_.size(); ++ri) {
        const auto& rf = runtime_filters_[ri];
        if (ri == 0) {
          w.iter->SetRuntimeFilter(rf.group.get(), rf.table_col, rf.type);
        } else {
          w.iter->AddExtraRuntimeFilter(rf.group.get(), rf.table_col, rf.type);
        }
      }
      for (const auto& vf : varchar_runtime_filters_) {
        w.iter->AddVarcharRuntimeFilter(vf.group.get(), vf.table_col);
      }
      for (const auto& cf : composite_runtime_filters_) {
        std::vector<uint8_t> ci_bytes(cf.case_insensitive.begin(),
                                      cf.case_insensitive.end());
        w.iter->AddCompositeRuntimeFilter(cf.group.get(), cf.table_cols,
                                          ci_bytes);
      }
      if (const Status st = w.iter->GetStatus(); !st.ok()) {
        w.iter.reset();
        return st;
      }
      if (!w.iter->IsValid()) {
        w.iter.reset();
        continue;
      }
    }

    if (use_typed_fast_path && row_filter_ == nullptr && out->Empty()) {
      RETURN_IF_FAIL(FillTypedBatch(&*w.iter, &w.typed_batch, out, max_rows));
      if (!out->Empty()) {
        return true;
      }
      if (!w.iter->IsValid()) {
        const Status st = w.iter->GetStatus();
        w.iter.reset();
        if (!st.ok()) {
          return st;
        }
        continue;
      }
      // Fall through to row-by-row decode if typed decode declined a layout
      // while rows remain valid.
    } else if (use_typed_fast_path && row_filter_ != nullptr &&
               out->Size() < max_rows) {
      if (row_filter_->compile_decided_reject) {
        w.eof = true;
        return !out->Empty();
      }
      w.typed_chunk.Reset();
      const size_t remaining = max_rows - out->Size();
      RETURN_IF_FAIL(
          FillTypedBatch(&*w.iter, &w.typed_batch, &w.typed_chunk, remaining));
      if (!w.typed_chunk.Empty()) {
        const size_t n = w.typed_chunk.Size();
        RETURN_IF_FAIL(FilterChunkRows(w.typed_chunk, &w));
        if (w.filter_sel.size() == n && out->Empty()) {
          std::swap(*out, w.typed_chunk);
          w.typed_chunk.Reset();
          return true;
        }
        if (!w.filter_sel.empty()) {
          out->AppendGather(w.typed_chunk, w.filter_sel.data(),
                            w.filter_sel.size());
        }
        w.typed_chunk.Reset();
        if (!w.iter->IsValid()) {
          const Status st = w.iter->GetStatus();
          w.iter.reset();
          if (!st.ok()) {
            return st;
          }
        }
        if (out->Size() >= max_rows || out->Size() >= 512) {
          return true;
        }
        continue;
      }
      if (!w.iter->IsValid()) {
        const Status st = w.iter->GetStatus();
        w.iter.reset();
        if (!st.ok()) {
          return st;
        }
        continue;
      }
      // Fall through to row-by-row decode if typed decode declined a layout.
    }

    // Track initialization separately: a 0-column projection leaves
    // ColumnCount() == 0 across morsel transitions, so resetting on
    // ColumnCount() == 0 would wipe rows already collected from an earlier
    // morsel.
    if (!chunk_initialized && out->Empty()) {
      out->Reset(output_schema_, std::min(max_rows, kDefaultVectorSize));
      chunk_initialized = true;
    }
    const bool check_vf = !varchar_runtime_filters_.empty() &&
                          !w.iter->EnforcesVarcharRuntimeFilters();
    const bool check_cf = !composite_runtime_filters_.empty() &&
                          !w.iter->EnforcesCompositeRuntimeFilters();
    while (w.iter->IsValid() && out->Size() < max_rows) {
      const RowPosition position = w.iter->Position();
      Row row = *(*w.iter);
      if (const Status st = w.iter->GetStatus(); !st.ok()) {
        w.iter->DropPageLatch();
        out->Reset();
        return st;
      }
      ++(*w.iter);
      bool rejected = false;
      if (check_vf) {
        for (size_t vi = 0; vi < varchar_runtime_filters_.size(); ++vi) {
          const VarcharRuntimeFilterEntry& vf = varchar_runtime_filters_[vi];
          if (vf.output_col >= row.Count() || row[vf.output_col].IsNull() ||
              (row[vf.output_col].type == ValueType::kVarChar &&
               vf.group->RejectString(
                   row[vf.output_col].value.varchar_value))) {
            varchar_rejected.Add(vi);
            rejected = true;
            break;
          }
        }
      }
      if (!rejected && check_cf) {
        for (size_t ci = 0; ci < composite_runtime_filters_.size(); ++ci) {
          const CompositeRuntimeFilterEntry& cf =
              composite_runtime_filters_[ci];
          w.tuple_buf.clear();
          bool any_null = false;
          bool type_ok = true;
          for (size_t i = 0; i < cf.output_cols.size(); ++i) {
            const slot_t oc = cf.output_cols[i];
            if (oc >= row.Count() || row[oc].IsNull()) {
              any_null = true;
              break;
            }
            const Value& v = row[oc];
            if (v.type == ValueType::kInt64 || v.type == ValueType::kDate) {
              AppendTupleKeyInt64(&w.tuple_buf, v.value.int_value);
            } else if (v.type == ValueType::kVarChar) {
              AppendTupleKeyString(&w.tuple_buf, v.value.varchar_value,
                                   cf.case_insensitive[i]);
            } else {
              type_ok = false;
              break;
            }
          }
          if (any_null || (type_ok && cf.group->RejectString(w.tuple_buf))) {
            composite_rejected.Add(ci);
            rejected = true;
            break;
          }
        }
      }
      if (rejected) {
        continue;
      }
      if (row_filter_ != nullptr) {
        const int verdict = relational_detail::MatchScanFilterWorker(
            row, output_schema_, *row_filter_, *row_filter_programs_);
        if (verdict == 0) {
          continue;
        }
        if (verdict == 2) {
          w.iter->DropPageLatch();
          ASSIGN_OR_RETURN(bool, matched,
                           relational_detail::EvaluateConjunctsTolerant(
                               row_filter_conjuncts_,
                               [&](const Expression& e) -> StatusOr<Value> {
                                 return e->TryEvaluate(row, output_schema_);
                               }));
          if (!matched) {
            continue;
          }
        }
      }
      out->Append(std::move(row), position);
    }
    w.iter->DropPageLatch();
    if (const Status st = w.iter->GetStatus(); !st.ok()) {
      w.iter.reset();
      out->Reset();
      return st;
    }
    if (out->Size() >= max_rows) {
      return true;
    }
    if (!w.iter->IsValid()) {
      w.iter.reset();
    }
  }
}

void ParallelTableScanSource::DumpExplain(std::ostream& out, int indent) const {
  const std::string pad(static_cast<size_t>(std::max(0, indent)), ' ');
  if (table_ == nullptr) {
    out << pad << label_ << "\n";
    return;
  }
  if (explain_as_parallel_ || active_workers_ > 1 || row_filter_ != nullptr) {
    out << pad << "ParallelScan: " << table_->GetSchema().Name() << " ("
        << active_workers_ << " workers, " << morsels_.size() << " morsels)";
  } else {
    out << pad << "FullScan: " << table_->GetSchema().Name();
  }
  if (projection_.has_value()) {
    out << " columns=" << projection_->size() << "/"
        << table_->GetSchema().ColumnCount();
  }
  if (row_filter_ != nullptr) {
    out << " worker-filter";
  }
  if (!runtime_filters_.empty()) {
    out << " (runtime filter: " << runtime_filters_[0].group->Describe()
        << " on column " << runtime_filters_[0].table_col << ")";
  }
  out << "\n";
}

void ParallelTableScanSource::Explain(std::ostream& out, int indent) const {
  DumpExplain(out, indent);
}

FilterOp::FilterOp(Expression predicate, Schema input_schema)
    : predicate_(std::move(predicate)), input_schema_(std::move(input_schema)) {
  auto compiled = std::make_shared<SharedCompiledFilter>();
  if (predicate_) {
    compiled->conjunct_count = SplitConjuncts(predicate_).size();
  }
  if (predicate_ && predicate_->Type() == TypeTag::kConstantValue) {
    const Value& v = predicate_->AsConstantValue().GetValue();
    if (!v.IsNull() && v.Truthy()) {
      compiled->always_true = true;
    } else {
      compiled->always_false = true;
    }
  } else if (predicate_ && BytecodeEnabled()) {
    compiled->bytecode = BytecodeCompiler::Compile(
        predicate_, input_schema_, BytecodeCompiler::Context::kFilter);
    if (compiled->bytecode.has_value()) {
      std::vector<uint8_t> seen(input_schema_.ColumnCount(), 0);
      for (const BytecodeInstruction& inst :
           compiled->bytecode->Instructions()) {
        if (inst.opcode == BytecodeOp::kLoadColumn &&
            inst.operand < seen.size() && seen[inst.operand] == 0) {
          seen[inst.operand] = 1;
          compiled->referenced_cols.push_back(inst.operand);
        }
      }
    }
  }
  compiled_ = std::move(compiled);
  selection_ = std::make_unique<Selection>(predicate_, input_schema_, nullptr);
}

FilterOp::FilterOp(Expression predicate, Schema input_schema,
                   std::shared_ptr<const SharedCompiledFilter> compiled)
    : predicate_(std::move(predicate)),
      input_schema_(std::move(input_schema)),
      compiled_(std::move(compiled)) {}

std::unique_ptr<PipelineOperator> FilterOp::CloneForWorker() const {
  return std::unique_ptr<FilterOp>(
      new FilterOp(predicate_, input_schema_, compiled_));
}

Selection* FilterOp::EnsureSelection() {
  if (selection_ == nullptr) {
    selection_ =
        std::make_unique<Selection>(predicate_, input_schema_, nullptr);
  }
  return selection_.get();
}

Status FilterOp::ProcessInPlaceSelection(PipelineContext* /*ctx*/,
                                         DataChunk* chunk, bool* exhausted,
                                         bool* handled) {
  (void)exhausted;
  *handled = false;
  if (chunk->Empty()) {
    *handled = true;
    return Status::kSuccess;
  }
  const size_t n = chunk->Size();
  const bool matching_width =
      (chunk->ColumnCount() == input_schema_.ColumnCount());
  if (compiled_->always_false) {
    ++empty_batches_;
    if (selection_ != nullptr) {
      selection_->RecordEvaluated(n, 0);
    }
    chunk->SliceInPlace(0, 0);
    *handled = true;
    return Status::kSuccess;
  }
  if (compiled_->always_true && matching_width) {
    ++all_pass_batches_;
    if (selection_ != nullptr) {
      selection_->RecordEvaluated(n, n);
    }
    *handled = true;
    return Status::kSuccess;
  }
  const bool use_polar_router =
      PolarRouterEnabled() && compiled_->conjunct_count >= 2 &&
      compiled_->conjunct_count <= PolarAdaptiveRouter::kMaxPredicates;
  if (!compiled_->bytecode || !matching_width || use_polar_router) {
    return Status::kSuccess;
  }
  if (!chunk->HasSelection()) {
    StatusOr<ColumnVector> batch =
        compiled_->bytecode->TryEvaluateBatch(*chunk);
    if (!batch.HasValue()) {
      return Status::kSuccess;
    }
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
    *handled = true;
    if (selection_vector_.empty()) {
      ++empty_batches_;
      chunk->SliceInPlace(0, 0);
      return Status::kSuccess;
    }
    if (selection_vector_.size() == n) {
      ++all_pass_batches_;
      return Status::kSuccess;
    }
    chunk->SetSelection(selection_vector_);
    return Status::kSuccess;
  }

  // Evaluate directly on the already-active SelectionVector without copying
  // columns (only referencing surviving physical indices).
  if (!compiled_->bytecode->FastInterpretable()) {
    return Status::kSuccess;
  }
  const std::span<const uint32_t> sel = chunk->Selection();
  const size_t phys_n = chunk->PhysicalSize();
  const size_t ncols = chunk->ColumnCount();
  if (sel_col_views_.size() < ncols) {
    sel_col_views_.resize(ncols);
    sel_null_bufs_.resize(ncols);
    sel_sv_bufs_.resize(ncols);
  }
  bool views_ok = true;
  for (uint16_t c : compiled_->referenced_cols) {
    if (c >= ncols) {
      views_ok = false;
      break;
    }
    const ColumnVector& col = chunk->ColumnAt(c);
    if (col.IsHeterogeneous() || col.Size() != phys_n) {
      views_ok = false;
      break;
    }
    if (col.Type() == ValueType::kVarChar &&
        (col.HasMixedCollation() ||
         col.ColumnCollation() != Collation::kNone)) {
      views_ok = false;
      break;
    }
    BytecodeColumnView view{};
    view.type = col.Type();
    view.is_unsigned = col.IsUnsigned();
    view.is_uniform = true;
    if (col.Type() == ValueType::kNull) {
      view.has_null = true;
      view.encoding = BytecodeColumnView::Encoding::kConstant;
      view.const_is_null = true;
      sel_col_views_[c] = view;
      continue;
    }
    bool any_null_word = false;
    for (uint64_t w : col.NullBitmap()) {
      if (w != 0) {
        any_null_word = true;
        break;
      }
    }
    if (any_null_word) {
      auto& nbuf = sel_null_bufs_[c];
      if (nbuf.size() < phys_n) {
        nbuf.resize(phys_n, 0);
      }
      bool any_sel_null = false;
      for (uint32_t r : sel) {
        const uint8_t is_n = col.IsNull(r) ? 1U : 0U;
        nbuf[r] = is_n;
        any_sel_null |= (is_n != 0U);
      }
      if (any_sel_null) {
        view.has_null = true;
        view.nulls = nbuf.data();
      }
    }
    switch (col.Type()) {
      case ValueType::kInt64:
      case ValueType::kDate:
        if (col.IntegerData().size() < phys_n) {
          views_ok = false;
        } else {
          view.ints = col.IntegerData().data();
        }
        break;
      case ValueType::kDouble:
        if (col.DoubleData().size() < phys_n) {
          views_ok = false;
        } else {
          view.doubles = col.DoubleData().data();
        }
        break;
      case ValueType::kVarChar:
        if (col.StringData().size() < phys_n) {
          views_ok = false;
        } else {
          auto& svbuf = sel_sv_bufs_[c];
          if (svbuf.size() < phys_n) {
            svbuf.resize(phys_n);
          }
          const auto& strs = col.StringData();
          for (uint32_t r : sel) {
            svbuf[r] = strs[r];
          }
          view.strings = svbuf.data();
        }
        break;
      default:
        views_ok = false;
        break;
    }
    if (!views_ok) {
      break;
    }
    sel_col_views_[c] = view;
  }
  if (!views_ok) {
    return Status::kSuccess;
  }
  sel_sink_nulls_.clear();
  sel_sink_ints_.clear();
  sel_sink_doubles_.clear();
  sel_sink_strings_.clear();
  sel_sink_fallback_.clear();
  BytecodeColumnSink sink{
      .initial_rows = 0,
      .type = ValueType::kNull,
      .is_uniform = true,
      .is_unsigned = false,
      .is_interval = false,
      .has_null = false,
      .may_borrow_constant_strings = false,
      .nulls = &sel_sink_nulls_,
      .ints = &sel_sink_ints_,
      .doubles = &sel_sink_doubles_,
      .strings = &sel_sink_strings_,
      .fallback = &sel_sink_fallback_,
  };
  Status eval_err = Status::kSuccess;
  const auto st = compiled_->bytecode->TryEvaluateColumnarBatch(
      std::span<const BytecodeColumnView>(sel_col_views_.data(), ncols),
      sel.data(), n, &sink, &eval_err);
  if (st == BytecodeProgram::FastEval::kError) {
    return eval_err;
  }
  if (st != BytecodeProgram::FastEval::kDone) {
    return Status::kSuccess;
  }
  selection_vector_.clear();
  selection_vector_.reserve(n);
  const bool check_null = sink.has_null && sel_sink_nulls_.size() >= n;
  if (!sink.is_uniform) {
    for (size_t i = 0; i < n; ++i) {
      if (i < sel_sink_fallback_.size() && sel_sink_fallback_[i].Truthy()) {
        selection_vector_.push_back(sel[i]);
      }
    }
  } else if (sink.type == ValueType::kInt64) {
    for (size_t i = 0; i < n; ++i) {
      if ((!check_null || sel_sink_nulls_[i] == 0) && sel_sink_ints_[i] != 0) {
        selection_vector_.push_back(sel[i]);
      }
    }
  } else if (sink.type == ValueType::kDouble) {
    for (size_t i = 0; i < n; ++i) {
      if ((!check_null || sel_sink_nulls_[i] == 0) &&
          sel_sink_doubles_[i] != 0.0) {
        selection_vector_.push_back(sel[i]);
      }
    }
  } else if (sink.type != ValueType::kNull) {
    for (size_t i = 0; i < n; ++i) {
      if (!check_null || sel_sink_nulls_[i] == 0) {
        selection_vector_.push_back(sel[i]);
      }
    }
  }
  if (selection_ != nullptr) {
    selection_->RecordEvaluated(n, selection_vector_.size());
  }
  *handled = true;
  if (selection_vector_.empty()) {
    ++empty_batches_;
    chunk->SliceInPlace(0, 0);
    return Status::kSuccess;
  }
  if (selection_vector_.size() == n) {
    ++all_pass_batches_;
    return Status::kSuccess;
  }
  chunk->SetSelection(selection_vector_);
  return Status::kSuccess;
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
  if (compiled_->always_false) {
    ++empty_batches_;
    if (selection_ != nullptr) {
      selection_->RecordEvaluated(n, 0);
    }
    return Status::kSuccess;
  }
  if (compiled_->always_true && matching_width) {
    *passed_through = true;
    ++all_pass_batches_;
    if (selection_ != nullptr) {
      selection_->RecordEvaluated(n, n);
    }
    return Status::kSuccess;
  }
  const bool use_polar_router =
      PolarRouterEnabled() && compiled_->conjunct_count >= 2 &&
      compiled_->conjunct_count <= PolarAdaptiveRouter::kMaxPredicates;
  if (compiled_->bytecode && matching_width && !use_polar_router) {
    StatusOr<ColumnVector> batch = compiled_->bytecode->TryEvaluateBatch(input);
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
  Selection* sel = EnsureSelection();
  sel->AppendSelected(input, output);
  if (sel->GetStatus() != Status::kSuccess) {
    return sel->GetStatus();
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
      input_schema_(std::move(input_schema)) {
  auto compiled = std::make_shared<SharedCompiledProject>();
  bool direct_ok = !expressions_.empty();
  for (const NamedExpression& named : expressions_) {
    if (!named.expression ||
        named.expression->Type() != TypeTag::kColumnValue) {
      direct_ok = false;
      break;
    }
    const int slot =
        input_schema_.Offset(named.expression->AsColumnValue().GetColumnName());
    if (slot < 0) {
      direct_ok = false;
      break;
    }
    compiled->direct_cols.push_back(static_cast<size_t>(slot));
  }
  if (direct_ok) {
    compiled->is_direct = true;
  } else {
    compiled->direct_cols.clear();
    auto explain_proj =
        std::make_shared<Projection>(expressions_, input_schema_, nullptr);
    if (BytecodeEnabled() && explain_proj->CseUseCounts().empty()) {
      compiled->bytecodes.reserve(expressions_.size());
      bool all_ok = !expressions_.empty();
      for (const NamedExpression& named : expressions_) {
        std::optional<BytecodeProgram> bc =
            BytecodeCompiler::Compile(named.expression, input_schema_);
        if (!bc.has_value()) {
          all_ok = false;
        }
        compiled->bytecodes.push_back(std::move(bc));
      }
      compiled->all_bytecode_direct = all_ok;
    }
    compiled->explain_projection = std::move(explain_proj);
  }
  compiled_ = std::move(compiled);
}

ProjectOp::ProjectOp(std::vector<NamedExpression> expressions,
                     Schema input_schema,
                     std::shared_ptr<const SharedCompiledProject> compiled)
    : expressions_(std::move(expressions)),
      input_schema_(std::move(input_schema)),
      compiled_(std::move(compiled)) {}

std::unique_ptr<PipelineOperator> ProjectOp::CloneForWorker() const {
  return std::unique_ptr<ProjectOp>(
      new ProjectOp(expressions_, input_schema_, compiled_));
}

Projection* ProjectOp::EnsureProjection() {
  if (projection_ == nullptr) {
    projection_ =
        std::make_unique<Projection>(expressions_, input_schema_, nullptr);
  }
  return projection_.get();
}

Status ProjectOp::Process(PipelineContext* /*ctx*/, const DataChunk& input,
                          DataChunk* output, bool* exhausted) {
  (void)exhausted;
  output->Reset();
  if (input.Empty()) {
    return Status::kSuccess;
  }
  if (compiled_->is_direct && input.HasLayout(input_schema_) &&
      input.Size() <= std::numeric_limits<uint32_t>::max()) {
    RETURN_IF_FAIL(Transaction::CheckThreadStatementTimeout());
    direct_selection_.resize(input.Size());
    for (size_t i = 0; i < input.Size(); ++i) {
      direct_selection_[i] = static_cast<uint32_t>(i);
    }
    output->AppendGatherProjected(input, direct_selection_.data(),
                                  direct_selection_.size(),
                                  compiled_->direct_cols);
    return Status::kSuccess;
  }
  if (compiled_->all_bytecode_direct && !input.HasSelection() &&
      input.Size() < JitDefaultThresholdRows()) {
    RETURN_IF_FAIL(Transaction::CheckThreadStatementTimeout());
    std::vector<ColumnVector> cols;
    cols.reserve(compiled_->bytecodes.size());
    std::vector<const ColumnVector*> sources;
    sources.reserve(compiled_->bytecodes.size());
    for (const std::optional<BytecodeProgram>& program : compiled_->bytecodes) {
      ASSIGN_OR_RETURN(ColumnVector, col, program->TryEvaluateBatch(input));
      cols.push_back(std::move(col));
      sources.push_back(&cols.back());
    }
    output->Reserve(input.Size());
    for (size_t r = 0; r < input.Size(); ++r) {
      output->AppendRowFromColumns(sources, r, input.PositionAt(r));
    }
    return Status::kSuccess;
  }
  output->Reserve(input.Size());
  Projection* proj = EnsureProjection();
  proj->ProjectChunk(input, output);
  if (proj->GetStatus() != Status::kSuccess) {
    return proj->GetStatus();
  }
  return Status::kSuccess;
}

void ProjectOp::DumpExplain(std::ostream& out, int indent) const {
  if (compiled_ != nullptr && compiled_->explain_projection != nullptr) {
    compiled_->explain_projection->DumpHeader(out, indent,
                                              /*leading_indent=*/true);
    out << "\n";
  } else if (projection_ != nullptr) {
    projection_->DumpHeader(out, indent, /*leading_indent=*/true);
    out << "\n";
  } else {
    out << std::string(static_cast<size_t>(std::max(0, indent)), ' ')
        << "Projection: [";
    for (size_t i = 0; i < expressions_.size(); ++i) {
      if (i > 0) {
        out << ", ";
      }
      out << expressions_[i];
    }
    out << "]\n";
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
      !::tinylamb::platform::EnvTruthy("TINYLAMB_DISABLE_STAGE_JIT") &&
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

Status LimitOp::ProcessInPlaceSelection(PipelineContext* /*ctx*/,
                                        DataChunk* chunk, bool* exhausted,
                                        bool* handled) {
  *handled = true;
  if (has_limit_ && emitted_ >= limit_) {
    early_stop_ = true;
    *exhausted = true;
    chunk->SliceInPlace(0, 0);
    return Status::kSuccess;
  }
  const size_t in_rows = chunk->Size();
  size_t start = 0;
  if (skipped_ < offset_) {
    const size_t need_skip = offset_ - skipped_;
    if (in_rows <= need_skip) {
      skipped_ += in_rows;
      consumed_rows_ += in_rows;
      chunk->SliceInPlace(0, 0);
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
  if (start != 0 || take != in_rows) {
    chunk->SliceInPlace(start, take);
  }
  consumed_rows_ += take;
  emitted_ += take;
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
  if (input.Empty()) {
    return Status::kSuccess;
  }
  output->Reserve(input.Size());
  std::optional<size_t> last_in_chunk;
  for (size_t r = 0; r < input.Size(); ++r) {
    const bool duplicate =
        last_in_chunk.has_value()
            ? AdjacentChunkRowsEqual(input, *last_in_chunk, r)
            : (have_prev_ && RowEqualsChunkRow(prev_, input, r));
    if (!duplicate) {
      output->AppendFrom(input, r);
      last_in_chunk = r;
      have_prev_ = true;
    }
  }
  if (last_in_chunk.has_value()) {
    prev_ = input.RowAt(*last_in_chunk);
  }
  return Status::kSuccess;
}

}  // namespace tinylamb
