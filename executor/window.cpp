/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "executor/window.hpp"

#include <algorithm>
#include <cassert>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <memory>
#include <ostream>
#include <string>
#include <utility>
#include <vector>

#include "common/constants.hpp"
#include "common/status_or.hpp"
#include "database/transaction_context.hpp"
#include "executor/data_chunk.hpp"
#include "executor/detail/expression_eval.hpp"
#include "executor/detail/window_eval.hpp"
#include "executor/executor_base.hpp"
#include "expression/expression.hpp"
#include "expression/named_expression.hpp"
#include "expression/window_function_expression.hpp"
#include "page/row_position.hpp"
#include "transaction/transaction.hpp"
#include "type/row.hpp"
#include "type/schema.hpp"
#include "type/type.hpp"
#include "type/value.hpp"

namespace tinylamb {

WindowExecutor::WindowExecutor(TransactionContext& context, Executor child,
                               Schema schema,
                               std::vector<NamedExpression> outputs)
    : WindowExecutor(context, std::move(child), std::move(schema),
                     std::move(outputs), Options{}) {}

WindowExecutor::WindowExecutor(TransactionContext& context, Executor child,
                               Schema schema,
                               std::vector<NamedExpression> outputs,
                               Options options)
    : context_(context),
      child_(std::move(child)),
      schema_(std::move(schema)),
      outputs_(std::move(outputs)),
      options_(options) {
  // The spill shape may only split the input where every call agrees, because
  // a row's file is chosen from that one key: a partition of a call with a
  // different PARTITION BY could otherwise be cut in half.
  spill_enabled_ = options_.memory_budget_bytes != 0 &&
                   options_.spill_partition_count > 0 && child_ != nullptr &&
                   SharedPartitionKey() != nullptr;
}

StatusOr<Schema> WindowExecutor::InputSchema() const {
  // The output schema appends one column per call; strip those suffix columns
  // to recover the schema the calls resolve against. Check before subtracting:
  // ColumnCount() is unsigned, so a schema narrower than the call list would
  // wrap into a gigantic reserve() instead of a clean error.
  if (schema_.ColumnCount() < outputs_.size()) {
    return StatusError(StatusCode::kInvalidArgument,
                       "window output schema is narrower than its calls");
  }
  const size_t input_width = schema_.ColumnCount() - outputs_.size();
  std::vector<Column> input_columns;
  input_columns.reserve(input_width);
  for (size_t i = 0; i < input_width; ++i) {
    input_columns.push_back(schema_.GetColumn(i));
  }
  return Schema{schema_.Name(), std::move(input_columns)};
}

const std::vector<Expression>* WindowExecutor::SharedPartitionKey() const {
  std::vector<const WindowFunctionCallExpression*> calls;
  calls.reserve(outputs_.size());
  for (const NamedExpression& item : outputs_) {
    if (item.expression == nullptr ||
        item.expression->Type() != TypeTag::kWindowFunctionExp) {
      return nullptr;
    }
    calls.push_back(&item.expression->AsWindowFunctionCallExpression());
  }
  return relational_detail::FindSharedPartitionKey(calls);
}

bool WindowExecutor::ComputeColumns() {
  StatusOr<Schema> input_schema_or = InputSchema();
  if (!input_schema_or.HasValue()) {
    return FailWith(input_schema_or.GetStatus());
  }
  const Schema input_schema = input_schema_or.MoveValue();
  const relational_detail::CteMap empty_ctes;
  const size_t begin = appended_columns_;
  if (begin >= outputs_.size()) {
    return true;
  }
  std::vector<const WindowFunctionCallExpression*> calls;
  calls.reserve(outputs_.size() - begin);
  for (size_t i = begin; i < outputs_.size(); ++i) {
    const NamedExpression& item = outputs_[i];
    if (item.expression == nullptr ||
        item.expression->Type() != TypeTag::kWindowFunctionExp) {
      return FailWith(
          Status(StatusCode::kUnknown, "window output is not a window call"));
    }
    calls.push_back(&item.expression->AsWindowFunctionCallExpression());
  }
  // One batch pass shares the partition/order layout among calls with the
  // same shape instead of regrouping and re-sorting rows once per call.
  std::vector<std::vector<Value>> computed;
  const Status status = relational_detail::ComputeWindowColumns(
      context_, calls, rows_, input_schema, nullptr, empty_ctes, &computed);
  if (status != Status::kSuccess) {
    return FailWith(status);
  }
  if (computed.size() != calls.size()) {
    return FailWith(
        Status(StatusCode::kUnknown, "window output width mismatch"));
  }
  for (std::vector<Value>& column : computed) {
    if (column.size() != rows_.size()) {
      return FailWith(
          Status(StatusCode::kUnknown, "window output width mismatch"));
    }
  }
  size_t append_iter = 0;
  for (std::vector<Value>& column : computed) {
    for (size_t i = 0; i < rows_.size(); ++i) {
      if ((append_iter++ & 4095U) == 0) {
        if (const Status st = Transaction::CheckThreadStatementTimeout();
            st != Status::kSuccess) {
          return FailWith(st);
        }
      }
      rows_[i].values_.push_back(std::move(column[i]));
    }
  }
  appended_columns_ = outputs_.size();
  return true;
}

bool WindowExecutor::EnsureComputed() {
  if (computed_) {
    return true;
  }
  if (child_ == nullptr) {
    computed_ = true;
    return true;
  }
  // Drain first: window functions observe whole partitions, so evaluation
  // cannot stream. A child that fails mid-drain leaves nothing behind. A
  // retry after a window-call failure skips the drain: the child is already
  // exhausted and rows_ holds the partially extended input.
  if (!buffered_input_ready_) {
    DataChunk batch;
    while (child_->NextBatch(&batch) != 0) {
      if (const Status st = Transaction::CheckThreadStatementTimeout();
          st != Status::kSuccess) {
        decltype(rows_){}.swap(rows_);
        resident_charge_.ReleaseAll();
        return FailWith(st);
      }
      // No reserve: reserve(size()+batch) exhausts capacity every batch and
      // copies all buffered rows; push_back growth is already amortized.
      for (size_t i = 0; i < batch.Size(); ++i) {
        Row row = batch.RowAt(i);
        if (!resident_charge_.TryAdd(EstimateRowBytes(row))) {
          decltype(rows_){}.swap(rows_);
          resident_charge_.ReleaseAll();
          return FailWith(
              StatusError(StatusCode::kMemoryLimitExceeded,
                          "window buffered input exceeds query memory budget"));
        }
        rows_.push_back(std::move(row));
      }
    }
    if (child_->GetStatus() != Status::kSuccess) {
      decltype(rows_){}.swap(rows_);
      resident_charge_.ReleaseAll();
      FailWithChildOf(*child_);
      return false;
    }
    peak_resident_rows_ = std::max(peak_resident_rows_, rows_.size());
    buffered_input_ready_ = true;
  }
  if (!ComputeColumns()) {
    return false;
  }
  // Only mark computed after every call succeeded: a later Next() must not
  // replay the partially extended rows_ (they would be missing output
  // columns).
  computed_ = true;
  return true;
}

bool WindowExecutor::DrainIntoSpills(
    const std::vector<Expression>& partition_by) {
  const size_t files = std::max<size_t>(1, options_.spill_partition_count);
  spills_.resize(files);
  StatusOr<Schema> input_schema_or = InputSchema();
  if (!input_schema_or.HasValue()) {
    return FailWith(input_schema_or.GetStatus());
  }
  const Schema input_schema = input_schema_or.MoveValue();
  const relational_detail::CteMap empty_ctes;
  DataChunk batch;
  while (child_->NextBatch(&batch) != 0) {
    if (const Status st = Transaction::CheckThreadStatementTimeout();
        st != Status::kSuccess) {
      return FailWith(st);
    }
    for (size_t i = 0; i < batch.Size(); ++i) {
      const Row row = batch.RowAt(i);
      std::vector<Value> key;
      key.reserve(partition_by.size());
      relational_detail::Scope scope;
      scope.row = &row;
      scope.schema = &input_schema;
      for (const Expression& term : partition_by) {
        StatusOr<Value> value = relational_detail::TryEvaluate(
            term, scope, nullptr, context_, empty_ctes);
        if (!value.HasValue()) {
          FailWith(value.GetStatus());
          return false;
        }
        key.push_back(value.MoveValue());
      }
      Status appended =
          spills_[relational_detail::WindowPartitionKeyHash(key) % files]
              .Append(row);
      if (appended != Status::kSuccess) {
        FailWith(appended);
        return false;
      }
    }
  }
  if (child_->GetStatus() != Status::kSuccess) {
    FailWithChildOf(*child_);
    return false;
  }
  size_t file_iter = 0;
  for (SpillFile& file : spills_) {
    if ((file_iter++ & 4095U) == 0) {
      if (const Status st = Transaction::CheckThreadStatementTimeout();
          st != Status::kSuccess) {
        FailWith(st);
        return false;
      }
    }
    if (file.Empty()) {
      continue;
    }
    Status finished = file.FinishWriting();
    if (finished != Status::kSuccess) {
      FailWith(finished);
      return false;
    }
    ++spill_file_count_;
  }
  return true;
}

bool WindowExecutor::NextChunk() {
  // A false return must be sticky: callers are allowed to keep pulling after
  // the end (a materializing parent retries with an empty batch), and rewinding
  // read_offset_ here would replay the chunk that is still in rows_ forever.
  if (exhausted_) {
    return false;
  }
  if (schema_.ColumnCount() < outputs_.size()) {
    exhausted_ = true;
    return FailWith(
        StatusError(StatusCode::kInvalidArgument,
                    "window output schema is narrower than its calls"));
  }
  if (!spill_enabled_) {
    if (buffered_done_) {
      exhausted_ = true;
      return false;
    }
    if (!EnsureComputed()) {
      // Leave buffered_done_ false: EnsureComputed's documented retry path
      // resumes from appended_columns_ instead of duplicating columns.
      return false;
    }
    buffered_done_ = true;
    peak_resident_rows_ = std::max(peak_resident_rows_, rows_.size());
    if (rows_.empty()) {
      exhausted_ = true;
      return false;
    }
    read_offset_ = 0;
    return true;
  }
  // Partitioned spill: every partition is whole inside one file, so each file
  // is self-contained. One file resident at a time is the memory bound.
  if (!drained_) {
    const std::vector<Expression>* partition_by = SharedPartitionKey();
    if (partition_by == nullptr || !DrainIntoSpills(*partition_by)) {
      // A file choice needs the shared key; without it there is no safe split.
      drained_ = true;
      next_spill_ = spills_.size();
      rows_.clear();
      exhausted_ = true;
      return false;
    }
    drained_ = true;
  }
  // Release the previous spill chunk's memory and budget charge before reading
  // the next file so at most one partition file is resident at a time.
  decltype(rows_){}.swap(rows_);
  resident_charge_.ReleaseAll();
  while (next_spill_ < spills_.size()) {
    if (const Status st = Transaction::CheckThreadStatementTimeout();
        st != Status::kSuccess) {
      next_spill_ = spills_.size();
      decltype(rows_){}.swap(rows_);
      resident_charge_.ReleaseAll();
      exhausted_ = true;
      return FailWith(st);
    }
    SpillFile& file = spills_[next_spill_++];
    if (file.Empty()) {
      continue;
    }
    StatusOr<SpillFile::RowReader> reader_or = file.OpenRowReader();
    if (!reader_or.HasValue()) {
      FailWith(reader_or.GetStatus());
      next_spill_ = spills_.size();
      exhausted_ = true;
      return false;
    }
    SpillFile::RowReader reader = reader_or.MoveValue();
    QueryMemoryCharge chunk_charge;
    Row row;
    bool has_row = false;
    size_t row_iter = 0;
    while (true) {
      if ((row_iter++ & 4095U) == 0) {
        if (const Status st = Transaction::CheckThreadStatementTimeout();
            st != Status::kSuccess) {
          chunk_charge.ReleaseAll();
          next_spill_ = spills_.size();
          decltype(rows_){}.swap(rows_);
          exhausted_ = true;
          return FailWith(st);
        }
      }
      const Status next_st = reader.Next(&row, &has_row);
      if (next_st != Status::kSuccess) {
        chunk_charge.ReleaseAll();
        next_spill_ = spills_.size();
        decltype(rows_){}.swap(rows_);
        exhausted_ = true;
        return FailWith(next_st);
      }
      if (!has_row) {
        break;
      }
      if (!chunk_charge.TryAdd(EstimateRowBytes(row))) {
        chunk_charge.ReleaseAll();
        next_spill_ = spills_.size();
        decltype(rows_){}.swap(rows_);
        exhausted_ = true;
        return FailWith(
            StatusError(StatusCode::kMemoryLimitExceeded,
                        "window spill partition exceeds query memory budget"));
      }
      rows_.push_back(std::move(row));
    }
    if (rows_.empty()) {
      continue;
    }
    resident_charge_ = std::move(chunk_charge);
    appended_columns_ = 0;
    peak_resident_rows_ = std::max(peak_resident_rows_, rows_.size());
    if (!ComputeColumns()) {
      // A failure poisons the chunk: do not let a later Next() skip to the
      // next file and emit rows after an error.
      next_spill_ = spills_.size();
      decltype(rows_){}.swap(rows_);
      resident_charge_.ReleaseAll();
      exhausted_ = true;
      return false;
    }
    read_offset_ = 0;
    return true;
  }
  exhausted_ = true;
  return false;
}

size_t WindowExecutor::NextBatch(DataChunk* destination, size_t max_rows) {
  if (destination == nullptr || max_rows == 0) {
    return 0;
  }
  destination->Reset();
  if (!ok()) {
    return 0;
  }
  if (read_offset_ >= rows_.size() && !NextChunk()) {
    return 0;
  }
  const size_t count = std::min(max_rows, rows_.size() - read_offset_);
  destination->Reset(schema_, count);
  for (size_t i = 0; i < count; ++i) {
    if ((i & 4095U) == 0) {
      if (const Status st = Transaction::CheckThreadStatementTimeout();
          st != Status::kSuccess) {
        destination->Reset();
        exhausted_ = true;
        decltype(rows_){}.swap(rows_);
        resident_charge_.ReleaseAll();
        FailWith(st);
        return 0;
      }
    }
    destination->Append(rows_[read_offset_ + i], RowPosition());
  }
  read_offset_ += count;
  return count;
}

void WindowExecutor::Dump(std::ostream& o, int indent) const {
  // Executors print no leading indent of their own: the parent emits the
  // child prefix (see LimitExecutor::Dump).
  o << "WindowExecutor(outputs=" << outputs_.size();
  if (spill_enabled_) {
    o << ", spill=partitioned, partitions=" << spills_.size()
      << ", resident-rows=" << peak_resident_rows_;
  }
  o << ")\n";
  if (child_ != nullptr) {
    o << Indent(static_cast<size_t>(indent) + 2);
    child_->Dump(o, indent + 2);
  }
}

void WindowExecutor::Explain(std::ostream& o, int indent) const {
  Dump(o, indent);
}

}  // namespace tinylamb
