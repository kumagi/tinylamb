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

#include "executor/full_scan.hpp"

#include <algorithm>
#include <array>
#include <bit>
#include <cmath>
#include <cstddef>
#include <limits>
#include <ostream>
#include <utility>

#include "common/platform/process.hpp"
#include "executor/data_chunk.hpp"
#include "expression/binary_expression.hpp"
#include "expression/column_value.hpp"
#include "expression/function_call_expression.hpp"
#include "table/full_scan_iterator.hpp"
#include "table/lstable_bridge.hpp"
#include "table/table.hpp"
#include "table/tlcs_file.hpp"
#include "transaction/transaction.hpp"
#include "type/vector.hpp"

namespace tinylamb {

namespace {

struct BatchedRejectCounts {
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

bool CanDecodeTypedScan(const Schema& schema,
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

}  // namespace

bool TryExtractCosineRangeFilter(const Expression& expr, const Schema& schema,
                                 CosineRangeFilter* out) {
  if (expr == nullptr || out == nullptr) {
    return false;
  }
  std::vector<Expression> stack;
  stack.push_back(expr);
  const Row empty_row;
  const Schema empty_schema("", {});
  while (!stack.empty()) {
    Expression cur = std::move(stack.back());
    stack.pop_back();
    if (cur == nullptr || cur->NodeKind() != TypeTag::kBinaryExp) {
      continue;
    }
    const auto* bin = dynamic_cast<const BinaryExpression*>(cur.get());
    if (bin == nullptr) {
      continue;
    }
    if (bin->Op() == BinaryOperation::kAnd) {
      if (bin->Right() != nullptr) {
        stack.push_back(bin->Right());
      }
      if (bin->Left() != nullptr) {
        stack.push_back(bin->Left());
      }
      continue;
    }
    Expression func_expr;
    Expression thresh_expr;
    bool strict_less = false;
    if (bin->Op() == BinaryOperation::kLessThan ||
        bin->Op() == BinaryOperation::kLessThanEquals) {
      func_expr = bin->Left();
      thresh_expr = bin->Right();
      strict_less = (bin->Op() == BinaryOperation::kLessThan);
    } else if (bin->Op() == BinaryOperation::kGreaterThan ||
               bin->Op() == BinaryOperation::kGreaterThanEquals) {
      func_expr = bin->Right();
      thresh_expr = bin->Left();
      strict_less = (bin->Op() == BinaryOperation::kGreaterThan);
    } else {
      continue;
    }
    if (func_expr == nullptr || thresh_expr == nullptr ||
        func_expr->NodeKind() != TypeTag::kFunctionCallExp) {
      continue;
    }
    const auto* fn =
        dynamic_cast<const FunctionCallExpression*>(func_expr.get());
    if (fn == nullptr || fn->FuncName() != "cosine_distance" ||
        fn->Args().size() != 2) {
      continue;
    }
    if (!thresh_expr->TouchedColumns().empty()) {
      continue;
    }
    StatusOr<Value> thresh_or =
        thresh_expr->TryEvaluate(empty_row, empty_schema);
    if (!thresh_or.HasValue() || thresh_or.Value().IsNull()) {
      continue;
    }
    const Value& tv = thresh_or.Value();
    double threshold = 0.0;
    if (tv.type == ValueType::kDouble) {
      threshold = tv.value.double_value;
    } else if (tv.type == ValueType::kInt64) {
      threshold =
          tv.IsUnsigned()
              ? static_cast<double>(static_cast<uint64_t>(tv.value.int_value))
              : static_cast<double>(tv.value.int_value);
    } else {
      continue;
    }
    if (std::isnan(threshold)) {
      continue;
    }
    const Expression& arg0 = fn->Args()[0];
    const Expression& arg1 = fn->Args()[1];
    if (arg0 == nullptr || arg1 == nullptr) {
      continue;
    }
    const ColumnValue* col_val = nullptr;
    Expression vec_expr;
    if (arg0->NodeKind() == TypeTag::kColumnValue &&
        arg1->TouchedColumns().empty()) {
      col_val = dynamic_cast<const ColumnValue*>(arg0.get());
      vec_expr = arg1;
    } else if (arg1->NodeKind() == TypeTag::kColumnValue &&
               arg0->TouchedColumns().empty()) {
      col_val = dynamic_cast<const ColumnValue*>(arg1.get());
      vec_expr = arg0;
    } else {
      continue;
    }
    if (col_val == nullptr || vec_expr == nullptr) {
      continue;
    }
    const int offset = schema.Offset(col_val->GetColumnName());
    if (offset < 0 || std::cmp_greater_equal(offset, schema.ColumnCount())) {
      continue;
    }
    const auto schema_col = static_cast<slot_t>(offset);
    const Column& col_def = schema.GetColumn(schema_col);
    if (!col_def.IsVector()) {
      continue;
    }
    StatusOr<Value> vec_or = vec_expr->TryEvaluate(empty_row, empty_schema);
    if (!vec_or.HasValue() || vec_or.Value().IsNull() ||
        !vec_or.Value().IsVector()) {
      continue;
    }
    uint16_t dim = 0;
    std::vector<float> query;
    if (!DecodeVectorPayload(vec_or.Value().value.varchar_value, &dim, &query)
             .ok()) {
      continue;
    }
    if (dim != col_def.VectorDimension()) {
      continue;
    }
    out->schema_col = schema_col;
    out->query = std::move(query);
    out->threshold = threshold;
    out->strict_less = strict_less;
    return true;
  }
  return false;
}

void FullScan::SetVectorRangeFilter(slot_t table_col, std::vector<float> query,
                                    double threshold, bool strict_less) {
  std::scoped_lock lock(state_mutex_);
  if (started_) {
    return;
  }
  UseRowIterator();
  vector_range_filter_ = VectorRangeFilter{
      .table_col = table_col,
      .query = std::move(query),
      .threshold = threshold,
      .strict_less = strict_less,
  };
}

FullScan::FullScan(Transaction& txn, const Table& table, size_t max_rows,
                   bool lock_rows, bool wait_for_write_intent,
                   std::optional<ColumnName> clustered_order,
                   std::optional<std::vector<slot_t>> projection)
    : txn_(&txn),
      table_(&table),
      typed_batch_scan_(txn.IsReadOnly() && !lock_rows &&
                        CanDecodeTypedScan(table.GetSchema(), projection)),
      iter_([&]() {
        TableScanOptions options;
        options.lock_rows = lock_rows;
        options.wait_for_write_intent = wait_for_write_intent;
        options.projection = projection;
        options.typed_batches_only = typed_batch_scan_;
        return table_->BeginFullScan(txn, options);
      }()),
      max_rows_(max_rows),
      lock_rows_(lock_rows),
      output_schema_([&]() {
        if (!projection.has_value()) {
          return table.GetSchema();
        }
        std::vector<Column> columns;
        columns.reserve(projection->size());
        for (const slot_t slot : *projection) {
          columns.push_back(table.GetSchema().GetColumn(slot));
        }
        return Schema(table.GetSchema().Name(), std::move(columns));
      }()),
      projection_(std::move(projection)),
      clustered_order_(std::move(clustered_order)) {}

void FullScan::UseRowIterator() {
  if (typed_batch_scan_) {
    // The typed cursor has not been consumed when a filter is attached.
    iter_.DropPageLatch();
    TableScanOptions options;
    options.projection = projection_;
    iter_ = table_->BeginFullScan(*txn_, options);
    typed_batch_scan_ = false;
  }
}

bool FullScan::AttachRuntimeFilter(
    const std::shared_ptr<const RuntimeFilterGroup>& group, slot_t column,
    ValueType type) {
  std::scoped_lock lock(state_mutex_);
  if (started_ || group == nullptr || group->empty()) {
    return false;
  }
  slot_t table_column = column;
  if (projection_.has_value()) {
    if (column >= projection_->size()) {
      return false;
    }
    table_column = (*projection_)[column];
  }
  const Schema& schema = table_->GetSchema();
  if (table_column >= schema.ColumnCount()) {
    return false;
  }
  // The filter is built over the build side's int64 key domain. A DATE column
  // holds days-since-epoch in the same field, so the two share the bit domain
  // but not the comparison domain: refuse a type mismatch rather than prune on
  // incomparable values. A group that rejects unconditionally has no domain to
  // match, so the build side's type (unknown when it had no comparable key at
  // all) does not constrain the binding.
  const ValueType declared = schema.GetColumn(table_column).Type();
  if (declared == ValueType::kVarChar) {
    if (!group->HasStringFilter() && !group->RejectsAll()) {
      return false;
    }
    if (type != ValueType::kNull && type != ValueType::kVarChar) {
      return false;
    }
    if (column >= output_schema_.ColumnCount()) {
      return false;
    }
    constexpr size_t kMaxVarcharRuntimeFilters = 7;
    if (varchar_runtime_filters_.size() >= kMaxVarcharRuntimeFilters) {
      return false;
    }
    UseRowIterator();
    varchar_runtime_filters_.push_back(
        VarcharRuntimeFilterEntry{.group = group, .output_col = column});
    iter_.AddVarcharRuntimeFilter(group.get(), table_column);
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
  if (runtime_filter_ == nullptr) {
    UseRowIterator();
    runtime_filter_ = group;
    runtime_filter_column_ = table_column;
    iter_.SetRuntimeFilter(runtime_filter_.get(), runtime_filter_column_, type);
    RecordRuntimeFilterPushdown(std::string(schema.Name()), {table_column},
                                /*is_string=*/false, /*is_composite=*/false,
                                group);
    return true;
  }
  constexpr size_t kMaxExtraRuntimeFilters = 7;
  if (extra_runtime_filters_.size() >= kMaxExtraRuntimeFilters) {
    return false;
  }
  extra_runtime_filters_.push_back(group);
  iter_.AddExtraRuntimeFilter(extra_runtime_filters_.back().get(), table_column,
                              type);
  RecordRuntimeFilterPushdown(std::string(schema.Name()), {table_column},
                              /*is_string=*/false, /*is_composite=*/false,
                              group);
  return true;
}

bool FullScan::AttachCompositeRuntimeFilter(
    const std::shared_ptr<const RuntimeFilterGroup>& group,
    const std::vector<slot_t>& columns, const std::vector<ValueType>& types,
    const std::vector<bool>& case_insensitive) {
  std::scoped_lock lock(state_mutex_);
  if (started_ || group == nullptr || group->empty() || columns.size() < 2 ||
      columns.size() != types.size() ||
      columns.size() != case_insensitive.size()) {
    return false;
  }
  if (!group->HasStringFilter() && !group->RejectsAll()) {
    return false;
  }
  const Schema& schema = table_->GetSchema();
  std::vector<slot_t> table_cols;
  table_cols.reserve(columns.size());
  for (size_t i = 0; i < columns.size(); ++i) {
    const slot_t out_col = columns[i];
    if (out_col >= output_schema_.ColumnCount()) {
      return false;
    }
    const slot_t tcol = projection_.has_value() ? (out_col < projection_->size()
                                                       ? (*projection_)[out_col]
                                                       : schema.ColumnCount())
                                                : out_col;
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
  std::vector<uint8_t> ci_flags;
  ci_flags.reserve(case_insensitive.size());
  for (const bool ci : case_insensitive) {
    ci_flags.push_back(ci ? 1 : 0);
  }
  UseRowIterator();
  iter_.AddCompositeRuntimeFilter(group.get(), table_cols, ci_flags);
  composite_runtime_filters_.push_back(CompositeRuntimeFilterEntry{
      .group = group,
      .output_cols = columns,
      .types = types,
      .case_insensitive = case_insensitive,
  });
  RecordRuntimeFilterPushdown(std::string(schema.Name()), std::move(table_cols),
                              /*is_string=*/false, /*is_composite=*/true,
                              group);
  return true;
}

size_t FullScan::NextBatch(DataChunk* destination, size_t max_rows) {
  bool first_batch = false;
  {
    std::scoped_lock lock(state_mutex_);
    if (typed_folded_) {
      destination->Reset();
      return 0;
    }
    first_batch = !started_;
    started_ = true;
  }
  const size_t remaining = max_rows_ - std::min(emitted_, max_rows_);
  const size_t batch_limit = std::min(max_rows, remaining);
  destination->Reset(output_schema_, batch_limit);
  if (batch_limit == 0 || !ok()) {
    return 0;
  }
  if (typed_batch_scan_) {
    return NextTypedBatch(destination,
                          std::min(batch_limit, kDefaultVectorSize));
  }
  if (first_batch && vector_range_filter_.has_value() && !lock_rows_ &&
      ::tinylamb::platform::GetEnv("TINYLAMB_DISABLE_SPLIT_VECTOR_SCAN") ==
          nullptr) {
    const VectorRangeFilter& f = *vector_range_filter_;
    StatusOr<bool> used = table_->TrySplitVectorRangeScan(
        *txn_, f.table_col, f.query, f.threshold, f.strict_less,
        &split_matched_rows_);
    if (!used.HasValue()) {
      FailWith(used.GetStatus());
      destination->Reset();
      return 0;
    }
    if (used.Value()) {
      using_split_vector_rows_ = true;
      split_matched_cursor_ = 0;
    }
  }
  if (using_split_vector_rows_) {
    while (split_matched_cursor_ < split_matched_rows_.size() &&
           emitted_ < max_rows_ && destination->Size() < batch_limit) {
      Row& full_row = split_matched_rows_[split_matched_cursor_++];
      if (projection_.has_value()) {
        std::vector<Value> projected_vals;
        projected_vals.reserve(projection_->size());
        for (const slot_t slot : *projection_) {
          if (slot < full_row.Count()) {
            projected_vals.push_back(std::move(full_row[slot]));
          } else {
            projected_vals.emplace_back();
          }
        }
        destination->Append(Row(std::move(projected_vals)), RowPosition{});
      } else {
        destination->Append(std::move(full_row), RowPosition{});
      }
      ++emitted_;
    }
    return destination->Size();
  }
  std::string tuple_buf;
  BatchedRejectCounts varchar_rejected;
  BatchedRejectCounts composite_rejected;
  struct RejectFlushGuard {
    BatchedRejectCounts& vc;
    BatchedRejectCounts& cc;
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
  while (iter_.IsValid() && emitted_ < max_rows_ &&
         destination->Size() < batch_limit) {
    const RowPosition position = iter_.Position();
    Row& row = *iter_;
    if (const Status status = iter_.GetStatus(); !status.ok()) {
      FailWith(status);
      destination->Reset();
      return 0;
    }
    bool rejected = false;
    if (!iter_.EnforcesVarcharRuntimeFilters()) {
      for (size_t vi = 0; vi < varchar_runtime_filters_.size(); ++vi) {
        const VarcharRuntimeFilterEntry& vf = varchar_runtime_filters_[vi];
        if (vf.output_col >= row.Count() || row[vf.output_col].IsNull() ||
            (row[vf.output_col].type == ValueType::kVarChar &&
             vf.group->RejectString(row[vf.output_col].value.varchar_value))) {
          varchar_rejected.Add(vi);
          rejected = true;
          break;
        }
      }
    }
    if (!rejected && !iter_.EnforcesCompositeRuntimeFilters() &&
        !composite_runtime_filters_.empty()) {
      for (size_t ci = 0; ci < composite_runtime_filters_.size(); ++ci) {
        const CompositeRuntimeFilterEntry& cf = composite_runtime_filters_[ci];
        tuple_buf.clear();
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
            AppendTupleKeyInt64(&tuple_buf, v.value.int_value);
          } else if (v.type == ValueType::kVarChar) {
            AppendTupleKeyString(&tuple_buf, v.value.varchar_value,
                                 cf.case_insensitive[i]);
          } else {
            type_ok = false;
            break;
          }
        }
        if (any_null || (type_ok && cf.group->RejectString(tuple_buf))) {
          composite_rejected.Add(ci);
          rejected = true;
          break;
        }
      }
    }
    if (rejected) {
      ++iter_;
      continue;
    }
    destination->Append(std::move(row), position);
    ++iter_;
    ++emitted_;
  }
  if (const Status status = iter_.GetStatus(); !status.ok()) {
    FailWith(status);
    destination->Reset();
    return 0;
  }
  return destination->Size();
}

size_t FullScan::NextTypedBatch(DataChunk* destination, size_t max_rows) {
  TypedCellBatch batch;
  batch.capture_positions = true;
  const size_t count = iter_.DecodeNextTypedBatch(&batch, max_rows);
  iter_.DropPageLatch();
  if (const Status status = iter_.GetStatus(); !status.ok()) {
    FailWith(status);
    return 0;
  }
  if (count == 0) {
    return 0;
  }
  std::array<int64_t, kDefaultVectorSize> ints{};
  std::array<double, kDefaultVectorSize> doubles{};
  std::array<uint8_t, kDefaultVectorSize> nulls{};
  std::array<std::string_view, kDefaultVectorSize> strings;
  size_t variable_slot = 0;
  for (size_t col = 0; col < batch.stride; ++col) {
    const ValueType type = batch.slot_types[col];
    ColumnVector& values = destination->ColumnAt(col);
    ZoneMap* zone = destination->MutableZoneMapAt(col);
    for (size_t row = 0, cell = col; row < count; ++row, cell += batch.stride) {
      nulls[row] = batch.nulls[cell];
    }
    if (type == ValueType::kVarChar || type == ValueType::kBytes) {
      for (size_t row = 0; row < count; ++row) {
        strings[row] = batch.Varchar(row, variable_slot);
      }
      ++variable_slot;
      if (type == ValueType::kVarChar) {
        values.AppendStringViewBatch(strings.data(), nulls.data(), count, zone);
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
           ++row, cell += batch.stride) {
        doubles[row] =
            (nulls[row] != 0U) ? 0.0 : std::bit_cast<double>(batch.cells[cell]);
      }
      values.AppendDoubleBatch(doubles.data(), nulls.data(), count, zone);
    } else {
      for (size_t row = 0, cell = col; row < count;
           ++row, cell += batch.stride) {
        ints[row] = (nulls[row] != 0U) ? 0 : batch.cells[cell];
      }
      values.AppendIntBatch(type, batch.slot_unsigned[col], ints.data(),
                            nulls.data(), count, zone);
    }
  }
  destination->CommitBatchAppend(count);
  for (size_t row = 0; row < count; ++row) {
    destination->SetPositionAt(row, batch.positions[row]);
  }
  emitted_ += count;
  return count;
}

StatusOr<bool> FullScan::TryFoldTypedBatches(
    const std::function<Status(size_t, const TypedCellBatch&)>& consume) try {
  {
    std::scoped_lock lock(state_mutex_);
    if (started_ || vector_range_filter_.has_value() ||
        !varchar_runtime_filters_.empty() ||
        !composite_runtime_filters_.empty()) {
      return false;
    }
    for (size_t i = 0; i < output_schema_.ColumnCount(); ++i) {
      const ValueType type = output_schema_.GetColumn(i).Type();
      if (type != ValueType::kInt64 && type != ValueType::kDate &&
          type != ValueType::kDouble) {
        return false;
      }
    }
    if (output_schema_.ColumnCount() == 0) {
      return false;
    }
    started_ = true;
    typed_folded_ = true;
  }
  TypedCellBatch batch;
  while (emitted_ < max_rows_) {
    const size_t limit = std::min(kDefaultVectorSize, max_rows_ - emitted_);
    const size_t count = iter_.DecodeNextTypedBatch(&batch, limit);
    iter_.DropPageLatch();
    if (iter_.GetStatus() != Status::kSuccess) {
      FailWith(iter_.GetStatus());
      return iter_.GetStatus();
    }
    if (count == 0) {
      if (iter_.GetStatus() != Status::kSuccess) {
        FailWith(iter_.GetStatus());
        return iter_.GetStatus();
      }
      if (iter_.IsValid()) {
        const auto error = StatusError(StatusCode::kRuntimeError,
                                       "typed scan stopped before exhaustion");
        FailWith(error);
        return error;
      }
      break;
    }
    emitted_ += count;
    const Status status = consume(0, batch);
    if (status != Status::kSuccess) {
      FailWith(status);
      return status;
    }
  }
  return true;
} catch (const std::bad_alloc&) {
  const auto error = StatusError(StatusCode::kMemoryLimitExceeded,
                                 "out of memory during typed scan fold");
  FailWith(error);
  return error;
} catch (const std::exception& e) {
  const auto error = StatusError(
      StatusCode::kRuntimeError,
      std::string("FullScan::TryFoldTypedBatches failed: ") + e.what());
  FailWith(error);
  return error;
}

// NOTE: this is currently a test-only path. It delegates to the store
// without re-applying max_rows_/projection/lock_rows_/MVCC gates; do not wire
// it into production statement execution until those contracts are honored
// (see TryExactUnfilteredRowCount below for the full gate list).
StatusOr<ExecResult> FullScan::ExecuteLSTableFragment(const Fragment& fragment,
                                                      Runtime runtime) const {
  if (txn_ == nullptr || table_ == nullptr) {
    ExecResult rejected;
    rejected.status = Status::kNotImplemented;
    rejected.rejected = true;
    rejected.coverage = Coverage::kNone;
    return rejected;
  }
  std::shared_ptr<const LSTableStore> store =
      GetOrBuildLSTableStore(*txn_, *table_, /*allow_lazy_build=*/true);
  if (store == nullptr) {
    ExecResult rejected;
    rejected.status = Status::kNotImplemented;
    rejected.rejected = true;
    rejected.coverage = Coverage::kNone;
    return rejected;
  }
  return store->ExecuteFragment(fragment, runtime);
}

std::optional<uint64_t> FullScan::TryExactUnfilteredRowCount() const {
  std::scoped_lock lock(state_mutex_);
  if (started_ || lock_rows_ || vector_range_filter_.has_value() ||
      max_rows_ != std::numeric_limits<size_t>::max() ||
      runtime_filter_ != nullptr || !extra_runtime_filters_.empty() ||
      !varchar_runtime_filters_.empty() ||
      !composite_runtime_filters_.empty() || txn_ == nullptr ||
      table_ == nullptr || txn_->IsFailed() ||
      !(txn_->IsReadOnly() || txn_->WriteSetEmpty()) ||
      txn_->HasAnyPageVersionChains() || table_->RowsRewrittenInPlace()) {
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

void FullScan::Dump(std::ostream& o, int /*indent*/) const {
  o << "FullScan: " << table_->GetSchema().Name();
  if (typed_folded_) {
    o << " fused-typed-fold";
  } else if (typed_batch_scan_) {
    o << " typed-batch";
  }
  if (max_rows_ != std::numeric_limits<size_t>::max()) {
    o << " (max rows: " << max_rows_ << ")";
  }
  // The clustered order this walk delivers. EXPLAIN renders the executor graph
  // for most scan shapes, so the plan's promise is reported here too.
  if (clustered_order_.has_value()) {
    o << " (clustered order: " << clustered_order_->name << " ASC)";
  }
  if (runtime_filter_ != nullptr) {
    o << " (runtime filter: " << runtime_filter_->Describe() << " on column "
      << runtime_filter_column_ << ")";
  }
}
}  // namespace tinylamb
