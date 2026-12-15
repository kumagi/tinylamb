/** Copyright 2023 KUMAZAKI Hiroki. Licensed under Apache-2.0. */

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
#include "table/table.hpp"
#include "table/tlcs_file.hpp"
#include "transaction/transaction.hpp"
#include "type/vector.hpp"

namespace tinylamb {

namespace {

struct BatchedRejectCounts {
  std::array<uint64_t, 8> counts{};

  void Add(size_t idx) {
    if (idx < counts.size()) {
      ++counts[idx];
    }
  }

  template <typename Entries>
  void Flush(const Entries& entries) {
    for (size_t i = 0; i < entries.size() && i < counts.size(); ++i) {
      if (counts[i] != 0) {
        entries[i].group->RecordRejected(counts[i]);
        counts[i] = 0;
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
    for (size_t i = 0; i < projection->size(); ++i) {
      const slot_t slot = (*projection)[i];
      if (slot >= schema.ColumnCount() ||
          (i > 0 && (*projection)[i - 1] >= slot) ||
          !supported(schema.GetColumn(slot))) {
        return false;
      }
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

namespace {
bool TryExtractCosineClause(const Expression& cur, const Schema& schema,
                            const Row& empty_row, const Schema& empty_schema,
                            CosineRangeFilter* out) {
  const auto* bin = (cur && cur->NodeKind() == TypeTag::kBinaryExp)
                        ? dynamic_cast<const BinaryExpression*>(cur.get())
                        : nullptr;
  if (bin == nullptr) {
    return false;
  }
  const bool lt = (bin->Op() == BinaryOperation::kLessThan ||
                   bin->Op() == BinaryOperation::kLessThanEquals);
  const bool gt = (bin->Op() == BinaryOperation::kGreaterThan ||
                   bin->Op() == BinaryOperation::kGreaterThanEquals);
  if (!lt && !gt) {
    return false;
  }
  const Expression& func_expr = lt ? bin->Left() : bin->Right();
  const Expression& thresh_expr = lt ? bin->Right() : bin->Left();
  const bool strict_less = (bin->Op() == BinaryOperation::kLessThan ||
                            bin->Op() == BinaryOperation::kGreaterThan);
  const auto* fn =
      (func_expr && func_expr->NodeKind() == TypeTag::kFunctionCallExp)
          ? dynamic_cast<const FunctionCallExpression*>(func_expr.get())
          : nullptr;
  if (fn == nullptr || fn->FuncName() != "cosine_distance" ||
      fn->Args().size() != 2 || thresh_expr == nullptr ||
      !thresh_expr->TouchedColumns().empty()) {
    return false;
  }
  StatusOr<Value> thresh_or = thresh_expr->TryEvaluate(empty_row, empty_schema);
  if (!thresh_or.HasValue() || thresh_or.Value().IsNull()) {
    return false;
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
    return false;
  }
  if (std::isnan(threshold)) {
    return false;
  }
  const Expression &arg0 = fn->Args()[0], &arg1 = fn->Args()[1];
  if (arg0 == nullptr || arg1 == nullptr) {
    return false;
  }
  const bool arg0_col = arg0->NodeKind() == TypeTag::kColumnValue &&
                        arg1->TouchedColumns().empty();
  const bool arg1_col = !arg0_col &&
                        arg1->NodeKind() == TypeTag::kColumnValue &&
                        arg0->TouchedColumns().empty();
  if (!arg0_col && !arg1_col) {
    return false;
  }
  const auto* col_val =
      dynamic_cast<const ColumnValue*>((arg0_col ? arg0 : arg1).get());
  if (col_val == nullptr) {
    return false;
  }
  const int offset = schema.Offset(col_val->GetColumnName());
  if (offset < 0 || std::cmp_greater_equal(offset, schema.ColumnCount()) ||
      !schema.GetColumn(static_cast<slot_t>(offset)).IsVector()) {
    return false;
  }
  const auto schema_col = static_cast<slot_t>(offset);
  StatusOr<Value> vec_or =
      (arg0_col ? arg1 : arg0)->TryEvaluate(empty_row, empty_schema);
  uint16_t dim = 0;
  std::vector<float> query;
  if (!vec_or.HasValue() || vec_or.Value().IsNull() ||
      !vec_or.Value().IsVector() ||
      !DecodeVectorPayload(vec_or.Value().value.varchar_value, &dim, &query)
           .ok() ||
      dim != schema.GetColumn(schema_col).VectorDimension()) {
    return false;
  }
  *out = CosineRangeFilter{.schema_col = schema_col,
                           .query = std::move(query),
                           .threshold = threshold,
                           .strict_less = strict_less};
  return true;
}
}  // namespace

bool TryExtractCosineRangeFilter(const Expression& expr, const Schema& schema,
                                 CosineRangeFilter* out) {
  if (expr == nullptr || out == nullptr) {
    return false;
  }
  std::vector<Expression> stack{expr};
  const Row empty_row;
  const Schema empty_schema("", {});
  while (!stack.empty()) {
    Expression cur = std::move(stack.back());
    stack.pop_back();
    if (cur && cur->NodeKind() == TypeTag::kBinaryExp) {
      if (const auto* bin = dynamic_cast<const BinaryExpression*>(cur.get());
          bin != nullptr && bin->Op() == BinaryOperation::kAnd) {
        if (bin->Right() != nullptr) {
          stack.push_back(bin->Right());
        }
        if (bin->Left() != nullptr) {
          stack.push_back(bin->Left());
        }
        continue;
      }
    }
    if (TryExtractCosineClause(cur, schema, empty_row, empty_schema, out)) {
      return true;
    }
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

namespace {
TableScanOptions MakeScanOptions(bool lock_rows, bool wait_intent,
                                 const std::optional<std::vector<slot_t>>& proj,
                                 bool typed) {
  TableScanOptions opts;
  opts.lock_rows = lock_rows;
  opts.wait_for_write_intent = wait_intent;
  opts.projection = proj;
  opts.typed_batches_only = typed;
  return opts;
}

Schema MakeOutputSchema(const Schema& base,
                        const std::optional<std::vector<slot_t>>& proj) {
  if (!proj.has_value()) {
    return base;
  }
  std::vector<Column> cols;
  cols.reserve(proj->size());
  for (const slot_t slot : *proj) {
    cols.push_back(base.GetColumn(slot));
  }
  return {base.Name(), std::move(cols)};
}

Status CheckTimeouts(Transaction& txn) {
  Status ts = txn.CheckStatementTimeout();
  return ts == Status::kSuccess ? Transaction::CheckThreadStatementTimeout()
                                : ts;
}
}  // namespace

FullScan::FullScan(Transaction& txn, const Table& table, size_t max_rows,
                   bool lock_rows, bool wait_for_write_intent,
                   std::optional<ColumnName> clustered_order,
                   std::optional<std::vector<slot_t>> projection)
    : txn_(&txn),
      table_(&table),
      typed_batch_scan_(txn.IsReadOnly() && !lock_rows &&
                        CanDecodeTypedScan(table.GetSchema(), projection)),
      iter_(table.BeginFullScan(
          txn, MakeScanOptions(lock_rows, wait_for_write_intent, projection,
                               typed_batch_scan_))),
      max_rows_(max_rows),
      lock_rows_(lock_rows),
      output_schema_(MakeOutputSchema(table.GetSchema(), projection)),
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

std::optional<slot_t> FullScan::ResolveTableColumn(slot_t out_col) const {
  slot_t tcol = out_col;
  if (projection_.has_value()) {
    if (out_col >= projection_->size()) {
      return std::nullopt;
    }
    tcol = (*projection_)[out_col];
  }
  return tcol < table_->GetSchema().ColumnCount() ? std::optional<slot_t>(tcol)
                                                  : std::nullopt;
}

bool FullScan::AttachRuntimeFilter(
    const std::shared_ptr<const RuntimeFilterGroup>& group, slot_t column,
    ValueType type) {
  std::scoped_lock lock(state_mutex_);
  if (started_ || group == nullptr || group->empty()) {
    return false;
  }
  const std::optional<slot_t> tcol_opt = ResolveTableColumn(column);
  if (!tcol_opt.has_value()) {
    return false;
  }
  const slot_t table_column = *tcol_opt;
  const Schema& schema = table_->GetSchema();
  // Reject build/probe DATE-vs-INT64 mismatches unless the group rejects all.
  const ValueType declared = schema.GetColumn(table_column).Type();
  const bool is_varchar = declared == ValueType::kVarChar;
  if (is_varchar) {
    if ((!group->HasStringFilter() && !group->RejectsAll()) ||
        (type != ValueType::kNull && type != ValueType::kVarChar) ||
        column >= output_schema_.ColumnCount() ||
        varchar_runtime_filters_.size() >= 7) {
      return false;
    }
    UseRowIterator();
    varchar_runtime_filters_.push_back(
        VarcharRuntimeFilterEntry{.group = group, .output_col = column});
    iter_.AddVarcharRuntimeFilter(group.get(), table_column);
  } else {
    if ((declared != ValueType::kInt64 && declared != ValueType::kDate) ||
        (type != ValueType::kNull && declared != type)) {
      return false;
    }
    if (runtime_filter_ == nullptr) {
      UseRowIterator();
      runtime_filter_ = group;
      runtime_filter_column_ = table_column;
      iter_.SetRuntimeFilter(runtime_filter_.get(), runtime_filter_column_,
                             type);
    } else {
      if (extra_runtime_filters_.size() >= 7) {
        return false;
      }
      extra_runtime_filters_.push_back(group);
      iter_.AddExtraRuntimeFilter(extra_runtime_filters_.back().get(),
                                  table_column, type);
    }
  }
  RecordRuntimeFilterPushdown(std::string(schema.Name()), {table_column},
                              /*is_string=*/is_varchar,
                              /*is_composite=*/false, group);
  return true;
}

bool FullScan::AttachCompositeRuntimeFilter(
    const std::shared_ptr<const RuntimeFilterGroup>& group,
    const std::vector<slot_t>& columns, const std::vector<ValueType>& types,
    const std::vector<bool>& case_insensitive) {
  std::scoped_lock lock(state_mutex_);
  if (started_ || group == nullptr || group->empty() || columns.size() < 2 ||
      columns.size() != types.size() ||
      columns.size() != case_insensitive.size() ||
      (!group->HasStringFilter() && !group->RejectsAll()) ||
      composite_runtime_filters_.size() >= 7) {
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
    const std::optional<slot_t> tcol_opt = ResolveTableColumn(out_col);
    if (!tcol_opt.has_value()) {
      return false;
    }
    const Column& cdef = schema.GetColumn(*tcol_opt);
    if (cdef.IsUnsigned() ||
        (cdef.Type() != ValueType::kInt64 && cdef.Type() != ValueType::kDate &&
         cdef.Type() != ValueType::kVarChar) ||
        (types[i] != ValueType::kNull && types[i] != cdef.Type())) {
      return false;
    }
    table_cols.push_back(*tcol_opt);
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
  const auto check_timeout = [&]() -> bool {
    if (const Status ts = CheckTimeouts(*txn_); ts != Status::kSuccess) {
      FailWith(ts);
      destination->Reset();
      return false;
    }
    return true;
  };
  if (!check_timeout()) {
    return 0;
  }
  if (typed_batch_scan_) {
    return NextTypedBatch(destination,
                          std::min(batch_limit, kDefaultVectorSize));
  }
  if (first_batch && vector_range_filter_.has_value() && !lock_rows_ &&
      !::tinylamb::platform::EnvTruthy("TINYLAMB_DISABLE_SPLIT_VECTOR_SCAN")) {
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
    size_t split_steps = 0;
    while (split_matched_cursor_ < split_matched_rows_.size() &&
           emitted_ < max_rows_ && destination->Size() < batch_limit) {
      if ((split_steps++ & 255U) == 0 && !check_timeout()) {
        return 0;
      }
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
  BatchedRejectCounts vc_rej, comp_rej;
  struct RejectGuard {
    BatchedRejectCounts &v, &c;
    const FullScan& s;
    RejectGuard(BatchedRejectCounts& vv, BatchedRejectCounts& cc,
                const FullScan& ss)
        : v(vv), c(cc), s(ss) {}
    RejectGuard(const RejectGuard&) = delete;
    RejectGuard& operator=(const RejectGuard&) = delete;
    RejectGuard(RejectGuard&&) = delete;
    RejectGuard& operator=(RejectGuard&&) = delete;
    ~RejectGuard() {
      v.Flush(s.varchar_runtime_filters_);
      c.Flush(s.composite_runtime_filters_);
    }
  } guard(vc_rej, comp_rej, *this);
  size_t scan_steps = 0;
  while (iter_.IsValid() && emitted_ < max_rows_ &&
         destination->Size() < batch_limit) {
    if ((scan_steps++ & 255U) == 0 && !check_timeout()) {
      return 0;
    }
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
        const auto& vf = varchar_runtime_filters_[vi];
        if (vf.output_col >= row.Count() || row[vf.output_col].IsNull() ||
            (row[vf.output_col].type == ValueType::kVarChar &&
             vf.group->RejectString(row[vf.output_col].value.varchar_value))) {
          vc_rej.Add(vi);
          rejected = true;
          break;
        }
      }
    }
    if (!rejected && !iter_.EnforcesCompositeRuntimeFilters()) {
      for (size_t ci = 0; ci < composite_runtime_filters_.size(); ++ci) {
        const auto& cf = composite_runtime_filters_[ci];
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
          comp_rej.Add(ci);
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
      const bool n = nulls[row] != 0U;
      if (type == ValueType::kDouble) {
        doubles[row] = n ? 0.0 : std::bit_cast<double>(batch.cells[cell]);
      } else if (type != ValueType::kVarChar && type != ValueType::kBytes) {
        ints[row] = n ? 0 : batch.cells[cell];
      }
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
          Value v = (nulls[row] != 0U) ? Value() : Value::Bytes(strings[row]);
          zone->Add(v);
          values.Append(std::move(v));
        }
      }
    } else if (type == ValueType::kDouble) {
      values.AppendDoubleBatch(doubles.data(), nulls.data(), count, zone);
    } else {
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
    if (const Status ts = CheckTimeouts(*txn_); ts != Status::kSuccess) {
      FailWith(ts);
      return ts;
    }
    const size_t limit = std::min(kDefaultVectorSize, max_rows_ - emitted_);
    const size_t count = iter_.DecodeNextTypedBatch(&batch, limit);
    iter_.DropPageLatch();
    if (iter_.GetStatus() != Status::kSuccess) {
      FailWith(iter_.GetStatus());
      return iter_.GetStatus();
    }
    if (count == 0) {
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
