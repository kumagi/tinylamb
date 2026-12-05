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
#include <cstddef>
#include <limits>
#include <ostream>
#include <utility>

#include "executor/data_chunk.hpp"
#include "table/full_scan_iterator.hpp"
#include "table/lstable_bridge.hpp"
#include "table/table.hpp"
#include "table/tlcs_file.hpp"
#include "transaction/transaction.hpp"

namespace tinylamb {
FullScan::FullScan(Transaction& txn, const Table& table, size_t max_rows,
                   bool lock_rows, bool wait_for_write_intent,
                   std::optional<ColumnName> clustered_order,
                   std::optional<std::vector<slot_t>> projection)
    : txn_(&txn),
      table_(&table),
      iter_([&]() {
        TableScanOptions options;
        options.lock_rows = lock_rows;
        options.wait_for_write_intent = wait_for_write_intent;
        options.projection = projection;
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
  iter_.AddCompositeRuntimeFilter(group.get(), table_cols, std::move(ci_flags));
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
  {
    std::scoped_lock lock(state_mutex_);
    if (typed_folded_) {
      destination->Reset();
      return 0;
    }
    started_ = true;
  }
  const size_t remaining = max_rows_ - std::min(emitted_, max_rows_);
  const size_t batch_limit = std::min(max_rows, remaining);
  destination->Reset(output_schema_, batch_limit);
  if (batch_limit == 0 || !ok()) {
    return 0;
  }
  std::string tuple_buf;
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
      for (const VarcharRuntimeFilterEntry& vf : varchar_runtime_filters_) {
        if (vf.output_col >= row.Count() || row[vf.output_col].IsNull() ||
            (row[vf.output_col].type == ValueType::kVarChar &&
             vf.group->RejectString(row[vf.output_col].value.varchar_value))) {
          vf.group->RecordRejected();
          rejected = true;
          break;
        }
      }
    }
    if (!rejected && !iter_.EnforcesCompositeRuntimeFilters() &&
        !composite_runtime_filters_.empty()) {
      for (const CompositeRuntimeFilterEntry& cf : composite_runtime_filters_) {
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
          cf.group->RecordRejected();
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

StatusOr<bool> FullScan::TryFoldTypedBatches(
    const std::function<Status(size_t, const TypedCellBatch&)>& consume) {
  std::scoped_lock lock(state_mutex_);
  if (started_ || !varchar_runtime_filters_.empty() ||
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
  if (started_ || lock_rows_ ||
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
