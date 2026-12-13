/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "executor/parallel_scan.hpp"

#include <algorithm>
#include <array>
#include <cstddef>
#include <exception>
#include <memory>
#include <mutex>
#include <new>
#include <optional>
#include <ostream>
#include <stdexcept>
#include <tuple>
#include <utility>
#include <vector>

#include "common/constants.hpp"
#include "common/exception_status.hpp"
#include "common/literal_like_pattern.hpp"
#include "common/parallel_work.hpp"
#include "common/platform/process.hpp"
#include "common/query_parallelism.hpp"
#include "common/status_or.hpp"
#include "executor/data_chunk.hpp"
#include "executor/detail/scan_filter.hpp"
#include "executor/query_memory.hpp"
#include "page/row_position.hpp"
#include "table/full_scan_iterator.hpp"
#include "table/iterator.hpp"
#include "table/lstable_bridge.hpp"
#include "table/table.hpp"
#include "table/tlcs_file.hpp"
#include "transaction/transaction.hpp"
#include "type/value_type.hpp"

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

}  // namespace

void ParallelScan::SetRowFilter(
    std::vector<Expression> conjuncts,
    relational_detail::CompiledScanFilter filter,
    relational_detail::WorkerScanFilterPrograms programs) {
  std::scoped_lock lock(mutex_);
  if (started_ || typed_folded_) {
    FailWith(
        StatusError(StatusCode::kInvalidArgument,
                    "SetRowFilter must be called before ParallelScan starts"));
    return;
  }
  if (ordered_) {
    FailWith(StatusError(
        StatusCode::kInvalidArgument,
        "SetRowFilter is not supported on an ordered ParallelScan"));
    return;
  }
  const auto peeks = relational_detail::BuildIntegerPeeks(
      filter, projection_ ? &*projection_ : nullptr, table_->GetSchema());
  peek_compares_.insert(peek_compares_.end(), peeks.begin(), peeks.end());
  row_filter_conjuncts_ = std::move(conjuncts);
  row_filter_ = std::make_unique<relational_detail::CompiledScanFilter>(
      std::move(filter));
  row_filter_programs_ =
      std::make_unique<relational_detail::WorkerScanFilterPrograms>(
          std::move(programs));
  // A wide scan may have declined a full column cache before its filter was
  // attached. Prepare the predicate columns so immutable membership synopses
  // can reject an impossible equality without visiting every heap row.
  // If a value may exist, Start still restores the full-row fallback.
  if (!lstable_store_ &&
      std::ranges::any_of(peek_compares_, [](const auto& compare) {
        return compare.op == BinaryOperation::kEquals;
      })) {
    const std::vector<slot_t> req =
        projection_ ? *projection_ : std::vector<slot_t>{};
    const auto prepared = PrepareLSTableColumns(req);
    if (!prepared.HasValue()) {
      FailWith(prepared.GetStatus());
    }
  }
}

bool ParallelScan::AttachRuntimeFilter(
    const std::shared_ptr<const RuntimeFilterGroup>& group, slot_t column,
    ValueType type) {
  std::scoped_lock lock(mutex_);
  if (started_ || typed_folded_ || group == nullptr || group->empty()) {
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

bool ParallelScan::AttachCompositeRuntimeFilter(
    const std::shared_ptr<const RuntimeFilterGroup>& group,
    const std::vector<slot_t>& columns, const std::vector<ValueType>& types,
    const std::vector<bool>& case_insensitive) {
  std::scoped_lock lock(mutex_);
  if (started_ || typed_folded_ || group == nullptr || group->empty() ||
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
                              /*is_string=*/false, /*is_composite=*/true,
                              group);
  return true;
}

ParallelScan::ParallelScan(Transaction& txn, const Table& table,
                           size_t worker_count, size_t pages_per_morsel,
                           std::optional<std::vector<slot_t>> projection,
                           std::vector<IntegerPeekCompare> peek_compares,
                           bool ordered)
    : txn_(&txn),
      table_(&table),
      projection_(std::move(projection)),
      peek_compares_(std::move(peek_compares)),
      ordered_(ordered) {
  if (projection_) {
    const Schema& source = table_->GetSchema();
    const size_t width = source.ColumnCount();
    std::vector<Column> columns;
    columns.reserve(projection_->size());
    for (size_t i = 0; i < projection_->size(); ++i) {
      if ((*projection_)[i] >= width ||
          (i > 0 && (*projection_)[i - 1] >= (*projection_)[i])) {
        worker_status_ =
            StatusError(StatusCode::kInvalidArgument,
                        "scan projection must be ascending and in range");
        return;
      }
      columns.push_back(source.GetColumn((*projection_)[i]));
    }
    projected_schema_.emplace(source.Name(), std::move(columns));
  }
  StatusOr<TableLease> lease = table_->AcquireLease(txn_->ID());
  if (!lease.HasValue()) {
    worker_status_ = lease.GetStatus();
    return;
  }
  table_lease_ = lease.MoveValue();
  if ((txn_->IsReadOnly() || txn_->WriteSetEmpty()) &&
      !txn_->HasAnyPageVersionChains()) {
    std::vector<slot_t> needed;
    needed.reserve(peek_compares_.size());
    if (projection_) {
      needed = *projection_;
      for (const auto& compare : peek_compares_) {
        needed.push_back(compare.column);
      }
    }
    lstable_store_ = GetOrBuildLSTableStore(*txn_, *table_, true,
                                            projection_ ? &needed : nullptr);
    if (lstable_store_ != nullptr &&
        (lstable_store_->uncommitted_owner_txn != 0 ||
         lstable_store_->layout_generation != table_->LayoutGeneration() ||
         lstable_store_->first_pid != table_->FirstPageId())) {
      lstable_store_.reset();
    }
  }
  // A narrow cached snapshot still proves the page layout. It can supply
  // morsels without pretending that unrequested columns were decoded.
  auto scheduling_store = lstable_store_;
  if (!scheduling_store && (txn_->IsReadOnly() || txn_->WriteSetEmpty()) &&
      !txn_->HasAnyPageVersionChains()) {
    scheduling_store = table_->GetProjectedLSTableStore();
    if (scheduling_store &&
        (scheduling_store->uncommitted_owner_txn != 0 ||
         scheduling_store->layout_generation != table_->LayoutGeneration() ||
         scheduling_store->first_pid != table_->FirstPageId())) {
      scheduling_store.reset();
    }
  }
  if (scheduling_store != nullptr) {
    const size_t step = std::max<size_t>(1, pages_per_morsel);
    morsels_.reserve((scheduling_store->page_ids.size() + step - 1) / step);
    for (size_t i = 0; i < scheduling_store->page_ids.size(); i += step) {
      const size_t end = std::min(scheduling_store->page_ids.size(), i + step);
      Table::ScanMorsel morsel(
          scheduling_store->page_ids.begin() + static_cast<ptrdiff_t>(i),
          scheduling_store->page_ids.begin() + static_cast<ptrdiff_t>(end));
      morsels_.push_back(std::move(morsel));
    }
  } else {
    Status morsel_status = Status::kSuccess;
    morsels_ =
        table_->BuildScanMorsels(*txn_, pages_per_morsel, &morsel_status);
    if (morsel_status != Status::kSuccess) {
      // Surface the planning failure through the normal worker-status path
      // instead of streaming an empty (= "no rows") result.
      worker_status_ = morsel_status;
    }
  }
  morsels_done_.assign(morsels_.size(), false);
  worker_count_ = std::min(QueryParallelWorkerLimit(worker_count),
                           std::max<size_t>(1, morsels_.size()));
  max_ready_chunks_ = std::max<size_t>(2, worker_count_ * 2);
}

ParallelScan::~ParallelScan() {
  {
    std::scoped_lock lock(mutex_);
    cancelled_.store(true, std::memory_order_release);
  }
  ready_cv_.notify_all();
  space_cv_.notify_all();
  // jthread joins in its destructor.  Join while the mutexes and condition
  // variables used by workers are still alive.
  workers_.clear();
}

bool ParallelScan::RejectedByIntegerMembership() const {
  return lstable_store_ != nullptr && !txn_->HasAnyPageVersionChains() &&
         lstable_store_->layout_generation == table_->LayoutGeneration() &&
         std::ranges::any_of(peek_compares_, [&](const auto& compare) {
           return compare.op == BinaryOperation::kEquals &&
                  !lstable_store_->MayContainInteger(compare.column,
                                                     compare.constant);
         });
}

Status ParallelScan::CheckScanTimeout() const noexcept {
  if (txn_ != nullptr && txn_->HasStatementTimeout()) {
    if (const Status ts = txn_->CheckStatementTimeout();
        ts != Status::kSuccess) {
      return ts;
    }
  }
  return Transaction::CheckThreadStatementTimeout();
}

StatusOr<bool> ParallelScan::TryFoldTypedMorsels(
    const std::function<Status(size_t, const TypedCellBatch&)>& consume,
    bool capture_positions) {
  if (started_ || row_filter_ != nullptr || !varchar_runtime_filters_.empty() ||
      !composite_runtime_filters_.empty()) {
    return false;
  }
  const auto supported = [](ValueType type) {
    return type == ValueType::kInt64 || type == ValueType::kDate ||
           type == ValueType::kDouble;
  };
  if (projection_) {
    if (projection_->empty()) {
      return false;
    }
    for (slot_t slot : *projection_) {
      if (slot >= table_->GetSchema().ColumnCount() ||
          !supported(table_->GetSchema().GetColumn(slot).Type())) {
        return false;
      }
    }
  } else {
    for (size_t slot = 0; slot < table_->GetSchema().ColumnCount(); ++slot) {
      if (!supported(table_->GetSchema().GetColumn(slot).Type())) {
        return false;
      }
    }
  }
  if (worker_status_ != Status::kSuccess) {
    return worker_status_;
  }
  if (const Status ts = CheckScanTimeout(); ts != Status::kSuccess) {
    FailWith(ts);
    return ts;
  }
  started_ = true;
  typed_folded_ = true;
  if (RejectedByIntegerMembership()) {
    return true;
  }
  const int64_t thread_deadline_ns = Transaction::ThreadStatementDeadlineNs();
  std::atomic<size_t> next{0};
  std::atomic<bool> failed{false};
  Status error = Status::kSuccess;
  std::mutex error_mutex;
  const auto fail = [&](Status status) {
    std::scoped_lock lock(error_mutex);
    if (!failed.load(std::memory_order_relaxed)) {
      error = std::move(status);
      failed.store(true, std::memory_order_release);
    }
  };
  const auto run = [&] {
    Transaction::ScopedThreadStatementDeadline deadline_guard(
        thread_deadline_ns);
    try {
      TypedCellBatch batch;
      batch.capture_positions = capture_positions;
      while (!failed.load(std::memory_order_acquire)) {
        if (const Status ts = CheckScanTimeout(); ts != Status::kSuccess) {
          fail(ts);
          break;
        }
        const size_t index = next.fetch_add(1, std::memory_order_relaxed);
        if (index >= morsels_.size()) {
          break;
        }
        Iterator iterator = table_->BeginMorselScan(
            *txn_, morsels_[index], projection_, nullptr, std::nullopt,
            peek_compares_.empty() ? nullptr : &peek_compares_);
        for (size_t ri = 0; ri < runtime_filters_.size(); ++ri) {
          const auto& rf = runtime_filters_[ri];
          if (ri == 0) {
            iterator.SetRuntimeFilter(rf.group.get(), rf.table_col, rf.type);
          } else {
            iterator.AddExtraRuntimeFilter(rf.group.get(), rf.table_col,
                                           rf.type);
          }
        }
        while (!failed.load(std::memory_order_acquire)) {
          if (const Status ts = CheckScanTimeout(); ts != Status::kSuccess) {
            fail(ts);
            break;
          }
          if (iterator.DecodeNextTypedBatch(&batch, kDefaultVectorSize) == 0) {
            break;
          }
          // Batches own all decoded bytes; do not hold a page latch across a
          // consumer callback, which may need other pages or shared state.
          iterator.DropPageLatch();
          if (iterator.GetStatus() != Status::kSuccess) {
            fail(iterator.GetStatus());
            break;
          }
          const Status status = consume(index, batch);
          if (status != Status::kSuccess) {
            fail(status);
            break;
          }
        }
        if (iterator.GetStatus() != Status::kSuccess) {
          fail(iterator.GetStatus());
        } else if (iterator.IsValid() &&
                   !failed.load(std::memory_order_acquire)) {
          fail(StatusError(StatusCode::kRuntimeError,
                           "typed scan stopped before exhaustion"));
        }
      }
    } catch (const std::exception& exception) {
      fail(StatusError(StatusCode::kRuntimeError, exception.what()));
    } catch (...) {
      fail(StatusError(StatusCode::kRuntimeError, "typed scan worker failed"));
    }
  };
  std::vector<std::jthread> workers;
  try {
    // A few thousand fixed-width rows cost less than starting helper threads.
    // The SQL worker already supplies parallelism across concurrent queries.
    const size_t fold_workers = morsels_.size() <= 4 ? 1 : worker_count_;
    workers.reserve(fold_workers - 1);
    for (size_t i = 1; i < fold_workers; ++i) {
      workers.emplace_back(run);
    }
    run();
  } catch (const std::exception& exception) {
    fail(StatusError(StatusCode::kRuntimeError, exception.what()));
  }
  workers.clear();
  if (failed.load(std::memory_order_acquire)) {
    FailWith(error);
    return error;
  }
  return true;
}

StatusOr<bool> ParallelScan::TryFoldLSTableStore(
    const std::function<Status(const LSTableStore&)>& consume) {
  if (started_ || lstable_store_ == nullptr || row_filter_ != nullptr ||
      HasRuntimeFilters() || !peek_compares_.empty() ||
      txn_->HasAnyPageVersionChains() || !txn_->WriteSetEmpty() ||
      lstable_store_->uncommitted_owner_txn != 0 ||
      lstable_store_->layout_generation != table_->LayoutGeneration() ||
      lstable_store_->first_pid != table_->FirstPageId()) {
    return false;
  }
  if (worker_status_ != Status::kSuccess) {
    return worker_status_;
  }
  if (const Status ts = CheckScanTimeout(); ts != Status::kSuccess) {
    FailWith(ts);
    return ts;
  }
  if (projection_ && std::ranges::any_of(*projection_, [&](slot_t slot) {
        return slot >= table_->GetSchema().ColumnCount();
      })) {
    return false;
  }
  started_ = true;
  typed_folded_ = true;
  Status status;
  try {
    status = consume(*lstable_store_);
  } catch (const std::exception& exception) {
    status = StatusError(StatusCode::kRuntimeError, exception.what());
  } catch (...) {
    status = StatusError(StatusCode::kRuntimeError, "column store fold failed");
  }
  if (status != Status::kSuccess) {
    FailWith(status);
    return status;
  }
  return true;
}

StatusOr<std::optional<int64_t>> ParallelScan::TryCountDictionaryMatches() try {
  if (started_ || projection_ || HasRuntimeFilters() ||
      txn_->HasAnyPageVersionChains() || !peek_compares_.empty() ||
      !row_filter_ || row_filter_->compile_decided_reject ||
      !row_filter_->disjunctive_branches.empty() ||
      !row_filter_->prefix_in.empty() ||
      !row_filter_->prebuilt_membership.empty() ||
      !row_filter_->prebuilt_scalar_compare.empty() ||
      !row_filter_->residual.empty() || row_filter_->simple.empty()) {
    return std::optional<int64_t>{};
  }
  if (worker_status_ != Status::kSuccess) {
    return worker_status_;
  }
  if (const Status ts = CheckScanTimeout(); ts != Status::kSuccess) {
    FailWith(ts);
    return ts;
  }
  const auto slot = row_filter_->simple.front().column;
  if (slot >= table_->GetSchema().ColumnCount() ||
      table_->GetSchema().GetColumn(slot).Type() != ValueType::kVarChar ||
      table_->GetSchema().GetColumn(slot).IsInterval()) {
    return std::optional<int64_t>{};
  }
  auto predicates = row_filter_->simple;
  for (auto& predicate : predicates) {
    if (predicate.column != slot || predicate.column_payload ||
        predicate.constant.type != ValueType::kVarChar ||
        predicate.constant.IsCaseInsensitive() ||
        (!predicate.plain_string_payload &&
         predicate.op != BinaryOperation::kLike &&
         predicate.op != BinaryOperation::kNotLike)) {
      return std::optional<int64_t>{};
    }
    predicate.column = 0;
  }
  ASSIGN_OR_RETURN(bool, prepared,
                   PrepareLSTableColumns({static_cast<slot_t>(slot)}));
  if (!prepared) {
    return std::optional<int64_t>{};
  }
  const auto& dictionary = lstable_store_->dictionaries[slot];
  const size_t domain = dictionary.entries.size();
  if (dictionary.code_counts.size() != domain + 1 ||
      lstable_store_->total_rows > static_cast<uint64_t>(INT64_MAX)) {
    return std::optional<int64_t>{};
  }
  // Every row must be accounted for by a dictionary code (including the
  // NULL sentinel at index `domain`). Otherwise selected_count would under-
  // count and typed_folded_ would suppress the row-level fallback.
  uint64_t coded_rows = 0;
  for (const uint64_t count : dictionary.code_counts) {
    coded_rows += count;
  }
  if (coded_rows != lstable_store_->total_rows) {
    return std::optional<int64_t>{};
  }
  const size_t workers = std::min(
      worker_count_, ParallelWorkerCount(std::max<size_t>(1, domain / 8192)));
  std::vector<std::optional<LiteralLikePattern>> patterns(predicates.size());
  for (size_t i = 0; i < predicates.size(); ++i) {
    if (predicates[i].op == BinaryOperation::kLike ||
        predicates[i].op == BinaryOperation::kNotLike) {
      patterns[i] =
          LiteralLikePattern::Compile(predicates[i].constant.AsStringView());
    }
  }
  std::vector<int64_t> counts(workers, 0);
  const int64_t thread_deadline_ns = Transaction::ThreadStatementDeadlineNs();
  std::atomic<bool> failed{false};
  Status error = Status::kSuccess;
  std::mutex error_mutex;
  const auto fail = [&](Status status) {
    std::scoped_lock lock(error_mutex);
    if (!failed.load(std::memory_order_relaxed)) {
      error = std::move(status);
      failed.store(true, std::memory_order_release);
    }
  };
  RETURN_IF_FAIL(RunParallelTasks(workers, [&](size_t worker) {
    Transaction::ScopedThreadStatementDeadline deadline_guard(
        thread_deadline_ns);
    int64_t selected_count = 0;
    Row row(std::vector<Value>(1));
    row.values_[0].type = ValueType::kVarChar;
    size_t steps = 0;
    for (size_t code = domain * worker / workers;
         code < domain * (worker + 1) / workers; ++code) {
      if ((steps++ & 255U) == 0) {
        if (failed.load(std::memory_order_acquire)) {
          return;
        }
        if (const Status ts = CheckScanTimeout(); ts != Status::kSuccess) {
          fail(ts);
          return;
        }
      }
      row.values_[0].value.varchar_value = dictionary.entries[code];
      if (std::ranges::all_of(predicates, [&](const auto& predicate) {
            const auto& pattern =
                patterns[static_cast<size_t>(&predicate - predicates.data())];
            if (pattern)
              return pattern->Matches(row.values_[0].AsStringView()) ==
                     (predicate.op == BinaryOperation::kLike);
            return relational_detail::MatchSimpleCompare(row, predicate);
          }))
        selected_count += dictionary.code_counts[code];
    }
    counts[worker] = selected_count;
  }));
  if (failed.load(std::memory_order_acquire)) {
    FailWith(error);
    return error;
  }
  int64_t count = 0;
  for (const auto partial : counts) {
    count += partial;
  }
  started_ = true;
  typed_folded_ = true;
  return std::optional<int64_t>(count);
} catch (const std::bad_alloc&) {
  return Status::kNoSpace;
} catch (...) {
  return Status::kRuntimeError;
}

StatusOr<bool> ParallelScan::PrepareLSTableColumns(
    const std::vector<slot_t>& required_columns) try {
  if (worker_status_ != Status::kSuccess) {
    return worker_status_;
  }
  if (started_ || txn_->HasAnyPageVersionChains() ||
      (!txn_->IsReadOnly() && !txn_->WriteSetEmpty()) ||
      table_->RowsRewrittenInPlace()) {
    return false;
  }
  std::vector<slot_t> needed = required_columns;
  needed.reserve(required_columns.size() + peek_compares_.size() +
                 (row_filter_ ? row_filter_->simple.size() : 0));
  for (const auto& pred : peek_compares_) {
    needed.push_back(pred.column);
  }
  if (row_filter_) {
    for (const auto& pred : row_filter_->simple) {
      const size_t table_col = projection_
                                   ? (pred.column < projection_->size()
                                          ? (*projection_)[pred.column]
                                          : table_->GetSchema().ColumnCount())
                                   : pred.column;
      if (table_col >= table_->GetSchema().ColumnCount()) {
        return false;
      }
      needed.push_back(static_cast<slot_t>(table_col));
    }
  }
  const auto contains = [&](const auto& store) {
    return store && store->uncommitted_owner_txn == 0 &&
           store->layout_generation == table_->LayoutGeneration() &&
           store->first_pid == table_->FirstPageId() &&
           std::ranges::all_of(needed, [&](slot_t c) {
             return c < table_->GetSchema().ColumnCount() &&
                    store->HasColumn(c);
           });
  };
  if (contains(lstable_store_)) {
    return true;
  }
  auto store = GetOrBuildLSTableStore(*txn_, *table_, true, &needed);
  if (!contains(store) || txn_->HasAnyPageVersionChains()) {
    return false;
  }
  lstable_store_ = std::move(store);
  return true;
} catch (const std::bad_alloc&) {
  FailWith(Status::kNoSpace);
  return Status::kNoSpace;
} catch (...) {
  FailWith(Status::kRuntimeError);
  return Status::kRuntimeError;
}

StatusOr<Row> ParallelScan::ReadFoldedRow(RowPosition position) const try {
  ASSIGN_OR_RETURN(Row, row, table_->Read(*txn_, position));
  if (!projection_) {
    return row;
  }
  std::vector<Value> values;
  values.reserve(projection_->size());
  for (slot_t slot : *projection_) {
    values.push_back(row[slot]);
  }
  return Row(std::move(values));
} catch (const std::bad_alloc&) {
  return Status::kNoSpace;
} catch (...) {
  return Status::kRuntimeError;
}

StatusOr<bool> ParallelScan::TryFoldLSTableBlocks(
    size_t worker_count,
    const std::function<Status(size_t, const LSTablePageBlock&, const uint32_t*,
                               size_t)>& consume,
    const std::vector<slot_t>* required_columns,
    const std::function<bool(size_t, const LSTablePageBlock&)>& may_match) try {
  if (started_ || HasRuntimeFilters() || txn_->HasAnyPageVersionChains()) {
    return false;
  }
  if (worker_status_ != Status::kSuccess) {
    return worker_status_;
  }
  if (const Status ts = CheckScanTimeout(); ts != Status::kSuccess) {
    FailWith(ts);
    return ts;
  }
  if (projection_) {
    for (slot_t slot : *projection_) {
      if (slot >= table_->GetSchema().ColumnCount()) {
        return false;
      }
    }
  }
  const bool can_inline_simple =
      row_filter_ != nullptr && !row_filter_->compile_decided_reject &&
      row_filter_->disjunctive_branches.empty() && !projection_;
  if (row_filter_ != nullptr && !row_filter_->compile_decided_reject) {
    if (!can_inline_simple || !row_filter_->prefix_in.empty() ||
        !row_filter_->prebuilt_membership.empty() ||
        !row_filter_->prebuilt_scalar_compare.empty() ||
        !row_filter_->residual.empty()) {
      return false;
    }
    for (const auto& pred : row_filter_->simple) {
      if (pred.column_payload ||
          pred.column >= table_->GetSchema().ColumnCount()) {
        return false;
      }
      const auto& col_def = table_->GetSchema().GetColumn(pred.column);
      const bool ok_double =
          col_def.Type() == ValueType::kDouble &&
          (pred.double_payload ||
           (pred.int_payload && !pred.constant.IsUnsigned() &&
            pred.int_constant >= -(int64_t{1} << 53) &&
            pred.int_constant <= (int64_t{1} << 53)));
      const bool ok_int = (col_def.Type() == ValueType::kInt64 ||
                           col_def.Type() == ValueType::kDate) &&
                          !col_def.IsUnsigned() && pred.int_payload &&
                          !pred.constant.IsUnsigned();
      const bool ok_string =
          col_def.Type() == ValueType::kVarChar && !col_def.IsInterval() &&
          pred.constant.type == ValueType::kVarChar &&
          !pred.constant.IsCaseInsensitive() &&
          (pred.plain_string_payload || pred.op == BinaryOperation::kLike ||
           pred.op == BinaryOperation::kNotLike);
      if (!ok_double && !ok_int && !ok_string) {
        return false;
      }
    }
  }
  if (required_columns != nullptr) {
    auto prepared = PrepareLSTableColumns(*required_columns);
    if (!prepared.HasValue()) {
      return prepared.GetStatus();
    }
    if (!prepared.Value()) {
      return false;
    }
  }
  if (!lstable_store_) {
    return false;
  }
  started_ = true;
  typed_folded_ = true;
  if (RejectedByIntegerMembership() ||
      (row_filter_ != nullptr && row_filter_->compile_decided_reject)) {
    return true;
  }
  const size_t total_blocks = lstable_store_->blocks.size();
  if (total_blocks == 0) {
    return true;
  }
  const size_t fold_workers =
      std::min({std::max<size_t>(1, worker_count), worker_count_,
                ParallelWorkerCount(total_blocks)});
  const int64_t thread_deadline_ns = Transaction::ThreadStatementDeadlineNs();
  std::atomic<bool> failed{false};
  Status error = Status::kSuccess;
  std::mutex error_mutex;
  const auto fail = [&](Status status) {
    std::scoped_lock lock(error_mutex);
    if (!failed.load(std::memory_order_relaxed)) {
      error = std::move(status);
      failed.store(true, std::memory_order_release);
    }
  };
  QueryMemoryCharge predicate_charge;
  std::vector<std::optional<LiteralLikePattern>> literal_patterns(
      can_inline_simple ? row_filter_->simple.size() : 0);
  std::vector<std::vector<uint8_t>> dictionary_matches(literal_patterns.size());
  for (size_t p = 0; p < literal_patterns.size(); ++p) {
    const auto& predicate = row_filter_->simple[p];
    if (predicate.op != BinaryOperation::kLike &&
        predicate.op != BinaryOperation::kNotLike) {
      continue;
    }
    literal_patterns[p] =
        LiteralLikePattern::Compile(predicate.constant.AsStringView());
    const auto& dictionary = lstable_store_->dictionaries[predicate.column];
    const size_t domain = dictionary.entries.size();
    if ((!dictionary.active && dictionary.wide_code_bytes == 0) ||
        domain == 0 ||
        dictionary.DictionaryCodeCount() != lstable_store_->total_rows ||
        domain > lstable_store_->total_rows / 2 ||
        !QueryMemoryBudget::Global().CanReserve(domain)) {
      continue;
    }
    predicate_charge.Add(domain);
    auto& matches = dictionary_matches[p];
    matches.resize(domain);
    const Status precompute_status =
        RunParallelTasks(fold_workers, [&](size_t worker) {
          Transaction::ScopedThreadStatementDeadline deadline_guard(
              thread_deadline_ns);
          size_t steps = 0;
          for (size_t code = domain * worker / fold_workers;
               code < domain * (worker + 1) / fold_workers; ++code) {
            if ((steps++ & 255U) == 0) {
              if (failed.load(std::memory_order_acquire)) {
                return;
              }
              if (const Status ts = CheckScanTimeout();
                  ts != Status::kSuccess) {
                fail(ts);
                return;
              }
            }
            const auto text = dictionary.StringEntryAt(code);
            const bool match =
                literal_patterns[p]
                    ? literal_patterns[p]->Matches(text)
                    : relational_detail::FastLikeMatch(
                          text, predicate.constant.AsStringView());
            matches[code] = match == (predicate.op == BinaryOperation::kLike);
          }
        });
    if (precompute_status != Status::kSuccess) {
      FailWith(precompute_status);
      return precompute_status;
    }
    if (failed.load(std::memory_order_acquire)) {
      FailWith(error);
      return error;
    }
  }
  const std::vector<IntegerPeekCompare>* peek_ptr =
      peek_compares_.empty() ? nullptr : &peek_compares_;
  const auto run_worker = [&](size_t w) {
    Transaction::ScopedThreadStatementDeadline deadline_guard(
        thread_deadline_ns);
    try {
      const size_t b_begin = (total_blocks * w) / fold_workers;
      const size_t b_end = (total_blocks * (w + 1)) / fold_workers;
      std::vector<uint32_t> matched_rows;
      matched_rows.reserve(256);
      // Per-worker high-water mark: the compact integer-comparison path
      // reallocates only when a block is strictly larger than every block
      // seen so far. Fluctuating (smaller) blocks reuse this one buffer, so
      // there is no per-block malloc/free churn at LSTable boundaries.
      // NOLINTNEXTLINE(modernize-avoid-c-arrays)
      std::unique_ptr<uint32_t[]> simple_matches;
      size_t simple_capacity = 0;
      const char* disable_kleene =
          ::tinylamb::platform::GetEnv("TINYLAMB_DISABLE_BLOCK_KLEENE");
      const bool kleene_enabled =
          disable_kleene == nullptr || disable_kleene[0] != '1';
      for (size_t b = b_begin; b < b_end; ++b) {
        if (failed.load(std::memory_order_acquire)) {
          return;
        }
        if (const Status ts = CheckScanTimeout(); ts != Status::kSuccess) {
          fail(ts);
          return;
        }
        const LSTablePageBlock& blk = lstable_store_->blocks[b];
        if (blk.row_count == 0 || (may_match && !may_match(w, blk))) {
          continue;
        }
        if (!blk.MatchesZoneMaps(peek_ptr, nullptr, std::nullopt)) {
          continue;
        }
        bool kleene_all_pass = !row_filter_conjuncts_.empty();
        if (!row_filter_conjuncts_.empty()) {
          if (kleene_enabled) {
            // Lean proof: lean/TinylambOpt/BlockKleene.lean
            //   (aeval_contains_ceval, block_kleene_sound,
            //   block_all_pass_sound)
            bool kleene_skip = false;
            for (const Expression& conj : row_filter_conjuncts_) {
              const KleeneMask m =
                  EvaluateBlockKleene(conj, table_->GetSchema(), blk);
              if (BlockKleeneCanSkip(m)) {
                kleene_skip = true;
                break;
              }
              if (!BlockKleeneAllPass(m)) {
                kleene_all_pass = false;
              }
            }
            if (kleene_skip) {
              continue;
            }
          } else {
            kleene_all_pass = false;
          }
        }
        bool all_rows_pass = true;
        if (peek_ptr != nullptr) {
          for (const IntegerPeekCompare& pred : *peek_ptr) {
            if (pred.column >= blk.columns.size()) {
              all_rows_pass = false;
              break;
            }
            const LSTableColumnBlock& pcol = blk.columns[pred.column];
            if (pcol.is_unsigned || pcol.has_null || !pcol.has_min_max ||
                !MatchIntegerCompare(pcol.min_int, pred.op, pred.constant,
                                     pcol.is_unsigned) ||
                !MatchIntegerCompare(pcol.max_int, pred.op, pred.constant,
                                     pcol.is_unsigned) ||
                (pred.op == BinaryOperation::kNotEquals &&
                 pcol.min_int <= pred.constant &&
                 pred.constant <= pcol.max_int)) {
              all_rows_pass = false;
              break;
            }
          }
        }
        // Lean-backed (AnalyticalOperators/FrequencyBoundsAndOrderedFetch.lean:
        // DatePostings_sound): track per- predicate whole-block satisfaction so
        // interior blocks skip redundant per-row date/integer range checks when
        // other predicates remain.
        uint64_t simple_all_pass_mask = 0;
        if (can_inline_simple && !kleene_all_pass) {
          bool zone_rejected = false;
          for (size_t p_idx = 0; p_idx < row_filter_->simple.size(); ++p_idx) {
            const auto& pred = row_filter_->simple[p_idx];
            const LSTableColumnBlock& col = blk.columns[pred.column];
            if (col.type == ValueType::kVarChar) {
              all_rows_pass = false;
              continue;
            }
            bool pred_all_pass = true;
            const bool is_double_cmp = col.type == ValueType::kDouble;
            if (is_double_cmp) {
              if (col.has_nan ||
                  (pred.double_payload && std::isnan(pred.double_constant))) {
                all_rows_pass = false;
                continue;
              }
              if (!col.has_double_min_max) {
                zone_rejected = true;
                break;
              }
              const double c = pred.double_payload
                                   ? pred.double_constant
                                   : static_cast<double>(pred.int_constant);
              switch (pred.op) {
                case BinaryOperation::kEquals:
                  if (c < col.min_double || c > col.max_double) {
                    zone_rejected = true;
                  } else if (col.has_null || col.min_double != c ||
                             col.max_double != c) {
                    all_rows_pass = false;
                    pred_all_pass = false;
                  }
                  break;
                case BinaryOperation::kNotEquals:
                  if (col.min_double == c && col.max_double == c) {
                    zone_rejected = true;
                  } else if (col.has_null ||
                             (col.min_double <= c && c <= col.max_double)) {
                    all_rows_pass = false;
                    pred_all_pass = false;
                  }
                  break;
                case BinaryOperation::kLessThan:
                  if (col.min_double >= c) {
                    zone_rejected = true;
                  } else if (col.has_null || !(col.max_double < c)) {
                    all_rows_pass = false;
                    pred_all_pass = false;
                  }
                  break;
                case BinaryOperation::kLessThanEquals:
                  if (col.min_double > c) {
                    zone_rejected = true;
                  } else if (col.has_null || !(col.max_double <= c)) {
                    all_rows_pass = false;
                    pred_all_pass = false;
                  }
                  break;
                case BinaryOperation::kGreaterThan:
                  if (col.max_double <= c) {
                    zone_rejected = true;
                  } else if (col.has_null || !(col.min_double > c)) {
                    all_rows_pass = false;
                    pred_all_pass = false;
                  }
                  break;
                case BinaryOperation::kGreaterThanEquals:
                  if (col.max_double < c) {
                    zone_rejected = true;
                  } else if (col.has_null || !(col.min_double >= c)) {
                    all_rows_pass = false;
                    pred_all_pass = false;
                  }
                  break;
                default:
                  all_rows_pass = false;
                  pred_all_pass = false;
                  break;
              }
            } else {
              if (!col.has_min_max) {
                zone_rejected = true;
                break;
              }
              const int64_t c = pred.int_constant;
              switch (pred.op) {
                case BinaryOperation::kEquals:
                  if (c < col.min_int || c > col.max_int) {
                    zone_rejected = true;
                  } else if (col.has_null || col.min_int != c ||
                             col.max_int != c) {
                    all_rows_pass = false;
                    pred_all_pass = false;
                  }
                  break;
                case BinaryOperation::kNotEquals:
                  if (col.min_int == c && col.max_int == c) {
                    zone_rejected = true;
                  } else if (col.has_null ||
                             (col.min_int <= c && c <= col.max_int)) {
                    all_rows_pass = false;
                    pred_all_pass = false;
                  }
                  break;
                case BinaryOperation::kLessThan:
                  if (col.min_int >= c) {
                    zone_rejected = true;
                  } else if (col.has_null || !(col.max_int < c)) {
                    all_rows_pass = false;
                    pred_all_pass = false;
                  }
                  break;
                case BinaryOperation::kLessThanEquals:
                  if (col.min_int > c) {
                    zone_rejected = true;
                  } else if (col.has_null || !(col.max_int <= c)) {
                    all_rows_pass = false;
                    pred_all_pass = false;
                  }
                  break;
                case BinaryOperation::kGreaterThan:
                  if (col.max_int <= c) {
                    zone_rejected = true;
                  } else if (col.has_null || !(col.min_int > c)) {
                    all_rows_pass = false;
                    pred_all_pass = false;
                  }
                  break;
                case BinaryOperation::kGreaterThanEquals:
                  if (col.max_int < c) {
                    zone_rejected = true;
                  } else if (col.has_null || !(col.min_int >= c)) {
                    all_rows_pass = false;
                    pred_all_pass = false;
                  }
                  break;
                default:
                  all_rows_pass = false;
                  pred_all_pass = false;
                  break;
              }
            }
            if (zone_rejected) {
              break;
            }
            if (pred_all_pass && p_idx < 64) {
              simple_all_pass_mask |= (uint64_t{1} << p_idx);
            }
          }
          if (zone_rejected) {
            continue;
          }
        }
        if (all_rows_pass) {
          if (Status st = consume(w, blk, nullptr, blk.row_count);
              st != Status::kSuccess) {
            fail(st);
            return;
          }
          continue;
        }
        (void)kleene_all_pass;
        // No shared clear(): the compaction fast path below overwrites every
        // slot it keeps and truncates the tail, while the generic path
        // clears before push_back (avoiding a full zero-fill per block).
        if (peek_ptr == nullptr && can_inline_simple &&
            row_filter_->simple.size() == 1) {
          const auto& pred = row_filter_->simple[0];
          const LSTableColumnBlock& col = blk.columns[pred.column];
          if (!col.has_null &&
              (col.type == ValueType::kInt64 || col.type == ValueType::kDate)) {
            if (simple_capacity < blk.row_count) {
              // NOLINTNEXTLINE(modernize-avoid-c-arrays): reusable scratch.
              simple_matches = std::make_unique_for_overwrite<uint32_t[]>(
                  blk.row_count);  // NOLINT(modernize-avoid-c-arrays):
                                   // runtime-sized scratch.
              simple_capacity = blk.row_count;
            }
            uint32_t* __restrict out = simple_matches.get();
            const int64_t c = pred.int_constant;
            const uint32_t n = blk.row_count;
            size_t out_idx = 0;
            // Lean-backed
            // (AnalyticalOperators/FrequencyBoundsAndOrderedFetch.lean:
            // StridedPoint_sound): when the column is FOR-encoded (1/2/4-byte
            // packed offsets, no int_cells), reject out-of-frame targets before
            // touching packed offsets and filter directly in the narrowed code
            // domain.
            if (pred.op == BinaryOperation::kEquals && col.int_cells.empty() &&
                !col.for_bytes.empty() &&
                (col.for_width == 1 || col.for_width == 2 ||
                 col.for_width == 4)) {
              const uint64_t diff = static_cast<uint64_t>(c) -
                                    static_cast<uint64_t>(col.for_base);
              const uint64_t max_off =
                  col.for_width == 1
                      ? uint64_t{0xFF}
                      : (col.for_width == 2 ? uint64_t{0xFFFF}
                                            : uint64_t{0xFFFFFFFF});
              if (c >= col.for_base && diff <= max_off) {
                if (col.for_width == 1) {
                  const auto target_code = static_cast<uint8_t>(diff);
                  const uint8_t* __restrict fb = col.for_bytes.data();
                  for (uint32_t r = 0; r < n; ++r) {
                    out[out_idx] = r;
                    out_idx += static_cast<size_t>(fb[r] == target_code);
                  }
                } else if (col.for_width == 2) {
                  const auto target_code = static_cast<uint16_t>(diff);
                  const uint8_t* __restrict fb = col.for_bytes.data();
                  for (uint32_t r = 0; r < n; ++r) {
                    uint16_t code = 0;
                    std::memcpy(&code, fb + (static_cast<size_t>(r) * 2), 2);
                    out[out_idx] = r;
                    out_idx += static_cast<size_t>(code == target_code);
                  }
                } else {
                  const auto target_code = static_cast<uint32_t>(diff);
                  const uint8_t* __restrict fb = col.for_bytes.data();
                  for (uint32_t r = 0; r < n; ++r) {
                    uint32_t code = 0;
                    std::memcpy(&code, fb + (static_cast<size_t>(r) * 4), 4);
                    out[out_idx] = r;
                    out_idx += static_cast<size_t>(code == target_code);
                  }
                }
              }
            } else if (!col.int_cells.empty()) {
              const int64_t* __restrict vals = col.int_cells.data();
              switch (pred.op) {
                case BinaryOperation::kEquals:
                  for (uint32_t r = 0; r < n; ++r) {
                    out[out_idx] = r;
                    out_idx += static_cast<size_t>(vals[r] == c);
                  }
                  break;
                case BinaryOperation::kNotEquals:
                  for (uint32_t r = 0; r < n; ++r) {
                    out[out_idx] = r;
                    out_idx += static_cast<size_t>(vals[r] != c);
                  }
                  break;
                case BinaryOperation::kLessThan:
                  for (uint32_t r = 0; r < n; ++r) {
                    out[out_idx] = r;
                    out_idx += static_cast<size_t>(vals[r] < c);
                  }
                  break;
                case BinaryOperation::kLessThanEquals:
                  for (uint32_t r = 0; r < n; ++r) {
                    out[out_idx] = r;
                    out_idx += static_cast<size_t>(vals[r] <= c);
                  }
                  break;
                case BinaryOperation::kGreaterThan:
                  for (uint32_t r = 0; r < n; ++r) {
                    out[out_idx] = r;
                    out_idx += static_cast<size_t>(vals[r] > c);
                  }
                  break;
                case BinaryOperation::kGreaterThanEquals:
                  for (uint32_t r = 0; r < n; ++r) {
                    out[out_idx] = r;
                    out_idx += static_cast<size_t>(vals[r] >= c);
                  }
                  break;
                default:
                  for (uint32_t r = 0; r < n; ++r) {
                    if (MatchIntegerCompare(vals[r], pred.op, c)) {
                      out[out_idx++] = r;
                    }
                  }
                  break;
              }
            } else {
              for (uint32_t r = 0; r < n; ++r) {
                if (MatchIntegerCompare(col.IntAt(r), pred.op, c)) {
                  out[out_idx++] = r;
                }
              }
            }
            if (out_idx == blk.row_count) {
              if (Status st = consume(w, blk, nullptr, blk.row_count);
                  st != Status::kSuccess) {
                fail(st);
                return;
              }
            } else if (out_idx != 0) {
              if (Status st = consume(w, blk, out, out_idx);
                  st != Status::kSuccess) {
                fail(st);
                return;
              }
            }
            continue;
          }
        }
        matched_rows.clear();
        for (uint32_t r = 0; r < blk.row_count; ++r) {
          if (peek_ptr != nullptr) {
            bool peek_ok = true;
            for (const IntegerPeekCompare& pred : *peek_ptr) {
              const LSTableColumnBlock& pcol = blk.columns[pred.column];
              if (pcol.IsNull(r) ||
                  !MatchIntegerCompare(pcol.IntAt(r), pred.op, pred.constant,
                                       pcol.is_unsigned)) {
                peek_ok = false;
                break;
              }
            }
            if (!peek_ok) {
              continue;
            }
          }
          if (can_inline_simple && !kleene_all_pass) {
            bool simple_ok = true;
            for (size_t p_idx = 0; p_idx < row_filter_->simple.size();
                 ++p_idx) {
              if (p_idx < 64 &&
                  (simple_all_pass_mask & (uint64_t{1} << p_idx)) != 0) {
                continue;
              }
              const auto& pred = row_filter_->simple[p_idx];
              const LSTableColumnBlock& col = blk.columns[pred.column];
              if (col.IsNull(r)) {
                simple_ok = false;
                break;
              }
              if (col.type == ValueType::kVarChar) {
                const auto p =
                    static_cast<size_t>(&pred - row_filter_->simple.data());
                if (!dictionary_matches[p].empty()) {
                  if (!dictionary_matches[p][col.DictionaryCodeAt(r)]) {
                    simple_ok = false;
                    break;
                  }
                  continue;
                }
                const std::string_view value = col.VarcharAt(r);
                const std::string_view constant =
                    pred.constant.value.varchar_value;
                bool ok = false;
                switch (pred.op) {
                  case BinaryOperation::kEquals:
                    ok = value == constant;
                    break;
                  case BinaryOperation::kNotEquals:
                    ok = value != constant;
                    break;
                  case BinaryOperation::kLessThan:
                    ok = value < constant;
                    break;
                  case BinaryOperation::kLessThanEquals:
                    ok = value <= constant;
                    break;
                  case BinaryOperation::kGreaterThan:
                    ok = value > constant;
                    break;
                  case BinaryOperation::kGreaterThanEquals:
                    ok = value >= constant;
                    break;
                  case BinaryOperation::kLike:
                  case BinaryOperation::kNotLike:
                    ok = (literal_patterns[p]
                              ? literal_patterns[p]->Matches(value)
                              : relational_detail::FastLikeMatch(value,
                                                                 constant)) ==
                         (pred.op == BinaryOperation::kLike);
                    break;
                  default:
                    break;
                }
                if (!ok) {
                  simple_ok = false;
                  break;
                }
              } else if (col.type == ValueType::kDouble) {
                const auto v = std::bit_cast<double>(col.IntAt(r));
                const double c = pred.double_payload
                                     ? pred.double_constant
                                     : static_cast<double>(pred.int_constant);
                bool ok = false;
                switch (pred.op) {
                  case BinaryOperation::kEquals:
                    ok = (v == c);
                    break;
                  case BinaryOperation::kNotEquals:
                    ok = (v != c);
                    break;
                  case BinaryOperation::kLessThan:
                    ok = (v < c);
                    break;
                  case BinaryOperation::kLessThanEquals:
                    ok = (v <= c);
                    break;
                  case BinaryOperation::kGreaterThan:
                    ok = (v > c);
                    break;
                  case BinaryOperation::kGreaterThanEquals:
                    ok = (v >= c);
                    break;
                  default:
                    ok = true;
                    break;
                }
                if (!ok) {
                  simple_ok = false;
                  break;
                }
              } else {
                if (!MatchIntegerCompare(col.IntAt(r), pred.op,
                                         pred.int_constant)) {
                  simple_ok = false;
                  break;
                }
              }
            }
            if (!simple_ok) {
              continue;
            }
          }
          matched_rows.push_back(r);
        }
        if (matched_rows.size() == blk.row_count) {
          if (Status st = consume(w, blk, nullptr, blk.row_count);
              st != Status::kSuccess) {
            fail(st);
            return;
          }
        } else if (!matched_rows.empty()) {
          if (Status st =
                  consume(w, blk, matched_rows.data(), matched_rows.size());
              st != Status::kSuccess) {
            fail(st);
            return;
          }
        }
      }
    } catch (const std::bad_alloc&) {
      fail(Status::kNoSpace);
    } catch (const std::exception& ex) {
      fail(StatusError(StatusCode::kRuntimeError, ex.what()));
    } catch (...) {
      fail(StatusError(StatusCode::kRuntimeError,
                       "lstable fold scan worker failed"));
    }
  };
  const Status parallel_status = RunParallelTasks(fold_workers, run_worker);
  if (parallel_status != Status::kSuccess) {
    fail(parallel_status);
  }
  if (failed.load(std::memory_order_acquire)) {
    FailWith(error);
    return error;
  }
  return true;
} catch (const std::bad_alloc&) {
  // Store preparation and the shared-pool callback wrapper allocate before
  // entering a worker. Keep those failures inside the same Status boundary.
  FailWith(Status::kNoSpace);
  return Status::kNoSpace;
} catch (...) {
  FailWith(Status::kRuntimeError);
  return Status::kRuntimeError;
}

bool ParallelScan::HasSignedIntegerColumn(size_t offset) const {
  if (projection_) {
    if (offset >= projection_->size()) {
      return false;
    }
    offset = (*projection_)[offset];
  }
  return offset < table_->GetSchema().ColumnCount() &&
         table_->GetSchema().GetColumn(offset).Type() == ValueType::kInt64 &&
         !table_->GetSchema().GetColumn(offset).IsUnsigned();
}

void ParallelScan::Start(size_t batch_size) {
  std::scoped_lock lock(mutex_);
  if (started_) {
    return;
  }
  started_ = true;
  if (RejectedByIntegerMembership()) {
    next_out_morsel_ = morsels_.size();
    return;
  }
  if (morsels_.empty()) {
    return;
  }
  // A fold may prepare just its keys and then decline (predicate, budget,
  // or snapshot eligibility). The normal scan still owes its full payload.
  if (lstable_store_) {
    for (size_t c = 0; c < OutputColumnCount(); ++c) {
      if (!lstable_store_->HasColumn(TableColumnSlot(c))) {
        lstable_store_.reset();
        break;
      }
    }
  }
  const int64_t thread_deadline_ns = Transaction::ThreadStatementDeadlineNs();
  workers_.reserve(worker_count_);
  for (size_t worker = 0; worker < worker_count_; ++worker) {
    try {
      workers_.emplace_back([this, batch_size, worker, thread_deadline_ns] {
        Transaction::ScopedThreadStatementDeadline deadline_guard(
            thread_deadline_ns);
        RunWorker(batch_size, worker);
      });
    } catch (...) {
      // Thread creation can fail (e.g. resource_unavailable). Static
      // rotation gives worker w sole ownership of morsels w, w+W, ...; a
      // worker that never started leaves those morsels unread, and the
      // survivors would keep decoding into a queue nobody drains. Stop the
      // launched workers as well and surface the sticky error before any
      // row is handed out (mirrors ParallelIndexScan::Start).
      if (worker_error_ == Status::kSuccess) {
        worker_error_ =
            StatusFromCurrentException("parallel scan worker failed");
      }
      cancelled_.store(true, std::memory_order_release);
      space_cv_.notify_all();
      break;
    }
  }
  ready_cv_.notify_all();
}

void ParallelScan::RunWorker(size_t batch_size, size_t worker_index) {
  const auto report_error = [this](Status st) {
    {
      std::scoped_lock lock(mutex_);
      if (worker_error_ == Status::kSuccess) {
        worker_error_ = std::move(st);
      }
      cancelled_.store(true, std::memory_order_release);
    }
    ready_cv_.notify_all();
    space_cv_.notify_all();
  };
  const auto report_missing_column = [&report_error] {
    report_error(StatusError(StatusCode::kCorrupt,
                             "LSTable block lacks a filter column"));
  };
  try {
    // The projection layout never changes during the scan, so build the type
    // vector once and reuse it for every chunk refill.
    std::vector<ValueType> projection_types;
    if (projection_) {
      projection_types.reserve(projection_->size());
      for (slot_t slot : *projection_) {
        projection_types.push_back(table_->GetSchema().GetColumn(slot).Type());
      }
    } else {
      projection_types.reserve(table_->GetSchema().ColumnCount());
      for (size_t i = 0; i < table_->GetSchema().ColumnCount(); ++i) {
        projection_types.push_back(table_->GetSchema().GetColumn(i).Type());
      }
    }
    // A/B hatch: TINYLAMB_DISABLE_CHUNK_COPY_APPEND=1 restores move-append.
    static const bool copy_append_disabled =
        ::tinylamb::platform::GetEnv("TINYLAMB_DISABLE_CHUNK_COPY_APPEND") !=
        nullptr;
    // When the chunk layout holds only fixed-width cells (INT64/DATE/DOUBLE,
    // NULLs), appending by const reference is strictly cheaper than moving:
    // the copy is a scalar push per column, and the iterator keeps reusing
    // its decode buffer instead of re-allocating a fresh values vector (plus
    // fresh string cells) after every accepted row hands its old one to the
    // chunk.  VARCHAR/ARRAY layouts keep the move so long text still changes
    // hands without a deep copy.
    bool copy_append = !copy_append_disabled;
    for (const ValueType type : projection_types) {
      if (type == ValueType::kVarChar || type == ValueType::kArray) {
        copy_append = false;
        break;
      }
    }
    // Static rotation: worker w decodes morsels w, w+W, w+2W, ... .  The
    // atomic counter this replaced handed morsels to whichever worker grabbed
    // them; combined with the ordered drain below it would even deadlock (a
    // worker blocked on a full queue holds a later morsel while the morsel
    // the consumer waits for is still unclaimed).  Fixed ownership keeps
    // every morsel in flight under its owner from the start.
    for (size_t morsel_index = worker_index; morsel_index < morsels_.size();
         morsel_index += worker_count_) {
      if (cancelled_.load(std::memory_order_relaxed)) {
        return;
      }
      if (const Status ts = CheckScanTimeout(); ts != Status::kSuccess) {
        report_error(ts);
        return;
      }
      const std::vector<IntegerPeekCompare>* peek_ptr =
          peek_compares_.empty() ? nullptr : &peek_compares_;
      if (lstable_store_ != nullptr && !txn_->HasAnyPageVersionChains()) {
        DataChunk chunk;
        if (projection_) {
          chunk.Initialize(projection_types, batch_size);
        } else {
          chunk.Initialize(table_->GetSchema(), batch_size);
        }
        const size_t out_cols = projection_types.size();
        Row row_scratch{std::vector<Value>(out_cols)};
        const bool can_inline_simple =
            row_filter_ != nullptr && !row_filter_->compile_decided_reject &&
            row_filter_->disjunctive_branches.empty() && !projection_;
        bool all_simple_inline = can_inline_simple;
        if (can_inline_simple) {
          for (const auto& pred : row_filter_->simple) {
            if (pred.column_payload ||
                pred.column >= table_->GetSchema().ColumnCount()) {
              all_simple_inline = false;
              break;
            }
            const auto& col_def = table_->GetSchema().GetColumn(pred.column);
            const bool ok_double =
                col_def.Type() == ValueType::kDouble &&
                (pred.double_payload ||
                 (pred.int_payload && !pred.constant.IsUnsigned() &&
                  pred.int_constant >= -(int64_t{1} << 53) &&
                  pred.int_constant <= (int64_t{1} << 53)));
            const bool ok_int = (col_def.Type() == ValueType::kInt64 ||
                                 col_def.Type() == ValueType::kDate) &&
                                !col_def.IsUnsigned() && pred.int_payload &&
                                !pred.constant.IsUnsigned();
            if (!ok_double && !ok_int) {
              all_simple_inline = false;
              break;
            }
          }
        }
        const bool skip_worker_filter =
            all_simple_inline && row_filter_->prefix_in.empty() &&
            row_filter_->prebuilt_membership.empty() &&
            row_filter_->prebuilt_scalar_compare.empty() &&
            row_filter_->residual.empty();
        const char* disable_kleene =
            ::tinylamb::platform::GetEnv("TINYLAMB_DISABLE_BLOCK_KLEENE");
        const bool kleene_enabled =
            disable_kleene == nullptr || disable_kleene[0] != '1';

        for (const page_id_t pid : morsels_[morsel_index]) {
          if (cancelled_.load(std::memory_order_relaxed)) {
            return;
          }
          if (const Status ts = CheckScanTimeout(); ts != Status::kSuccess) {
            report_error(ts);
            return;
          }
          if (row_filter_ != nullptr && row_filter_->compile_decided_reject) {
            continue;
          }
          const LSTablePageBlock* blk = lstable_store_->FindBlock(pid);
          if (blk == nullptr || blk->row_count == 0) {
            continue;
          }
          if (!blk->MatchesZoneMaps(peek_ptr, nullptr, std::nullopt)) {
            continue;
          }
          if (HasRuntimeFilters()) {
            bool rf_block_rejected = false;
            for (const IntRuntimeFilterEntry& rf : runtime_filters_) {
              if (rf.group->RejectsAll()) {
                rf.group->RecordRejected(blk->row_count);
                rf_block_rejected = true;
                break;
              }
              if (rf.table_col < blk->columns.size()) {
                const LSTableColumnBlock& rcol = blk->columns[rf.table_col];
                if (!rcol.has_min_max ||
                    (!rcol.is_unsigned &&
                     rf.group->RejectRange(rcol.min_int, rcol.max_int))) {
                  rf.group->RecordRejected(blk->row_count);
                  rf_block_rejected = true;
                  break;
                }
              }
            }
            if (!rf_block_rejected) {
              for (const VarcharRuntimeFilterEntry& vf :
                   varchar_runtime_filters_) {
                if (vf.group->RejectsAll()) {
                  vf.group->RecordRejected(blk->row_count);
                  rf_block_rejected = true;
                  break;
                }
              }
            }
            if (!rf_block_rejected) {
              for (const CompositeRuntimeFilterEntry& cf :
                   composite_runtime_filters_) {
                if (cf.group->RejectsAll()) {
                  cf.group->RecordRejected(blk->row_count);
                  rf_block_rejected = true;
                  break;
                }
              }
            }
            if (rf_block_rejected) {
              continue;
            }
          }
          bool kleene_all_pass = !row_filter_conjuncts_.empty();
          if (!row_filter_conjuncts_.empty()) {
            if (kleene_enabled) {
              // Lean proof: lean/TinylambOpt/BlockKleene.lean
              //   (aeval_contains_ceval, block_kleene_sound,
              //    block_all_pass_sound)
              bool kleene_skip = false;
              for (const Expression& conj : row_filter_conjuncts_) {
                const KleeneMask m =
                    EvaluateBlockKleene(conj, table_->GetSchema(), *blk);
                if (BlockKleeneCanSkip(m)) {
                  kleene_skip = true;
                  break;
                }
                if (!BlockKleeneAllPass(m)) {
                  kleene_all_pass = false;
                }
              }
              if (kleene_skip) {
                continue;
              }
            } else {
              kleene_all_pass = false;
            }
          }
          if (can_inline_simple && !kleene_all_pass) {
            bool zone_rejected = false;
            for (const auto& pred : row_filter_->simple) {
              if (pred.column_payload) {
                continue;
              }
              if (pred.column >= blk->columns.size()) {
                report_missing_column();
                return;
              }
              const LSTableColumnBlock& col = blk->columns[pred.column];
              const bool is_double_cmp =
                  col.type == ValueType::kDouble &&
                  (pred.double_payload ||
                   (pred.int_payload && !pred.constant.IsUnsigned() &&
                    pred.int_constant >= -(int64_t{1} << 53) &&
                    pred.int_constant <= (int64_t{1} << 53)));
              const bool is_int_cmp = (col.type == ValueType::kInt64 ||
                                       col.type == ValueType::kDate) &&
                                      !col.is_unsigned && pred.int_payload &&
                                      !pred.constant.IsUnsigned();
              if (is_double_cmp) {
                if (col.has_nan ||
                    (pred.double_payload && std::isnan(pred.double_constant))) {
                  continue;
                }
                if (!col.has_double_min_max) {
                  zone_rejected = true;
                  break;
                }
                const double c = pred.double_payload
                                     ? pred.double_constant
                                     : static_cast<double>(pred.int_constant);
                switch (pred.op) {
                  case BinaryOperation::kEquals:
                    if (c < col.min_double || c > col.max_double) {
                      zone_rejected = true;
                    }
                    break;
                  case BinaryOperation::kNotEquals:
                    if (col.min_double == c && col.max_double == c) {
                      zone_rejected = true;
                    }
                    break;
                  case BinaryOperation::kLessThan:
                    if (col.min_double >= c) {
                      zone_rejected = true;
                    }
                    break;
                  case BinaryOperation::kLessThanEquals:
                    if (col.min_double > c) {
                      zone_rejected = true;
                    }
                    break;
                  case BinaryOperation::kGreaterThan:
                    if (col.max_double <= c) {
                      zone_rejected = true;
                    }
                    break;
                  case BinaryOperation::kGreaterThanEquals:
                    if (col.max_double < c) {
                      zone_rejected = true;
                    }
                    break;
                  default:
                    break;
                }
              } else if (is_int_cmp) {
                if (!col.has_min_max) {
                  zone_rejected = true;
                  break;
                }
                const int64_t c = pred.int_constant;
                switch (pred.op) {
                  case BinaryOperation::kEquals:
                    if (c < col.min_int || c > col.max_int) {
                      zone_rejected = true;
                    }
                    break;
                  case BinaryOperation::kNotEquals:
                    if (col.min_int == c && col.max_int == c) {
                      zone_rejected = true;
                    }
                    break;
                  case BinaryOperation::kLessThan:
                    if (col.min_int >= c) {
                      zone_rejected = true;
                    }
                    break;
                  case BinaryOperation::kLessThanEquals:
                    if (col.min_int > c) {
                      zone_rejected = true;
                    }
                    break;
                  case BinaryOperation::kGreaterThan:
                    if (col.max_int <= c) {
                      zone_rejected = true;
                    }
                    break;
                  case BinaryOperation::kGreaterThanEquals:
                    if (col.max_int < c) {
                      zone_rejected = true;
                    }
                    break;
                  default:
                    break;
                }
              }
              if (zone_rejected) {
                break;
              }
            }
            if (zone_rejected) {
              continue;
            }
          }

          std::string rf_tuple_buf;
          BatchedRejectCounts blk_int_rejected;
          BatchedRejectCounts blk_varchar_rejected;
          BatchedRejectCounts blk_composite_rejected;
          struct BlockRejectFlushGuard {
            BatchedRejectCounts& ic;
            BatchedRejectCounts& vc;
            BatchedRejectCounts& cc;
            const std::vector<IntRuntimeFilterEntry>& rf;
            const std::vector<VarcharRuntimeFilterEntry>& vf;
            const std::vector<CompositeRuntimeFilterEntry>& cf;
            ~BlockRejectFlushGuard() {
              if (!rf.empty()) {
                ic.Flush(rf);
              }
              if (!vf.empty()) {
                vc.Flush(vf);
              }
              if (!cf.empty()) {
                cc.Flush(cf);
              }
            }
          } blk_reject_flush{
              blk_int_rejected,         blk_varchar_rejected,
              blk_composite_rejected,   runtime_filters_,
              varchar_runtime_filters_, composite_runtime_filters_};
          for (uint32_t r = 0; r < blk->row_count; ++r) {
            if (HasRuntimeFilters()) {
              bool rf_rejected = false;
              for (size_t ri = 0; ri < runtime_filters_.size(); ++ri) {
                const IntRuntimeFilterEntry& rf = runtime_filters_[ri];
                if (rf.table_col >= blk->columns.size()) {
                  continue;
                }
                const LSTableColumnBlock& rcol = blk->columns[rf.table_col];
                if (rcol.IsNull(r) ||
                    (!rcol.is_unsigned && rf.group->Reject(rcol.IntAt(r)))) {
                  blk_int_rejected.Add(ri);
                  rf_rejected = true;
                  break;
                }
              }
              if (!rf_rejected) {
                for (size_t vi = 0; vi < varchar_runtime_filters_.size();
                     ++vi) {
                  const VarcharRuntimeFilterEntry& vf =
                      varchar_runtime_filters_[vi];
                  if (vf.table_col >= blk->columns.size()) {
                    continue;
                  }
                  const LSTableColumnBlock& vcol = blk->columns[vf.table_col];
                  if (vcol.IsNull(r) ||
                      (vcol.type == ValueType::kVarChar &&
                       vf.group->RejectString(vcol.VarcharAt(r)))) {
                    blk_varchar_rejected.Add(vi);
                    rf_rejected = true;
                    break;
                  }
                }
              }
              if (!rf_rejected && !composite_runtime_filters_.empty()) {
                for (size_t ci = 0; ci < composite_runtime_filters_.size();
                     ++ci) {
                  const CompositeRuntimeFilterEntry& cf =
                      composite_runtime_filters_[ci];
                  rf_tuple_buf.clear();
                  bool any_null = false;
                  bool type_ok = true;
                  for (size_t i = 0; i < cf.table_cols.size(); ++i) {
                    const slot_t tc = cf.table_cols[i];
                    if (tc >= blk->columns.size() ||
                        blk->columns[tc].IsNull(r)) {
                      any_null = true;
                      break;
                    }
                    const LSTableColumnBlock& ccol = blk->columns[tc];
                    if (ccol.type == ValueType::kInt64 ||
                        ccol.type == ValueType::kDate) {
                      AppendTupleKeyInt64(&rf_tuple_buf, ccol.IntAt(r));
                    } else if (ccol.type == ValueType::kVarChar) {
                      AppendTupleKeyString(&rf_tuple_buf, ccol.VarcharAt(r),
                                           cf.case_insensitive[i]);
                    } else {
                      type_ok = false;
                      break;
                    }
                  }
                  if (any_null ||
                      (type_ok && cf.group->RejectString(rf_tuple_buf))) {
                    blk_composite_rejected.Add(ci);
                    rf_rejected = true;
                    break;
                  }
                }
              }
              if (rf_rejected) {
                continue;
              }
            }
            if (peek_ptr != nullptr) {
              bool peek_ok = true;
              for (const IntegerPeekCompare& pred : *peek_ptr) {
                const LSTableColumnBlock& pcol = blk->columns[pred.column];
                if (pcol.IsNull(r) ||
                    !MatchIntegerCompare(pcol.IntAt(r), pred.op, pred.constant,
                                         pcol.is_unsigned)) {
                  peek_ok = false;
                  break;
                }
              }
              if (!peek_ok) {
                continue;
              }
            }
            if (can_inline_simple && !kleene_all_pass) {
              bool simple_ok = true;
              for (const auto& pred : row_filter_->simple) {
                if (pred.column_payload) {
                  continue;
                }
                if (pred.column >= blk->columns.size()) {
                  report_missing_column();
                  return;
                }
                const LSTableColumnBlock& col = blk->columns[pred.column];
                const bool is_double_cmp =
                    col.type == ValueType::kDouble &&
                    (pred.double_payload ||
                     (pred.int_payload && !pred.constant.IsUnsigned() &&
                      pred.int_constant >= -(int64_t{1} << 53) &&
                      pred.int_constant <= (int64_t{1} << 53)));
                const bool is_int_cmp = (col.type == ValueType::kInt64 ||
                                         col.type == ValueType::kDate) &&
                                        !col.is_unsigned && pred.int_payload &&
                                        !pred.constant.IsUnsigned();
                if (!is_double_cmp && !is_int_cmp) {
                  continue;
                }
                if (col.IsNull(r)) {
                  simple_ok = false;
                  break;
                }
                if (is_double_cmp) {
                  const auto v = std::bit_cast<double>(col.IntAt(r));
                  const double c = pred.double_payload
                                       ? pred.double_constant
                                       : static_cast<double>(pred.int_constant);
                  bool ok = false;
                  switch (pred.op) {
                    case BinaryOperation::kEquals:
                      ok = (v == c);
                      break;
                    case BinaryOperation::kNotEquals:
                      ok = (v != c);
                      break;
                    case BinaryOperation::kLessThan:
                      ok = (v < c);
                      break;
                    case BinaryOperation::kLessThanEquals:
                      ok = (v <= c);
                      break;
                    case BinaryOperation::kGreaterThan:
                      ok = (v > c);
                      break;
                    case BinaryOperation::kGreaterThanEquals:
                      ok = (v >= c);
                      break;
                    default:
                      ok = true;
                      break;
                  }
                  if (!ok) {
                    simple_ok = false;
                    break;
                  }
                } else {
                  if (!MatchIntegerCompare(col.IntAt(r), pred.op,
                                           pred.int_constant)) {
                    simple_ok = false;
                    break;
                  }
                }
              }
              if (!simple_ok) {
                continue;
              }
            }
            for (size_t i = 0; i < out_cols; ++i) {
              const slot_t full_col =
                  projection_ ? (*projection_)[i] : static_cast<slot_t>(i);
              const LSTableColumnBlock& col = blk->columns[full_col];
              Value& cell = row_scratch[i];
              if (col.IsNull(r)) {
                cell = Value();
                continue;
              }
              switch (col.type) {
                case ValueType::kInt64:
                  cell = Value(col.IntAt(r));
                  if (col.is_unsigned) {
                    cell.SetUnsigned();
                  }
                  break;
                case ValueType::kDate:
                  cell.type = ValueType::kDate;
                  cell.value.int_value = col.IntAt(r);
                  break;
                case ValueType::kDouble:
                  cell = Value(std::bit_cast<double>(col.IntAt(r)));
                  break;
                case ValueType::kVarChar:
                  cell = Value(std::string(col.VarcharAt(r)));
                  break;
                case ValueType::kBytes:
                  cell = Value::Bytes(col.VarcharAt(r));
                  break;
                default:
                  cell = Value();
                  break;
              }
            }
            const RowPosition position(pid, blk->SlotAt(r));
            if (row_filter_ != nullptr && !skip_worker_filter &&
                !kleene_all_pass) {
              const int decision = relational_detail::MatchScanFilterWorker(
                  row_scratch, RowSchema(), *row_filter_,
                  *row_filter_programs_);
              if (decision == 0) {
                continue;
              }
              if (decision == 2) {
                if (!chunk.Empty()) {
                  if (!Enqueue(morsel_index, std::move(chunk))) {
                    return;
                  }
                  chunk = DataChunk{};
                  if (projection_) {
                    chunk.Initialize(projection_types, batch_size);
                  } else {
                    chunk.Initialize(table_->GetSchema(), batch_size);
                  }
                }
                DataChunk deferred_chunk;
                if (projection_) {
                  deferred_chunk.Initialize(projection_types, 1);
                } else {
                  deferred_chunk.Initialize(table_->GetSchema(), 1);
                }
                deferred_chunk.Append(static_cast<const Row&>(row_scratch),
                                      position);
                if (!Enqueue(morsel_index, std::move(deferred_chunk),
                             /*needs_recheck=*/true)) {
                  return;
                }
                continue;
              }
            }
            chunk.Append(static_cast<const Row&>(row_scratch), position);
            if (chunk.Size() == batch_size) {
              if (!Enqueue(morsel_index, std::move(chunk))) {
                return;
              }
              chunk = DataChunk{};
              if (projection_) {
                chunk.Initialize(projection_types, batch_size);
              } else {
                chunk.Initialize(table_->GetSchema(), batch_size);
              }
            }
          }
        }
        if (!chunk.Empty()) {
          if (!Enqueue(morsel_index, std::move(chunk))) {
            return;
          }
          chunk = DataChunk{};
        }
        {
          std::scoped_lock lock(mutex_);
          morsels_done_[morsel_index] = true;
        }
        ready_cv_.notify_all();
        continue;
      }
      Iterator iterator =
          table_->BeginMorselScan(*txn_, morsels_[morsel_index], projection_,
                                  nullptr, std::nullopt, peek_ptr);
      for (size_t ri = 0; ri < runtime_filters_.size(); ++ri) {
        const auto& rf = runtime_filters_[ri];
        if (ri == 0) {
          iterator.SetRuntimeFilter(rf.group.get(), rf.table_col, rf.type);
        } else {
          iterator.AddExtraRuntimeFilter(rf.group.get(), rf.table_col, rf.type);
        }
      }
      for (const VarcharRuntimeFilterEntry& vf : varchar_runtime_filters_) {
        iterator.AddVarcharRuntimeFilter(vf.group.get(), vf.table_col);
      }
      for (const CompositeRuntimeFilterEntry& cf : composite_runtime_filters_) {
        std::vector<uint8_t> ci_flags;
        ci_flags.reserve(cf.case_insensitive.size());
        for (const bool ci : cf.case_insensitive) {
          ci_flags.push_back(ci ? 1 : 0);
        }
        iterator.AddCompositeRuntimeFilter(cf.group.get(), cf.table_cols,
                                           ci_flags);
      }
      // The layout never changes across refill, so Initialize is the single
      // reset path for both the first and subsequent chunks.
      DataChunk chunk;
      if (projection_) {
        chunk.Initialize(projection_types, batch_size);
      } else {
        chunk.Initialize(table_->GetSchema(), batch_size);
      }
      std::string iter_tuple_buf;
      BatchedRejectCounts iter_varchar_rejected;
      BatchedRejectCounts iter_composite_rejected;
      struct IterRejectFlushGuard {
        BatchedRejectCounts& vc;
        BatchedRejectCounts& cc;
        const std::vector<VarcharRuntimeFilterEntry>& vf;
        const std::vector<CompositeRuntimeFilterEntry>& cf;
        ~IterRejectFlushGuard() {
          if (!vf.empty()) {
            vc.Flush(vf);
          }
          if (!cf.empty()) {
            cc.Flush(cf);
          }
        }
      } iter_reject_flush{iter_varchar_rejected, iter_composite_rejected,
                          varchar_runtime_filters_, composite_runtime_filters_};
      while (iterator.IsValid()) {
        if (cancelled_.load(std::memory_order_relaxed)) {
          iterator.DropPageLatch();
          return;
        }
        const RowPosition position = iterator.Position();
        if (!varchar_runtime_filters_.empty() ||
            !composite_runtime_filters_.empty()) {
          const Row& row = *iterator;
          bool rf_rejected = false;
          if (!iterator.EnforcesVarcharRuntimeFilters()) {
            for (size_t vi = 0; vi < varchar_runtime_filters_.size(); ++vi) {
              const VarcharRuntimeFilterEntry& vf =
                  varchar_runtime_filters_[vi];
              if (vf.output_col >= row.Count() || row[vf.output_col].IsNull() ||
                  (row[vf.output_col].type == ValueType::kVarChar &&
                   vf.group->RejectString(
                       row[vf.output_col].value.varchar_value))) {
                iter_varchar_rejected.Add(vi);
                rf_rejected = true;
                break;
              }
            }
          }
          if (!rf_rejected && !iterator.EnforcesCompositeRuntimeFilters() &&
              !composite_runtime_filters_.empty()) {
            for (size_t ci = 0; ci < composite_runtime_filters_.size(); ++ci) {
              const CompositeRuntimeFilterEntry& cf =
                  composite_runtime_filters_[ci];
              iter_tuple_buf.clear();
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
                  AppendTupleKeyInt64(&iter_tuple_buf, v.value.int_value);
                } else if (v.type == ValueType::kVarChar) {
                  AppendTupleKeyString(&iter_tuple_buf, v.value.varchar_value,
                                       cf.case_insensitive[i]);
                } else {
                  type_ok = false;
                  break;
                }
              }
              if (any_null ||
                  (type_ok && cf.group->RejectString(iter_tuple_buf))) {
                iter_composite_rejected.Add(ci);
                rf_rejected = true;
                break;
              }
            }
          }
          if (rf_rejected) {
            ++iterator;
            continue;
          }
        }
        if (row_filter_ != nullptr) {
          // Decide the row inside the decode worker: rejected rows never
          // reach a chunk, so the consumer thread pays nothing for them.
          const int decision = relational_detail::MatchScanFilterWorker(
              *iterator, RowSchema(), *row_filter_, *row_filter_programs_);
          if (decision == 0) {
            ++iterator;
            continue;
          }
          if (decision == 2) {
            // The program raised; enqueue the row in-order for context-free
            // AST re-check on the consumer thread so early-stopping consumers
            // like LIMIT observe the exact same errors and rows as serial
            // Selection (#39406).
            Row deferred_row = *iterator;
            ++iterator;
            iterator.DropPageLatch();
            if (!chunk.Empty()) {
              if (!Enqueue(morsel_index, std::move(chunk))) {
                return;
              }
              chunk = DataChunk{};
              if (projection_) {
                chunk.Initialize(projection_types, batch_size);
              } else {
                chunk.Initialize(table_->GetSchema(), batch_size);
              }
            }
            DataChunk deferred_chunk;
            if (projection_) {
              deferred_chunk.Initialize(projection_types, 1);
            } else {
              deferred_chunk.Initialize(table_->GetSchema(), 1);
            }
            deferred_chunk.Append(std::move(deferred_row), position);
            if (!Enqueue(morsel_index, std::move(deferred_chunk),
                         /*needs_recheck=*/true)) {
              return;
            }
            continue;
          }
        }
        if (copy_append) {
          chunk.Append(static_cast<const Row&>(*iterator), position);
        } else {
          chunk.Append(std::move(*iterator), position);
        }
        ++iterator;
        if (chunk.Size() == batch_size) {
          // Never block on a full output queue while holding a page latch:
          // a writer waiting for that latch could be the very consumer that
          // would otherwise drain the queue.
          iterator.DropPageLatch();
          if (!Enqueue(morsel_index, std::move(chunk))) {
            return;
          }
          // The chunk above was handed off; start the refill from a
          // well-defined state instead of re-initializing a moved-from one.
          chunk = DataChunk{};
          if (projection_) {
            chunk.Initialize(projection_types, batch_size);
          } else {
            chunk.Initialize(table_->GetSchema(), batch_size);
          }
        }
      }
      bool scan_failed = false;
      if (iterator.GetStatus() != Status::kSuccess) {
        std::scoped_lock lock(mutex_);
        if (worker_status_ == Status::kSuccess) {
          worker_status_ = iterator.GetStatus();
        }
        cancelled_.store(true, std::memory_order_release);
        scan_failed = true;
      }
      iterator.DropPageLatch();

      if (!scan_failed && !chunk.Empty()) {
        if (!Enqueue(morsel_index, std::move(chunk))) {
          return;
        }
        // Handing off moved out of `chunk`; restore a well-defined state so
        // the next morsel iteration starts from a fresh object.
        chunk = DataChunk{};
      }
      {
        // The morsel is fully decoded and all of its chunks are queued; the
        // consumer may now advance past it once it drained them (an empty
        // morsel records only this flag).
        std::scoped_lock lock(mutex_);
        morsels_done_[morsel_index] = true;
      }
      ready_cv_.notify_all();
    }
  } catch (...) {
    std::scoped_lock lock(mutex_);
    if (worker_error_ == Status::kSuccess) {
      worker_error_ = StatusFromCurrentException("parallel scan worker failed");
    }
    cancelled_.store(true, std::memory_order_release);
  }
  ready_cv_.notify_all();
  space_cv_.notify_all();
}

bool ParallelScan::Enqueue(size_t morsel_index, DataChunk chunk,
                           bool needs_recheck) {
  std::unique_lock lock(mutex_);
  // Backpressure with an escape hatch: the queue cap applies to chunks of
  // morsels ahead of the consumer, but a chunk the consumer is currently
  // waiting for (morsel_index <= next_out_morsel_) is always admitted.  With
  // static morsel ownership this is what makes progress unconditional: the
  // owner of the waited-for morsel is the only worker that works on morsels
  // <= next_out_morsel_ before it, so it can never be the one blocked.
  const auto can_enqueue = [&] {
    return cancelled_.load(std::memory_order_relaxed) ||
           inflight_chunks_ < max_ready_chunks_ ||
           morsel_index <= next_out_morsel_;
  };
  if (!can_enqueue()) {
    ++space_waiters_;
    struct WaiterGuard {
      size_t& count;
      ~WaiterGuard() { --count; }
    } waiter_guard{space_waiters_};
    space_cv_.wait(lock, can_enqueue);
  }
  if (cancelled_.load(std::memory_order_relaxed)) {
    return false;
  }
  ++inflight_chunks_;
  inflight_[morsel_index].push_back(
      InflightChunk{.chunk = std::move(chunk), .needs_recheck = needs_recheck});
  lock.unlock();
  ready_cv_.notify_one();
  return true;
}

size_t ParallelScan::NextBatch(DataChunk* destination, size_t max_rows) {
  if (typed_folded_) {
    destination->Reset();
    return 0;
  }
  destination->Reset();
  if (max_rows == 0) {
    return 0;
  }

  // Workers use a fixed chunk size; per-consumer max_rows is absorbed by the
  // pending_ split below so the first caller cannot dictate global capacity.
  Start(kDefaultVectorSize);
  const auto report_worker_failure = [&] {
    const Status& status =
        worker_error_ != Status::kSuccess ? worker_error_ : worker_status_;
    if (status == Status::kSuccess) {
      return false;
    }
    FailWith(status);
    destination->Reset();
    return true;
  };
  while (destination->Size() < max_rows) {
    if (pending_) {
      {
        std::scoped_lock lock(mutex_);
        if (report_worker_failure()) {
          return 0;
        }
      }
      while (pending_offset_ < pending_->Size() &&
             destination->Size() < max_rows) {
        destination->AppendFrom(*pending_, pending_offset_++);
      }
      if (pending_offset_ == pending_->Size()) {
        pending_.reset();
        pending_offset_ = 0;
      } else {
        return destination->Size();
      }
    }

    std::unique_lock lock(mutex_);
    ready_cv_.wait(lock, [&] {
      return cancelled_.load(std::memory_order_relaxed) ||
             worker_error_ != Status::kSuccess ||
             worker_status_ != Status::kSuccess ||
             next_out_morsel_ >= morsels_.size() ||
             morsels_done_[next_out_morsel_] || [&] {
               auto it = inflight_.find(next_out_morsel_);
               return it != inflight_.end() && !it->second.empty();
             }();
    });
    if (report_worker_failure()) {
      return 0;
    }
    if (cancelled_.load(std::memory_order_relaxed)) {
      return destination->Size();
    }
    if (next_out_morsel_ >= morsels_.size()) {
      lock.unlock();
      // Every morsel is decoded and drained; rows parked by the worker
      // filter (programs raised) are re-checked here before reporting
      // end-of-scan, so their survivors are not silently dropped.
      DrainDeferred(destination, max_rows);
      if (GetStatus() != Status::kSuccess) {
        destination->Reset();
      }
      return destination->Size();
    }
    std::deque<InflightChunk>& queue = inflight_[next_out_morsel_];
    if (queue.empty()) {
      // The morsel finished with nothing queued (all rows filtered out):
      // advance past it instead of reporting a false end-of-scan.
      inflight_.erase(next_out_morsel_);
      ++next_out_morsel_;
      // Advancing the admission boundary can turn a parked producer's
      // Enqueue predicate (morsel_index <= next_out_morsel_) true.  Without
      // a wakeup here the consumer sleeps on ready_cv_ waiting for chunks
      // only that producer may push while the producer sleeps on space_cv_
      // with a stale predicate evaluation — a permanent deadlock.  notify_
      // all, not one: a single wakeup can be consumed by a producer of a
      // later morsel whose predicate stays false, sending it straight back
      // to sleep while the admissible producer keeps waiting.
      if (space_waiters_ > 0) {
        space_cv_.notify_all();
      }
      continue;
    }
    InflightChunk entry = std::move(queue.front());
    queue.pop_front();
    --inflight_chunks_;
    const bool wake_producers = space_waiters_ > 0;
    lock.unlock();
    // Same reasoning as above: whichever parked producer is admissible (the
    // freed slot or the admission hatch) must actually observe the state
    // change, and one random wakeup cannot guarantee that. Only notify when at
    // least one producer is actually parked on space_cv_.
    if (wake_producers) {
      space_cv_.notify_all();
    }

    DataChunk chunk;
    if (entry.needs_recheck && row_filter_ != nullptr) {
      const Schema& row_schema = RowSchema();
      chunk.Reset(row_schema, entry.chunk.Size());
      for (size_t index = 0; index < entry.chunk.Size(); ++index) {
        const Row row = entry.chunk.RowAt(index);
        StatusOr<bool> pass = relational_detail::EvaluateConjunctsTolerant(
            row_filter_conjuncts_, [&](const Expression& conjunct) {
              return conjunct->TryEvaluate(row, row_schema);
            });
        if (!pass.HasValue()) {
          FailWith(pass.GetStatus());
          cancelled_.store(true, std::memory_order_release);
          space_cv_.notify_all();
          destination->Reset();
          return 0;
        }
        if (pass.Value()) {
          chunk.Append(row, entry.chunk.PositionAt(index));
        }
      }
      if (chunk.Empty()) {
        continue;
      }
    } else {
      chunk = std::move(entry.chunk);
    }

    if (destination->Size() == 0 && chunk.Size() <= max_rows) {
      // Whole-chunk handover keeps the chunk's zone maps intact (move
      // instead of a row-wise re-append).
      *destination = std::move(chunk);
      return destination->Size();
    }
    const size_t room = max_rows - destination->Size();
    if (chunk.Size() > room) {
      pending_ = std::move(chunk);
      pending_offset_ = 0;
      while (destination->Size() < max_rows) {
        destination->AppendFrom(*pending_, pending_offset_++);
      }
      return destination->Size();
    }
    for (size_t index = 0; index < chunk.Size(); ++index) {
      destination->AppendFrom(chunk, index);
    }
  }
  return destination->Size();
}

size_t ParallelScan::DrainDeferred(DataChunk* destination, size_t max_rows) {
  if (row_filter_ == nullptr || deferred_drained_) {
    return 0;
  }
  if (deferred_offset_ >= deferred_.size()) {
    deferred_drained_ = true;
    return 0;
  }
  // All workers are done, so deferred_ is stable; take the lock once for
  // the happens-before edge with the worker pushes.  Park order was racy
  // across workers; drain in physical row order so a raised program cannot
  // make the surviving row order scheduling-dependent.
  {
    std::scoped_lock deferred_lock(deferred_mutex_);
    std::sort(deferred_.begin() + static_cast<std::ptrdiff_t>(deferred_offset_),
              deferred_.end(), [](const auto& lhs, const auto& rhs) {
                return std::tie(lhs.second.page_id, lhs.second.slot) <
                       std::tie(rhs.second.page_id, rhs.second.slot);
              });
  }
  const Schema& row_schema = RowSchema();
  if (destination->Size() == 0) {
    destination->Reset(row_schema, max_rows);
  }
  while (deferred_offset_ < deferred_.size() &&
         destination->Size() < max_rows) {
    const auto& [row, position] = deferred_[deferred_offset_++];
    StatusOr<bool> pass = relational_detail::EvaluateConjunctsTolerant(
        row_filter_conjuncts_, [&](const Expression& conjunct) {
          return conjunct->TryEvaluate(row, row_schema);
        });
    if (!pass.HasValue()) {
      deferred_drained_ = true;
      FailWith(pass.GetStatus());
      return destination->Size();
    }
    if (pass.Value()) {
      destination->Append(row, position);
    }
  }
  if (deferred_offset_ >= deferred_.size()) {
    deferred_drained_ = true;
  }
  return destination->Size();
}

std::optional<uint64_t> ParallelScan::TryExactUnfilteredRowCount() const {
  if (started_ || row_filter_ != nullptr || HasRuntimeFilters() ||
      !peek_compares_.empty() || txn_ == nullptr || table_ == nullptr ||
      txn_->IsFailed() || !(txn_->IsReadOnly() || txn_->WriteSetEmpty()) ||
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

void ParallelScan::Dump(std::ostream& out, int /*indent*/) const {
  out << "ParallelScan: " << table_->GetSchema().Name() << " (" << worker_count_
      << " workers, " << morsels_.size() << " morsels)";
  if (projection_.has_value()) {
    out << " columns=" << projection_->size() << "/"
        << table_->GetSchema().ColumnCount();
  }
  if (row_filter_ != nullptr) {
    out << " worker-filter";
  }
  if (typed_folded_) {
    out << " fused-typed-fold";
  }
}

}  // namespace tinylamb
