/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include <algorithm>
#include <array>
#include <atomic>
#include <cmath>
#include <cstring>
#include <limits>
#include <new>
#include <stdexcept>
#include <string>
#include <utility>
#include <vector>

#include "common/container_util.hpp"
#include "common/hash.hpp"
#include "common/memory_budget.hpp"
#include "common/parallel_work.hpp"
#include "executor/detail/ooc/alloc_safe.hpp"
#include "executor/detail/ooc/chunk_codec.hpp"
#include "executor/detail/pipeline/ooc_sinks.hpp"
#include "executor/detail/pipeline/pipeline_ops.hpp"
#include "transaction/transaction.hpp"
#include "type/collation.hpp"
#include "type/row_block_codec.hpp"

namespace tinylamb {
namespace {

constexpr size_t kPeakReportStepBytes = size_t{64} << 10;

void ObserveBatchedPeakMemory(size_t current_bytes,
                              size_t* last_reported) noexcept {
  if (current_bytes >= *last_reported + kPeakReportStepBytes) {
    *last_reported = current_bytes;
    ProcessMemoryBudget::Global().RecordOperatorPeakBytes(current_bytes);
  }
}

void FlushBatchedPeakMemory(size_t current_bytes,
                            size_t* last_reported) noexcept {
  if (current_bytes > *last_reported) {
    *last_reported = current_bytes;
    ProcessMemoryBudget::Global().RecordOperatorPeakBytes(current_bytes);
  }
}

}  // namespace

StatusOr<Value> EvalRowExpression(const Expression& expr, const Schema& schema,
                                  const Row& row) {
  if (!expr) {
    return Value();
  }
  if (expr->Type() == TypeTag::kColumnValue) {
    const ColumnName& col = expr->AsColumnValue().GetColumnName();
    const int offset = schema.Offset(col);
    if (offset >= 0 && static_cast<size_t>(offset) < row.Count()) {
      return row[static_cast<size_t>(offset)];
    }
    if (schema.ColumnCount() <= row.Count()) {
      auto fallback = expr->TryEvaluate(row, schema);
      if (fallback.HasValue()) {
        return fallback;
      }
    }
    return StatusError(
        StatusCode::kNotExists,
        "column not found in EvalRowExpression: " + col.ToString());
  }
  return expr->TryEvaluate(row, schema);
}

namespace {

struct ColumnarSortPosition {
  size_t batch_index;
  uint32_t row_index;
};

size_t BufferedChunkBytes(const DataChunk& chunk) {
  return EstimateChunkMemoryBytes(chunk) +
         (chunk.Size() * sizeof(ColumnarSortPosition));
}

class ColumnarIntSortOutput final : public PipelineSource {
 public:
  ColumnarIntSortOutput(std::vector<DataChunk> batches, size_t key_slot,
                        bool ascending, bool nulls_first,
                        std::optional<std::vector<slot_t>> output_projection,
                        std::string label,
                        QueryMemoryGrant::LocalBatchCache memory)
      : batches_(std::move(batches)),
        label_(std::move(label)),
        memory_(std::move(memory)) {
    if (output_projection.has_value()) {
      output_projection_.emplace(output_projection->begin(),
                                 output_projection->end());
    }
    size_t count = 0;
    for (const DataChunk& batch : batches_) {
      count += batch.Size();
    }
    order_.reserve(count);
    for (size_t batch = 0; batch < batches_.size(); ++batch) {
      for (uint32_t row = 0; row < batches_[batch].Size(); ++row) {
        order_.push_back({batch, row});
      }
    }
    // Use input position as the tie-breaker, so equal keys keep input order.
    const auto less = [&](ColumnarSortPosition a, ColumnarSortPosition b) {
      const ColumnVector& left = batches_[a.batch_index].ColumnAt(key_slot);
      const ColumnVector& right = batches_[b.batch_index].ColumnAt(key_slot);
      const bool left_null = left.IsNull(a.row_index);
      const bool right_null = right.IsNull(b.row_index);
      if (left_null != right_null) {
        return left_null == nulls_first;
      }
      if (!left_null) {
        const auto lhs = left.IntegerData()[a.row_index];
        const auto rhs = right.IntegerData()[b.row_index];
        if (lhs != rhs) {
          return ascending ? lhs < rhs : rhs < lhs;
        }
      }
      return a.batch_index != b.batch_index ? a.batch_index < b.batch_index
                                            : a.row_index < b.row_index;
    };
    if (!std::is_sorted(order_.begin(), order_.end(), less)) {
      std::sort(order_.begin(), order_.end(), less);
    }
  }

  StatusOr<bool> NextBatch(PipelineContext* ctx, DataChunk* out,
                           size_t max_rows) override {
    out->Reset();
    if (ctx != nullptr) {
      RETURN_IF_FAIL(ctx->CheckCancelled());
    }
    const size_t count =
        std::min({max_rows, kDefaultVectorSize, order_.size() - cursor_});
    if (count == 0) {
      return false;
    }
    const size_t end = cursor_ + count;
    std::array<uint32_t, kDefaultVectorSize> selection{};
    while (cursor_ < end) {
      const size_t batch = order_[cursor_].batch_index;
      size_t selected = 0;
      do {
        selection[selected++] = order_[cursor_++].row_index;
      } while (cursor_ < end && order_[cursor_].batch_index == batch);
      if (output_projection_.has_value()) {
        out->AppendGatherProjected(batches_[batch], selection.data(), selected,
                                   *output_projection_);
      } else {
        out->AppendGather(batches_[batch], selection.data(), selected);
      }
    }
    // Sort outputs do not expose the input tuples' storage positions.
    for (size_t i = 0; i < count; ++i) {
      out->SetPositionAt(i, RowPosition());
    }
    if (cursor_ == order_.size()) {
      std::vector<DataChunk>().swap(batches_);
      std::vector<ColumnarSortPosition>().swap(order_);
      cursor_ = 0;
      memory_.ReleaseAll();
    }
    return true;
  }

  [[nodiscard]] std::string Describe() const override {
    return label_ + " (columnar INT64)";
  }

 private:
  std::vector<DataChunk> batches_;
  std::optional<std::vector<size_t>> output_projection_;
  std::string label_;
  QueryMemoryGrant::LocalBatchCache memory_;
  std::vector<ColumnarSortPosition> order_;
  size_t cursor_{0};
};

int CompareSortKeySlice(const std::vector<OocSortKey>& keys,
                        const std::vector<SortKeyOrder>& orders, size_t count,
                        const Row& lhs, const Row& rhs) noexcept {
  for (size_t i = 0; i < count; ++i) {
    const size_t col_idx = keys[i].column_index;
    const bool lhs_ok = col_idx < lhs.Count();
    const bool rhs_ok = col_idx < rhs.Count();
    const bool lhs_null = !lhs_ok || lhs[col_idx].IsNull();
    const bool rhs_null = !rhs_ok || rhs[col_idx].IsNull();
    if (lhs_null || rhs_null) {
      if (lhs_null == rhs_null) {
        continue;
      }
      const bool nulls_first = orders[i].NullsFirst();
      return nulls_first ? (lhs_null ? -1 : 1) : (lhs_null ? 1 : -1);
    }
    int cmp = 0;
    if (keys[i].ignore_collation_tags &&
        lhs[col_idx].type == ValueType::kVarChar &&
        rhs[col_idx].type == ValueType::kVarChar &&
        !lhs[col_idx].IsInterval() && !rhs[col_idx].IsInterval()) {
      const int raw = lhs[col_idx].value.varchar_value.compare(
          rhs[col_idx].value.varchar_value);
      cmp = orders[i].Ascending() ? raw : -raw;
    } else {
      cmp = orders[i].Compare(lhs[col_idx], rhs[col_idx]);
    }
    if (cmp != 0) {
      return cmp;
    }
  }
  return 0;
}

class ExternalSorterOutputSource final : public PipelineSource {
 public:
  ExternalSorterOutputSource(
      std::unique_ptr<ExternalSorter> sorter, size_t payload_cols,
      size_t offset, std::optional<size_t> limit,
      std::optional<std::vector<slot_t>> output_projection = std::nullopt,
      std::optional<QueryMemoryGrant::ActiveConsumerGuard> guard = std::nullopt,
      std::string label = "SortOutput", std::vector<OocSortKey> tie_keys = {})
      : sorter_(std::move(sorter)),
        payload_cols_(payload_cols),
        offset_(offset),
        limit_(limit),
        output_projection_(std::move(output_projection)),
        guard_(std::move(guard)),
        label_(std::move(label)),
        tie_keys_(std::move(tie_keys)) {
    tie_orders_.reserve(tie_keys_.size());
    for (const OocSortKey& k : tie_keys_) {
      tie_orders_.emplace_back(k.ascending, k.nulls_first, k.collation);
    }
    if (output_projection_.has_value()) {
      output_projection_unique_ = true;
      for (size_t i = 0; i < output_projection_->size(); ++i) {
        for (size_t j = i + 1; j < output_projection_->size(); ++j) {
          if ((*output_projection_)[i] == (*output_projection_)[j]) {
            output_projection_unique_ = false;
            break;
          }
        }
        if (!output_projection_unique_) {
          break;
        }
      }
    }
    // Release writer consumer guard before streaming output so downstream joins
    // / pipelines gain full memory share if any.
    guard_.reset();
  }

  StatusOr<bool> NextBatch(PipelineContext* ctx, DataChunk* out,
                           size_t max_rows) override {
    out->Reset();
    if (ctx != nullptr) {
      RETURN_IF_FAIL(ctx->CheckCancelled());
    }
    if (max_rows == 0) {
      return false;
    }
    const bool allow_ties =
        !tie_keys_.empty() && limit_.has_value() && *limit_ > 0;
    if (pending_cursor_ < pending_batch_.Size()) {
      while (pending_cursor_ < pending_batch_.Size() &&
             out->Size() < max_rows &&
             (!limit_.has_value() || allow_ties || emitted_ < *limit_)) {
        out->Append(pending_batch_.RowAt(pending_cursor_++));
        ++emitted_;
      }
      if (pending_cursor_ >= pending_batch_.Size()) {
        pending_batch_.Reset();
        pending_cursor_ = 0;
      }
      if (out->Size() >= max_rows ||
          (limit_.has_value() && !allow_ties && emitted_ >= *limit_)) {
        return true;
      }
    }
    if (!sorter_ ||
        (limit_.has_value() && !allow_ties && emitted_ >= *limit_)) {
      return !out->Empty();
    }
    Row row;
    size_t iter = 0;
    while (out->Size() < max_rows) {
      if (ctx != nullptr && (iter++ & 4095U) == 0) {
        RETURN_IF_FAIL(ctx->CheckCancelled());
      }
      if (limit_.has_value() && !allow_ties && emitted_ >= *limit_) {
        break;
      }
      StatusOr<bool> has_row_or = sorter_->NextRow(&row);
      if (!has_row_or.HasValue()) {
        if (!out->Empty()) {
          emitted_ -= out->Size();
          pending_batch_ = std::move(*out);
          pending_cursor_ = 0;
          out->Reset();
        }
        return has_row_or.GetStatus();
      }
      const bool has_row = has_row_or.Value();
      if (!has_row) {
        sorter_.reset();
        break;
      }
      if (skipped_ < offset_) {
        ++skipped_;
        continue;
      }
      if (limit_.has_value() && emitted_ >= *limit_) {
        if (!allow_ties || !has_tie_anchor_ ||
            CompareSortKeySlice(tie_keys_, tie_orders_, tie_keys_.size(),
                                tie_anchor_row_, row) != 0) {
          sorter_.reset();
          break;
        }
      } else if (allow_ties && emitted_ + 1 == *limit_) {
        tie_anchor_row_ = row;
        has_tie_anchor_ = true;
      }
      if (output_projection_.has_value()) {
        std::vector<Value> projected;
        projected.reserve(output_projection_->size());
        if (output_projection_unique_) {
          for (const slot_t slot : *output_projection_) {
            projected.push_back(
                slot < row.Count() ? std::move(row.values_[slot]) : Value());
          }
        } else {
          for (const slot_t slot : *output_projection_) {
            projected.push_back(slot < row.Count() ? row.values_[slot]
                                                   : Value());
          }
        }
        out->Append(Row(std::move(projected)));
      } else {
        if (row.Count() > payload_cols_) {
          row.values_.resize(payload_cols_);
        }
        out->Append(std::move(row));
      }
      ++emitted_;
    }
    if (out->Empty()) {
      if (!sorter_ ||
          (limit_.has_value() && !allow_ties && emitted_ >= *limit_)) {
        sorter_.reset();
      }
      return false;
    }
    return true;
  }

  [[nodiscard]] std::string Describe() const override { return label_; }

 private:
  std::unique_ptr<ExternalSorter> sorter_;
  size_t payload_cols_{0};
  size_t offset_{0};
  std::optional<size_t> limit_;
  std::optional<std::vector<slot_t>> output_projection_;
  bool output_projection_unique_{false};
  std::optional<QueryMemoryGrant::ActiveConsumerGuard> guard_;
  size_t skipped_{0};
  size_t emitted_{0};
  DataChunk pending_batch_;
  size_t pending_cursor_{0};
  std::string label_;
  std::vector<OocSortKey> tie_keys_;
  std::vector<SortKeyOrder> tie_orders_;
  Row tie_anchor_row_;
  bool has_tie_anchor_{false};
};

class KWayExternalSorterOutputSource final : public PipelineSource {
 public:
  KWayExternalSorterOutputSource(
      std::vector<std::unique_ptr<ExternalSorter>> sorters,
      std::vector<OocSortKey> keys, size_t payload_cols, size_t offset,
      std::optional<size_t> limit,
      std::optional<std::vector<slot_t>> output_projection = std::nullopt,
      std::optional<QueryMemoryGrant::ActiveConsumerGuard> guard = std::nullopt,
      std::string label = "SortOutput", size_t tie_key_count = 0)
      : keys_(std::move(keys)),
        payload_cols_(payload_cols),
        offset_(offset),
        limit_(limit),
        output_projection_(std::move(output_projection)),
        guard_(std::move(guard)),
        label_(std::move(label)),
        tie_key_count_(std::min(tie_key_count, keys_.size())) {
    key_orders_.reserve(keys_.size());
    for (const OocSortKey& k : keys_) {
      key_orders_.emplace_back(k.ascending, k.nulls_first, k.collation);
    }
    streams_.reserve(sorters.size());
    for (auto& s : sorters) {
      if (s != nullptr) {
        StreamState st;
        st.sorter = std::move(s);
        streams_.push_back(std::move(st));
      }
    }
    if (output_projection_.has_value()) {
      output_projection_unique_ = true;
      for (size_t i = 0; i < output_projection_->size(); ++i) {
        for (size_t j = i + 1; j < output_projection_->size(); ++j) {
          if ((*output_projection_)[i] == (*output_projection_)[j]) {
            output_projection_unique_ = false;
            break;
          }
        }
        if (!output_projection_unique_) {
          break;
        }
      }
    }
    guard_.reset();
  }

  StatusOr<bool> NextBatch(PipelineContext* ctx, DataChunk* out,
                           size_t max_rows) override {
    out->Reset();
    if (ctx != nullptr) {
      RETURN_IF_FAIL(ctx->CheckCancelled());
    }
    if (max_rows == 0) {
      return false;
    }
    const bool allow_ties =
        tie_key_count_ > 0 && limit_.has_value() && *limit_ > 0;
    if (pending_cursor_ < pending_batch_.Size()) {
      while (pending_cursor_ < pending_batch_.Size() &&
             out->Size() < max_rows &&
             (!limit_.has_value() || allow_ties || emitted_ < *limit_)) {
        out->Append(pending_batch_.RowAt(pending_cursor_++));
        ++emitted_;
      }
      if (pending_cursor_ >= pending_batch_.Size()) {
        pending_batch_.Reset();
        pending_cursor_ = 0;
      }
      if (out->Size() >= max_rows ||
          (limit_.has_value() && !allow_ties && emitted_ >= *limit_)) {
        return true;
      }
    }
    if (streams_.empty() ||
        (limit_.has_value() && !allow_ties && emitted_ >= *limit_)) {
      streams_.clear();
      heap_.clear();
      return !out->Empty();
    }
    // Binary min-heap comparator (`OOC-12`): std::push_heap / std::pop_heap
    // place the largest element at front(), so return true when `a` sorts AFTER
    // `b` (putting the smallest key — breaking ties by stream index — on top).
    const auto heap_worse = [this](size_t a, size_t b) noexcept {
      const int cmp = CompareRows(streams_[a].current, streams_[b].current);
      if (cmp != 0) {
        return cmp > 0;
      }
      return a > b;
    };
    if (!heap_initialized_) {
      heap_.clear();
      heap_.reserve(streams_.size());
      for (size_t i = 0; i < streams_.size(); ++i) {
        StreamState& st = streams_[i];
        if (!st.has_row && !st.eof) {
          StatusOr<bool> has_row_or = st.sorter->NextRow(&st.current);
          if (!has_row_or.HasValue()) {
            if (!out->Empty()) {
              emitted_ -= out->Size();
              pending_batch_ = std::move(*out);
              pending_cursor_ = 0;
              out->Reset();
            }
            return has_row_or.GetStatus();
          }
          if (has_row_or.Value()) {
            st.has_row = true;
          } else {
            st.eof = true;
            st.sorter.reset();
          }
        }
        if (st.has_row) {
          heap_.push_back(i);
        }
      }
      std::make_heap(heap_.begin(), heap_.end(), heap_worse);
      heap_initialized_ = true;
    }
    size_t iter = 0;
    while (out->Size() < max_rows) {
      if (ctx != nullptr && (iter++ & 4095U) == 0) {
        RETURN_IF_FAIL(ctx->CheckCancelled());
      }
      if (limit_.has_value() && !allow_ties && emitted_ >= *limit_) {
        break;
      }
      if (heap_.empty()) {
        streams_.clear();
        break;
      }
      std::pop_heap(heap_.begin(), heap_.end(), heap_worse);
      const size_t best = heap_.back();
      heap_.pop_back();
      StreamState& st = streams_[best];
      Row row = std::move(st.current);
      st.has_row = false;

      // Advance `best` into a local before committing `row` so a transient
      // read error rolls back cleanly with zero dropped or duplicated rows.
      Row next_row;
      StatusOr<bool> has_next_or = st.sorter->NextRow(&next_row);
      if (!has_next_or.HasValue()) {
        st.current = std::move(row);
        st.has_row = true;
        heap_.push_back(best);
        std::push_heap(heap_.begin(), heap_.end(), heap_worse);
        if (!out->Empty()) {
          emitted_ -= out->Size();
          pending_batch_ = std::move(*out);
          pending_cursor_ = 0;
          out->Reset();
        }
        return has_next_or.GetStatus();
      }
      if (has_next_or.Value()) {
        st.current = std::move(next_row);
        st.has_row = true;
        heap_.push_back(best);
        std::push_heap(heap_.begin(), heap_.end(), heap_worse);
      } else {
        st.eof = true;
        st.sorter.reset();
      }

      if (skipped_ < offset_) {
        ++skipped_;
        continue;
      }
      if (limit_.has_value() && emitted_ >= *limit_) {
        if (!allow_ties || !has_tie_anchor_ ||
            CompareSortKeySlice(keys_, key_orders_, tie_key_count_,
                                tie_anchor_row_, row) != 0) {
          streams_.clear();
          heap_.clear();
          break;
        }
      } else if (allow_ties && emitted_ + 1 == *limit_) {
        tie_anchor_row_ = row;
        has_tie_anchor_ = true;
      }
      if (output_projection_.has_value()) {
        std::vector<Value> projected;
        projected.reserve(output_projection_->size());
        if (output_projection_unique_) {
          for (const slot_t slot : *output_projection_) {
            projected.push_back(
                slot < row.Count() ? std::move(row.values_[slot]) : Value());
          }
        } else {
          for (const slot_t slot : *output_projection_) {
            projected.push_back(slot < row.Count() ? row.values_[slot]
                                                   : Value());
          }
        }
        out->Append(Row(std::move(projected)));
      } else {
        if (row.Count() > payload_cols_) {
          row.values_.resize(payload_cols_);
        }
        out->Append(std::move(row));
      }
      ++emitted_;
    }
    if (out->Empty()) {
      if (streams_.empty() || heap_.empty() ||
          (limit_.has_value() && !allow_ties && emitted_ >= *limit_)) {
        streams_.clear();
        heap_.clear();
      }
      return false;
    }
    return true;
  }

  [[nodiscard]] std::string Describe() const override { return label_; }

 private:
  struct StreamState {
    std::unique_ptr<ExternalSorter> sorter;
    Row current;
    bool has_row{false};
    bool eof{false};
  };

  [[nodiscard]] int CompareRows(const Row& lhs, const Row& rhs) const noexcept {
    return CompareSortKeySlice(keys_, key_orders_, key_orders_.size(), lhs,
                               rhs);
  }

  std::vector<StreamState> streams_;
  std::vector<size_t> heap_;
  bool heap_initialized_{false};
  std::vector<OocSortKey> keys_;
  std::vector<SortKeyOrder> key_orders_;
  size_t payload_cols_{0};
  size_t offset_{0};
  std::optional<size_t> limit_;
  std::optional<std::vector<slot_t>> output_projection_;
  bool output_projection_unique_{false};
  std::optional<QueryMemoryGrant::ActiveConsumerGuard> guard_;
  size_t skipped_{0};
  size_t emitted_{0};
  DataChunk pending_batch_;
  size_t pending_cursor_{0};
  std::string label_;
  size_t tie_key_count_{0};
  Row tie_anchor_row_;
  bool has_tie_anchor_{false};
};

bool DistinctCellEqual(const Value& lhs, const Value& rhs) {
  if (lhs.type != rhs.type) {
    return false;
  }
  if (lhs.type == ValueType::kDouble) {
    const double x = lhs.value.double_value;
    const double y = rhs.value.double_value;
    return (std::isnan(x) && std::isnan(y)) || x == y;
  }
  const bool lhs_ci = CollationOf(lhs) == Collation::kCaseInsensitive;
  const bool rhs_ci = CollationOf(rhs) == Collation::kCaseInsensitive;
  if (lhs_ci || rhs_ci) {
    if (lhs_ci && rhs_ci) {
      return relational_detail::CanonicalDistinctValue(lhs) ==
             relational_detail::CanonicalDistinctValue(rhs);
    }
    if (lhs_ci) {
      return relational_detail::CanonicalDistinctValue(lhs) == rhs;
    }
    return lhs == relational_detail::CanonicalDistinctValue(rhs);
  }
  return lhs == rhs;
}

uint64_t HashCellForDistinct(const Value& v) {
  if (CollationOf(v) == Collation::kCaseInsensitive) {
    return std::hash<Value>()(relational_detail::CanonicalDistinctValue(v));
  }
  return std::hash<Value>()(v);
}

uint64_t HashRowKeyDirect(const Row& row, const std::vector<slot_t>& key_cols,
                          size_t max_cols) {
  uint64_t h = 0x9e3779b97f4a7c15ULL;
  if (key_cols.empty()) {
    const size_t n = std::min(row.Count(), max_cols);
    for (size_t i = 0; i < n; ++i) {
      h = HashCombine64(h, HashCellForDistinct(row[i]));
    }
    return h;
  }
  static const Value kNullVal;
  for (const slot_t c : key_cols) {
    const Value& v = c < row.Count() ? row[c] : kNullVal;
    h = HashCombine64(h, HashCellForDistinct(v));
  }
  return h;
}

bool RowKeyDirectEqual(const Row& lhs, const Row& rhs,
                       const std::vector<slot_t>& key_cols, size_t max_cols) {
  if (key_cols.empty()) {
    const size_t ln = std::min(lhs.Count(), max_cols);
    const size_t rn = std::min(rhs.Count(), max_cols);
    if (ln != rn) {
      return false;
    }
    for (size_t i = 0; i < ln; ++i) {
      if (!DistinctCellEqual(lhs[i], rhs[i])) {
        return false;
      }
    }
    return true;
  }
  static const Value kNullVal;
  for (const slot_t c : key_cols) {
    const Value& lv = c < lhs.Count() ? lhs[c] : kNullVal;
    const Value& rv = c < rhs.Count() ? rhs[c] : kNullVal;
    if (!DistinctCellEqual(lv, rv)) {
      return false;
    }
  }
  return true;
}

uint64_t HashCanonicalRow(const Row& canonical_row) {
  uint64_t h = 0x9e3779b97f4a7c15ULL;
  for (const Value& v : canonical_row.values_) {
    h = HashCombine64(h, std::hash<Value>()(v));
  }
  return h;
}

bool DistinctFlatContainsDirect(const OocDistinctSink::DistinctFlatIndex& index,
                                const std::vector<Row>& unique_rows,
                                const Row& row, uint64_t hash,
                                const std::vector<slot_t>& key_cols,
                                size_t max_cols) {
  if (index.slots.empty()) {
    return false;
  }
  const size_t mask = index.slots.size() - 1;
  size_t pos = static_cast<size_t>(hash) & mask;
  while (index.slots[pos] != OocDistinctSink::DistinctFlatIndex::kEmpty) {
    const uint32_t idx = index.slots[pos];
    if (index.row_hashes[idx] == hash &&
        RowKeyDirectEqual(row, unique_rows[idx], key_cols, max_cols)) {
      return true;
    }
    pos = (pos + 1) & mask;
  }
  return false;
}

bool DistinctFlatContainsKey(const OocDistinctSink::DistinctFlatIndex& index,
                             const Row& key, uint64_t hash) {
  if (index.slots.empty()) {
    return false;
  }
  const size_t mask = index.slots.size() - 1;
  size_t pos = static_cast<size_t>(hash) & mask;
  while (index.slots[pos] != OocDistinctSink::DistinctFlatIndex::kEmpty) {
    const uint32_t idx = index.slots[pos];
    if (index.row_hashes[idx] == hash &&
        relational_detail::GroupKeyEqual{}(key, index.computed_keys[idx])) {
      return true;
    }
    pos = (pos + 1) & mask;
  }
  return false;
}

template <typename Vec>
size_t GeometricGrowthBytes(const Vec& v) noexcept {
  if (v.size() < v.capacity()) {
    return 0;
  }
  const size_t cur = v.capacity();
  const size_t add = cur == 0 ? 1 : cur;
  return add * sizeof(typename Vec::value_type);
}

size_t EstimateDistinctInsertBytes(
    const OocDistinctSink::DistinctFlatIndex& index,
    const std::vector<Row>& unique_rows, const Row& row,
    const Row* computed_key) noexcept {
  const bool need_rehash =
      index.slots.empty() ||
      ((unique_rows.size() + 1) * 10 >= index.slots.size() * 7);
  const size_t new_slot_cap = need_rehash
                                  ? std::max<size_t>(16, index.slots.size() * 2)
                                  : index.slots.size();
  const size_t slot_delta =
      need_rehash ? (new_slot_cap - index.slots.size()) * sizeof(uint32_t) : 0;
  size_t add_bytes = EstimateRowMemoryBytes(row) + slot_delta +
                     GeometricGrowthBytes(unique_rows) +
                     GeometricGrowthBytes(index.row_hashes);
  if (computed_key != nullptr) {
    add_bytes += EstimateRowMemoryBytes(*computed_key) +
                 GeometricGrowthBytes(index.computed_keys);
  }
  return add_bytes;
}

Status InsertIntoDistinctFlatIndex(
    OocDistinctSink::DistinctFlatIndex* index, std::vector<Row>* unique_rows,
    Row row, uint64_t hash, std::optional<Row> computed_key,
    QueryMemoryGrant::LocalBatchCache* grant_cache, size_t reserved_bytes) {
  if (unique_rows->size() >= OocDistinctSink::DistinctFlatIndex::kEmpty) {
    if (grant_cache != nullptr) {
      grant_cache->Release(reserved_bytes);
    }
    return StatusError(StatusCode::kTooBigData,
                       "distinct table size exceeds uint32_t limit");
  }
  const uint32_t new_index = static_cast<uint32_t>(unique_rows->size());
  const bool need_rehash =
      index->slots.empty() ||
      ((unique_rows->size() + 1) * 10 >= index->slots.size() * 7);
  const size_t new_slot_cap =
      need_rehash ? std::max<size_t>(16, index->slots.size() * 2)
                  : index->slots.size();
  const bool track_key = computed_key.has_value();
  return RunAllocSafeWithRollback(
      [&]() {
        if (need_rehash) {
          std::vector<uint32_t> new_slots(
              new_slot_cap, OocDistinctSink::DistinctFlatIndex::kEmpty);
          const size_t mask = new_slot_cap - 1;
          for (size_t i = 0; i < index->row_hashes.size(); ++i) {
            size_t pos = static_cast<size_t>(index->row_hashes[i]) & mask;
            while (new_slots[pos] !=
                   OocDistinctSink::DistinctFlatIndex::kEmpty) {
              pos = (pos + 1) & mask;
            }
            new_slots[pos] = static_cast<uint32_t>(i);
          }
          index->slots.swap(new_slots);
        }
        ReserveGeometric(*unique_rows, 1);
        ReserveGeometric(index->row_hashes, 1);
        if (track_key) {
          ReserveGeometric(index->computed_keys, 1);
          index->computed_keys.push_back(std::move(*computed_key));
        }
        unique_rows->push_back(std::move(row));
        index->row_hashes.push_back(hash);
        const size_t mask = index->slots.size() - 1;
        size_t pos = static_cast<size_t>(hash) & mask;
        while (index->slots[pos] !=
               OocDistinctSink::DistinctFlatIndex::kEmpty) {
          pos = (pos + 1) & mask;
        }
        index->slots[pos] = new_index;
      },
      [&]() {
        if (unique_rows->size() > new_index) {
          unique_rows->pop_back();
        }
        if (index->row_hashes.size() > new_index) {
          index->row_hashes.pop_back();
        }
        if (track_key && index->computed_keys.size() > new_index) {
          index->computed_keys.pop_back();
        }
        if (grant_cache != nullptr) {
          grant_cache->Release(reserved_bytes);
        }
      },
      "distinct in-memory allocation failed", StatusCode::kMemoryLimitExceeded,
      "distinct in-memory buffer is too large");
}

class DistinctOutputSource final : public PipelineSource {
 public:
  DistinctOutputSource(SpillStore* store, PartitionLeafSet leaves,
                       Schema input_schema, std::vector<slot_t> key_cols,
                       std::vector<Expression> distinct_on_exprs,
                       bool has_seq_suffix, size_t budget_bytes,
                       std::string label, QueryMemoryGrant* grant = nullptr)
      : store_(store),
        leaves_(std::move(leaves)),
        input_schema_(std::move(input_schema)),
        key_cols_(std::move(key_cols)),
        distinct_on_exprs_(std::move(distinct_on_exprs)),
        has_seq_suffix_(has_seq_suffix),
        payload_width_(input_schema_.ColumnCount()),
        budget_bytes_(budget_bytes),
        label_(std::move(label)),
        grant_(grant) {
    // This source streams spilled leaves through ExternalSorter, which charges
    // the grant through `grant_`. Keep an active-consumer share for the whole
    // source lifetime so downstream stages cannot over-admit against it.
    if (grant_ != nullptr) {
      guard_.emplace(grant_);
    }
  }

  Status Open(PipelineContext* ctx) override {
    if (!open_error_.ok()) {
      return open_error_;
    }
    if (opened_) {
      return Status::kSuccess;
    }
    if (!has_seq_suffix_) {
      opened_ = true;
      return Status::kSuccess;
    }
    if (payload_width_ > std::numeric_limits<slot_t>::max()) {
      open_error_ =
          StatusError(StatusCode::kInvalidArgument,
                      "distinct spill sequence column index out of range");
      return open_error_;
    }
    auto fail_open = [&](Status st) -> Status {
      open_error_ = std::move(st);
      leaves_.DropAll();
      return open_error_;
    };
    // Preserve input order across partitions by deduplicating all leaves into a
    // single ExternalSorter sorted by the original sequence tag. Split budget
    // with BuildSkewSorter so both active sorters stay inside budget_bytes_.
    const size_t open_budget = std::max<size_t>(16384, budget_bytes_ / 2);
    ExternalSorter::Options opts;
    opts.spill_store = store_;
    opts.memory_budget_bytes = open_budget;
    opts.grant = ctx != nullptr ? &ctx->grant : nullptr;
    opts.keys = {OocSortKey{.column_index = static_cast<slot_t>(payload_width_),
                            .ascending = true,
                            .nulls_first = true,
                            .collation = Collation::kNone}};
    auto order_sorter = std::make_unique<ExternalSorter>(std::move(opts));
    for (size_t li = 0; li < leaves_.leaves.size(); ++li) {
      if (ctx != nullptr) {
        if (const Status cst = ctx->CheckCancelled(); !cst.ok()) {
          return fail_open(cst);
        }
      }
      const PartitionLeaf& leaf = leaves_.leaves[li];
      auto sk_or = BuildSkewSorter(ctx, leaf, open_budget);
      if (!sk_or.HasValue()) {
        return fail_open(sk_or.GetStatus());
      }
      auto sk = sk_or.MoveValue();
      Row row;
      Row prev_key;
      bool have_prev = false;
      size_t row_iter = 0;
      while (true) {
        if (ctx != nullptr && (row_iter++ & 4095U) == 0) {
          if (const Status cst = ctx->CheckCancelled(); !cst.ok()) {
            return fail_open(cst);
          }
        }
        auto has_or = sk->NextRow(&row);
        if (!has_or.HasValue()) {
          return fail_open(has_or.GetStatus());
        }
        if (!has_or.Value()) {
          break;
        }
        if (Status st = CheckOrderSequence(row); !st.ok()) {
          return fail_open(std::move(st));
        }
        auto key_or = ExtractKey(row);
        if (!key_or.HasValue()) {
          return fail_open(key_or.GetStatus());
        }
        Row key = key_or.MoveValue();
        if (!have_prev || !relational_detail::GroupKeyEqual{}(prev_key, key)) {
          prev_key = std::move(key);
          have_prev = true;
          row.values_.resize(payload_width_ + 1);
          if (Status st = order_sorter->AddRow(std::move(row)); !st.ok()) {
            return fail_open(std::move(st));
          }
        }
      }
      leaves_.DropLeaf(li);
    }
    if (Status st = order_sorter->Finish(); !st.ok()) {
      return fail_open(std::move(st));
    }
    restored_order_sorter_ = std::move(order_sorter);
    opened_ = true;
    return Status::kSuccess;
  }

  StatusOr<bool> NextBatch(PipelineContext* ctx, DataChunk* out,
                           size_t max_rows) override {
    out->Reset();
    if (!open_error_.ok()) {
      return open_error_;
    }
    if (max_rows == 0) {
      return false;
    }
    if (restored_order_sorter_ != nullptr) {
      Row row;
      size_t iter = 0;
      while (out->Size() < max_rows) {
        if (ctx != nullptr && (iter++ & 4095U) == 0) {
          RETURN_IF_FAIL(ctx->CheckCancelled());
        }
        ASSIGN_OR_RETURN(bool, has, restored_order_sorter_->NextRow(&row));
        if (!has) {
          restored_order_sorter_.reset();
          break;
        }
        RETURN_IF_FAIL(CheckOrderSequence(row));
        row.values_.resize(payload_width_);
        out->Append(std::move(row));
      }
      if (out->Empty()) {
        guard_.reset();
      }
      return !out->Empty();
    }
    while (out->Empty()) {
      if (ctx != nullptr) {
        RETURN_IF_FAIL(ctx->CheckCancelled());
      }
      if (hash_leaf_cursor_ < hash_leaf_rows_.size()) {
        while (out->Size() < max_rows &&
               hash_leaf_cursor_ < hash_leaf_rows_.size()) {
          out->Append(std::move(hash_leaf_rows_[hash_leaf_cursor_++]));
        }
        if (hash_leaf_cursor_ >= hash_leaf_rows_.size()) {
          std::vector<Row>().swap(hash_leaf_rows_);
          hash_leaf_cursor_ = 0;
          if (hash_leaf_cache_.has_value()) {
            hash_leaf_cache_->ReleaseAll();
            hash_leaf_cache_.reset();
          }
        }
        if (!out->Empty()) {
          return true;
        }
        continue;
      }
      if (skew_sorter_ != nullptr) {
        Row row;
        size_t skew_iter = 0;
        while (out->Size() < max_rows) {
          if (ctx != nullptr && (skew_iter++ & 4095U) == 0) {
            RETURN_IF_FAIL(ctx->CheckCancelled());
          }
          ASSIGN_OR_RETURN(bool, has, skew_sorter_->NextRow(&row));
          if (!has) {
            skew_sorter_.reset();
            leaves_.DropLeaf(leaf_idx_ - 1);
            break;
          }
          ASSIGN_OR_RETURN(Row, key, ExtractKey(row));
          if (!have_prev_key_ ||
              !relational_detail::GroupKeyEqual{}(prev_key_, key)) {
            prev_key_ = std::move(key);
            have_prev_key_ = true;
            StripTrailingKeyCols(&row);
            out->Append(std::move(row));
          }
        }
        if (!out->Empty()) {
          return true;
        }
        continue;
      }
      if (leaf_idx_ >= leaves_.leaves.size()) {
        guard_.reset();
        return false;
      }
      const PartitionLeaf& leaf = leaves_.leaves[leaf_idx_];
      // O(N) hash-based dedup for non-skew leaves that fit cleanly inside
      // budget (`OOC-10`/`PIPE-03`), falling back to ExternalSorter on skew,
      // tight budget, or grant pressure.
      const bool try_hash_leaf =
          !leaf.skew_fallback && !has_seq_suffix_ &&
          !ProcessMemoryBudget::Global().AlwaysSpillEnabled() &&
          (budget_bytes_ == 0 ||
           leaf.estimated_bytes <=
               std::max<size_t>(size_t{16} << 10, budget_bytes_ / 2));
      if (try_hash_leaf) {
        std::optional<QueryMemoryGrant::LocalBatchCache> cache;
        if (grant_ != nullptr) {
          const size_t refill =
              budget_bytes_ > 0
                  ? std::min<size_t>(
                        QueryMemoryGrant::LocalBatchCache::kDefaultRefillBytes,
                        std::max<size_t>(16384, budget_bytes_ / 4))
                  : QueryMemoryGrant::LocalBatchCache::kDefaultRefillBytes;
          cache.emplace(grant_, refill);
        }
        OocDistinctSink::DistinctFlatIndex seen;
        std::vector<Row> unique;
        size_t mem_used = 0;
        bool overflowed = false;
        size_t leaf_row_iter = 0;
        const size_t max_key_cols = has_seq_suffix_
                                        ? payload_width_
                                        : std::numeric_limits<size_t>::max();
        const Status read_st = RecursivePartitioner::ReadLeafRows(
            store_, leaf, [&](Row&& r) -> Status {
              if (overflowed) {
                return Status::kSuccess;
              }
              if (ctx != nullptr && (leaf_row_iter++ & 4095U) == 0) {
                RETURN_IF_FAIL(ctx->CheckCancelled());
              }
              std::optional<Row> computed_key;
              uint64_t hash = 0;
              if (!distinct_on_exprs_.empty()) {
                ASSIGN_OR_RETURN(Row, k, ExtractKey(r));
                hash = HashCanonicalRow(k);
                if (DistinctFlatContainsKey(seen, k, hash)) {
                  return Status::kSuccess;
                }
                computed_key.emplace(std::move(k));
              } else {
                hash = HashRowKeyDirect(r, key_cols_, max_key_cols);
                if (DistinctFlatContainsDirect(seen, unique, r, hash, key_cols_,
                                               max_key_cols)) {
                  return Status::kSuccess;
                }
              }
              StripTrailingKeyCols(&r);
              const size_t add_bytes = EstimateDistinctInsertBytes(
                  seen, unique, r,
                  computed_key.has_value() ? &*computed_key : nullptr);
              if ((budget_bytes_ > 0 &&
                   (add_bytes > budget_bytes_ ||
                    mem_used > budget_bytes_ - add_bytes)) ||
                  (cache.has_value() && !cache->Reserve(add_bytes))) {
                overflowed = true;
                return Status::kSuccess;
              }
              RETURN_IF_FAIL(InsertIntoDistinctFlatIndex(
                  &seen, &unique, std::move(r), hash, std::move(computed_key),
                  cache.has_value() ? &*cache : nullptr, add_bytes));
              mem_used += add_bytes;
              return Status::kSuccess;
            });
        if (!read_st.ok()) {
          seen.Reset();
          std::vector<Row>().swap(unique);
          if (cache.has_value()) {
            cache->ReleaseAll();
          }
          return read_st;
        }
        if (!overflowed) {
          seen.Reset();
          leaves_.DropLeaf(leaf_idx_);
          ++leaf_idx_;
          if (!unique.empty()) {
            hash_leaf_rows_ = std::move(unique);
            hash_leaf_cursor_ = 0;
            hash_leaf_cache_ = std::move(cache);
          } else if (cache.has_value()) {
            cache->ReleaseAll();
          }
          continue;
        }
        seen.Reset();
        std::vector<Row>().swap(unique);
        if (cache.has_value()) {
          cache->ReleaseAll();
        }
      }
      ASSIGN_OR_RETURN(std::unique_ptr<ExternalSorter>, sk,
                       BuildSkewSorter(ctx, leaf));
      ++leaf_idx_;
      skew_sorter_ = std::move(sk);
      have_prev_key_ = false;
    }
    guard_.reset();
    return false;
  }

  [[nodiscard]] std::string Describe() const override { return label_; }

 private:
  [[nodiscard]] Status CheckOrderSequence(const Row& row) const {
    if (row.Count() <= payload_width_ ||
        row[payload_width_].type != ValueType::kInt64 ||
        row[payload_width_].value.int_value < 0) {
      return StatusError(StatusCode::kCorrupt,
                         "distinct spill row has an invalid order sequence");
    }
    return Status::kSuccess;
  }

  StatusOr<std::unique_ptr<ExternalSorter>> BuildSkewSorter(
      PipelineContext* ctx, const PartitionLeaf& leaf,
      std::optional<size_t> budget_override = std::nullopt) {
    const size_t sorter_budget = budget_override.value_or(budget_bytes_);
    if (!distinct_on_exprs_.empty()) {
      const size_t max_slot = std::numeric_limits<slot_t>::max();
      if (payload_width_ > max_slot) {
        return StatusError(StatusCode::kInvalidArgument,
                           "distinct spill key column index out of range");
      }
      const size_t key_base = payload_width_ + (has_seq_suffix_ ? 1U : 0U);
      if (key_base > max_slot ||
          distinct_on_exprs_.size() - 1 > max_slot - key_base) {
        return StatusError(StatusCode::kInvalidArgument,
                           "distinct spill key column index out of range");
      }
      std::vector<OocSortKey> keys;
      keys.reserve(distinct_on_exprs_.size() + (has_seq_suffix_ ? 1U : 0U));
      for (size_t i = 0; i < distinct_on_exprs_.size(); ++i) {
        keys.push_back(
            OocSortKey{.column_index = static_cast<slot_t>(key_base + i),
                       .ignore_collation_tags = true});
      }
      if (has_seq_suffix_) {
        keys.push_back(
            OocSortKey{.column_index = static_cast<slot_t>(payload_width_)});
      }
      ExternalSorter::Options opts;
      opts.spill_store = store_;
      opts.memory_budget_bytes = sorter_budget;
      opts.grant = grant_;
      opts.keys = std::move(keys);
      opts.register_consumer_guard = false;
      auto sorter = std::make_unique<ExternalSorter>(std::move(opts));
      size_t leaf_row_iter = 0;
      RETURN_IF_FAIL(RecursivePartitioner::ReadLeafRows(
          store_, leaf, [&](Row&& r) -> Status {
            if (ctx != nullptr && (leaf_row_iter++ & 4095U) == 0) {
              RETURN_IF_FAIL(ctx->CheckCancelled());
            }
            if (has_seq_suffix_) {
              RETURN_IF_FAIL(CheckOrderSequence(r));
            }
            ASSIGN_OR_RETURN(Row, k, ExtractKey(r));
            if (has_seq_suffix_) {
              r.values_.resize(payload_width_ + 1);
            } else {
              r.values_.resize(payload_width_);
            }
            for (Value& kv : k.values_) {
              r.values_.push_back(std::move(kv));
            }
            return sorter->AddRow(std::move(r));
          }));
      RETURN_IF_FAIL(sorter->Finish());
      return sorter;
    }

    std::vector<OocSortKey> sort_keys;
    if (!key_cols_.empty()) {
      if (has_seq_suffix_ &&
          payload_width_ > std::numeric_limits<slot_t>::max()) {
        return StatusError(StatusCode::kInvalidArgument,
                           "distinct spill sequence column index out of range");
      }
      sort_keys.reserve(key_cols_.size() + (has_seq_suffix_ ? 1U : 0U));
      for (slot_t c : key_cols_) {
        sort_keys.push_back(OocSortKey{.column_index = c,
                                       .ignore_collation_tags = true,
                                       .fold_ci_values = true});
      }
      if (has_seq_suffix_) {
        sort_keys.push_back(
            OocSortKey{.column_index = static_cast<slot_t>(payload_width_)});
      }
    }
    ExternalSorter::Options opts;
    opts.spill_store = store_;
    opts.memory_budget_bytes = sorter_budget;
    opts.grant = grant_;
    opts.keys = sort_keys;
    opts.register_consumer_guard = false;
    auto sorter = std::make_unique<ExternalSorter>(std::move(opts));
    bool rebuilt_keys = sort_keys.empty();
    size_t leaf_row_iter = 0;
    RETURN_IF_FAIL(RecursivePartitioner::ReadLeafRows(
        store_, leaf, [&](Row&& r) -> Status {
          if (ctx != nullptr && (leaf_row_iter++ & 4095U) == 0) {
            RETURN_IF_FAIL(ctx->CheckCancelled());
          }
          if (has_seq_suffix_) {
            RETURN_IF_FAIL(CheckOrderSequence(r));
          }
          if (rebuilt_keys) {
            rebuilt_keys = false;
            const size_t arity = has_seq_suffix_ ? payload_width_ : r.Count();
            if (arity != 0 && arity - 1 > std::numeric_limits<slot_t>::max()) {
              return StatusError(StatusCode::kInvalidArgument,
                                 "distinct spill row is too wide to sort");
            }
            if (has_seq_suffix_ &&
                payload_width_ > std::numeric_limits<slot_t>::max()) {
              return StatusError(
                  StatusCode::kInvalidArgument,
                  "distinct spill sequence column index out of range");
            }
            std::vector<OocSortKey> keys;
            keys.reserve(arity + (has_seq_suffix_ ? 1U : 0U));
            for (size_t c = 0; c < arity; ++c) {
              keys.push_back(OocSortKey{.column_index = static_cast<slot_t>(c),
                                        .ignore_collation_tags = true,
                                        .fold_ci_values = true});
            }
            if (has_seq_suffix_) {
              keys.push_back(OocSortKey{
                  .column_index = static_cast<slot_t>(payload_width_)});
            }
            ExternalSorter::Options o2;
            o2.spill_store = store_;
            o2.memory_budget_bytes = sorter_budget;
            o2.grant = grant_;
            o2.keys = std::move(keys);
            o2.register_consumer_guard = false;
            sorter = std::make_unique<ExternalSorter>(std::move(o2));
          }
          return sorter->AddRow(std::move(r));
        }));
    RETURN_IF_FAIL(sorter->Finish());
    return sorter;
  }

  void StripTrailingKeyCols(Row* r) const {
    if ((!distinct_on_exprs_.empty() || has_seq_suffix_) &&
        r->Count() > payload_width_) {
      r->values_.resize(payload_width_);
    }
  }

  [[nodiscard]] StatusOr<Row> ExtractKey(const Row& r) const {
    std::vector<Value> vals;
    if (!distinct_on_exprs_.empty()) {
      vals.reserve(distinct_on_exprs_.size());
      for (const Expression& expr : distinct_on_exprs_) {
        ASSIGN_OR_RETURN(Value, ev, EvalRowExpression(expr, input_schema_, r));
        vals.push_back(relational_detail::CanonicalDistinctValue(ev));
      }
      return Row(std::move(vals));
    }
    if (key_cols_.empty()) {
      const size_t limit =
          has_seq_suffix_ ? std::min(r.Count(), payload_width_) : r.Count();
      vals.reserve(limit);
      for (size_t i = 0; i < limit; ++i) {
        vals.push_back(relational_detail::CanonicalDistinctValue(r[i]));
      }
    } else {
      vals.reserve(key_cols_.size());
      for (slot_t c : key_cols_) {
        vals.push_back(c < r.Count()
                           ? relational_detail::CanonicalDistinctValue(r[c])
                           : Value());
      }
    }
    return Row(std::move(vals));
  }

  SpillStore* store_{nullptr};
  PartitionLeafSet leaves_;
  Schema input_schema_;
  std::vector<slot_t> key_cols_;
  std::vector<Expression> distinct_on_exprs_;
  bool has_seq_suffix_{false};
  size_t payload_width_{0};
  size_t budget_bytes_{0};
  std::string label_;
  QueryMemoryGrant* grant_{nullptr};
  std::optional<QueryMemoryGrant::ActiveConsumerGuard> guard_;

  size_t leaf_idx_{0};
  std::vector<Row> hash_leaf_rows_;
  size_t hash_leaf_cursor_{0};
  std::optional<QueryMemoryGrant::LocalBatchCache> hash_leaf_cache_;
  std::unique_ptr<ExternalSorter> skew_sorter_;
  std::unique_ptr<ExternalSorter> restored_order_sorter_;
  Row prev_key_;
  bool have_prev_key_{false};
  bool opened_{false};
  Status open_error_{Status::kSuccess};
};

}  // namespace

// --- OocSortSink ---

OocSortSink::OocSortSink(std::vector<KeySpec> keys, Schema input_schema,
                         std::optional<size_t> limit, size_t offset,
                         std::string label, bool with_ties)
    : keys_(std::move(keys)),
      input_schema_(std::move(input_schema)),
      limit_(limit),
      offset_(offset),
      label_(std::move(label)),
      with_ties_(with_ties),
      payload_cols_(input_schema_.ColumnCount()) {}

std::optional<size_t> OocSortSink::ColumnarKeySlot() const {
  if (label_ != "BufferedSort" || keys_.size() != 1 || limit_.has_value() ||
      offset_ != 0 || keys_[0].collation != Collation::kNone) {
    return std::nullopt;
  }
  const KeySpec& key = keys_[0];
  std::optional<size_t> slot = key.column_slot;
  if (!slot.has_value() && key.expression &&
      key.expression->Type() == TypeTag::kColumnValue) {
    const int offset =
        input_schema_.Offset(key.expression->AsColumnValue().GetColumnName());
    if (offset >= 0) {
      slot = static_cast<size_t>(offset);
    }
  }
  if (!slot.has_value() || *slot >= input_schema_.ColumnCount()) {
    return std::nullopt;
  }
  const Column& column = input_schema_.GetColumn(*slot);
  return column.Type() == ValueType::kInt64 && !column.IsUnsigned()
             ? slot
             : std::nullopt;
}

size_t OocSortSink::PreferredColumnarGrantBytes() const {
  // The retained payload plus its permutation can exceed the generic
  // 256 KiB request even for a few batches of wide tuples without statistics.
  return ColumnarKeySlot().has_value() ? size_t{512} << 10 : 0;
}

void OocSortSink::SetOutputProjection(std::vector<slot_t> output_slots,
                                      Schema output_schema) {
  output_projection_ = std::move(output_slots);
  output_schema_ = std::move(output_schema);
}

Status OocSortSink::Init(PipelineContext* ctx, size_t worker_count) {
  consumer_guard_.emplace(&ctx->grant);
  direct_slots_.assign(keys_.size(), std::nullopt);
  computed_key_indices_.clear();
  input_rows_ = 0;
  output_rows_ = 0;
  spilled_ = false;
  combined_ = false;
  finalized_ = false;
  worker_count_ = std::max<size_t>(1, worker_count);
  next_seq_.store(0, std::memory_order_relaxed);
  columnar_batches_.clear();
  columnar_memory_.reset();
  const bool valid_projection =
      !output_projection_.has_value() ||
      std::ranges::all_of(*output_projection_, [&](slot_t slot) {
        return slot < input_schema_.ColumnCount();
      });
  if (worker_count_ == 1 && valid_projection && ColumnarKeySlot().has_value() &&
      !ProcessMemoryBudget::Global().AlwaysSpillEnabled()) {
    columnar_memory_.emplace(&ctx->grant, size_t{16} << 10);
  }
  const size_t total_budget = ctx->OperatorBudgetBytes();
  per_worker_budget_ =
      worker_count_ > 1
          ? std::max<size_t>(size_t{16} << 10, total_budget / worker_count_)
          : total_budget;
  workers_.clear();
  workers_.resize(worker_count_);

  for (size_t i = 0; i < keys_.size(); ++i) {
    const auto column_slot = keys_[i].column_slot;
    if (column_slot.has_value()) {
      if (*column_slot > std::numeric_limits<slot_t>::max()) {
        return StatusError(StatusCode::kInvalidArgument,
                           "sort key column slot is out of range");
      }
      direct_slots_[i] = static_cast<slot_t>(*column_slot);
    } else if (keys_[i].expression &&
               keys_[i].expression->Type() == TypeTag::kColumnValue) {
      const int offset = input_schema_.Offset(
          keys_[i].expression->AsColumnValue().GetColumnName());
      if (offset >= 0) {
        if (std::cmp_greater(offset, std::numeric_limits<slot_t>::max())) {
          return StatusError(StatusCode::kInvalidArgument,
                             "sort key column slot is out of range");
        }
        direct_slots_[i] = static_cast<slot_t>(offset);
      } else {
        computed_key_indices_.push_back(i);
      }
    } else {
      computed_key_indices_.push_back(i);
    }
  }
  // Per-worker sorters are built lazily by EnsureWorkerSorter on each worker's
  // first non-empty Consume: computed-key and seq column indices are
  // payload_cols-relative, and the payload width is only known once a chunk
  // arrives (input_schema_ may be empty while chunks still carry columns).
  return Status::kSuccess;
}

Status OocSortSink::EnsureWorkerSorter(PipelineContext* ctx, size_t worker_id,
                                       size_t payload_cols) {
  if (worker_id >= workers_.size()) {
    return StatusError(StatusCode::kInvalidArgument,
                       "sort worker_id out of range");
  }
  WorkerState& w = workers_[worker_id];
  if (w.sorter != nullptr) {
    if (payload_cols != w.payload_cols) {
      return StatusError(StatusCode::kInvalidArgument,
                         "sort input column count changed between batches");
    }
    return Status::kSuccess;
  }
  w.payload_cols = payload_cols;
  if (output_projection_.has_value()) {
    for (const slot_t slot : *output_projection_) {
      if (slot >= payload_cols) {
        return StatusError(StatusCode::kInvalidArgument,
                           "sort output projection slot is out of range");
      }
    }
  }
  // Computed-key and seq columns are appended after the payload; every
  // sorter index must fit slot_t or it aliases a real column.
  constexpr size_t kSlotCount =
      static_cast<size_t>(std::numeric_limits<slot_t>::max()) + 1;
  const size_t sequence_columns = limit_.has_value() ? 1 : 0;
  if (computed_key_indices_.size() > kSlotCount - sequence_columns) {
    return StatusError(StatusCode::kInvalidArgument,
                       "sort key column slot is out of range");
  }
  const size_t appended_cols = computed_key_indices_.size() + sequence_columns;
  if (appended_cols > 0 && payload_cols > kSlotCount - appended_cols) {
    return StatusError(StatusCode::kInvalidArgument,
                       "sort key column slot is out of range");
  }
  std::vector<OocSortKey> sorter_keys;
  sorter_keys.reserve(keys_.size() + (limit_.has_value() ? 1U : 0U));

  size_t extra_idx = 0;
  for (size_t i = 0; i < keys_.size(); ++i) {
    const auto direct_slot = direct_slots_[i];
    if (direct_slot.has_value() && direct_slot.value() >= payload_cols) {
      return StatusError(StatusCode::kInvalidArgument,
                         "sort key column slot is out of range");
    }
    slot_t sort_slot = 0;
    if (direct_slot.has_value()) {
      sort_slot = direct_slot.value();
    } else {
      sort_slot = static_cast<slot_t>(payload_cols + extra_idx++);
    }
    sorter_keys.push_back(OocSortKey{
        .column_index = sort_slot,
        .ascending = keys_[i].ascending,
        .nulls_first = keys_[i].nulls_first,
        .collation = keys_[i].collation,
    });
  }
  if (limit_.has_value()) {
    // Deterministic FIFO tie-breaker for bounded Top-N heaps / spilled runs.
    sorter_keys.push_back(OocSortKey{
        .column_index = static_cast<slot_t>(payload_cols + extra_idx++),
        .ascending = true,
        .nulls_first = false,
        .collation = Collation::kNone,
    });
  }

  std::optional<size_t> effective_limit;
  if (limit_.has_value()) {
    const size_t lim = *limit_;
    if (with_ties_ && lim > 0) {
      effective_limit = std::nullopt;
    } else if (offset_ > std::numeric_limits<size_t>::max() - lim) {
      effective_limit = std::numeric_limits<size_t>::max();
    } else {
      effective_limit = lim + offset_;
    }
  }

  w.sorter_keys = sorter_keys;
  ExternalSorter::Options opts;
  opts.spill_store = &ctx->spill_store;
  opts.memory_budget_bytes = per_worker_budget_;
  opts.grant = &ctx->grant;
  opts.keys = std::move(sorter_keys);
  opts.limit = effective_limit;
  // OocSortSink already holds `consumer_guard_` for the stage (and hands it
  // off to the output source at Finalize); skip per-worker guards so active
  // consumers are not over-counted as W + 1.
  opts.register_consumer_guard = false;
  w.sorter = std::make_unique<ExternalSorter>(std::move(opts));
  return Status::kSuccess;
}

Status OocSortSink::FallBackToRowSort(PipelineContext* ctx) {
  if (!columnar_batches_.empty()) {
    if (!columnar_memory_.has_value()) {
      return Status::kCorrupt;
    }
    auto* memory = &*columnar_memory_;
    RETURN_IF_FAIL(
        EnsureWorkerSorter(ctx, 0, columnar_batches_.front().ColumnCount()));
    for (DataChunk& buffered : columnar_batches_) {
      if (ctx != nullptr) {
        RETURN_IF_FAIL(ctx->CheckCancelled());
      }
      DataChunk batch = std::move(buffered);
      memory->Release(BufferedChunkBytes(batch));
      memory->FlushUnusedCache();
      RETURN_IF_FAIL(workers_[0].sorter->AddChunk(batch));
      workers_[0].input_rows += batch.Size();
    }
    std::vector<DataChunk>().swap(columnar_batches_);
  }
  columnar_memory_.reset();
  return Status::kSuccess;
}

Status OocSortSink::OnSpillRequested(PipelineContext* ctx) {
  if (columnar_memory_.has_value()) {
    RETURN_IF_FAIL(FallBackToRowSort(ctx));
  }
  for (WorkerState& w : workers_) {
    if (w.sorter != nullptr) {
      RETURN_IF_FAIL(w.sorter->ForceSpillCurrentRun());
    }
  }
  return Status::kSuccess;
}

Status OocSortSink::OnSpillRequested(PipelineContext* ctx, size_t worker_id) {
  if (worker_id == 0 && columnar_memory_.has_value()) {
    RETURN_IF_FAIL(FallBackToRowSort(ctx));
  }
  if (worker_id < workers_.size() && workers_[worker_id].sorter != nullptr) {
    return workers_[worker_id].sorter->ForceSpillCurrentRun();
  }
  return Status::kSuccess;
}

Status OocSortSink::Combine(PipelineContext* ctx) {
  if (combined_) {
    return Status::kSuccess;
  }
  combined_ = true;
  if (columnar_memory_.has_value()) {
    return Status::kSuccess;
  }
  std::vector<size_t> active;
  active.reserve(workers_.size());
  for (size_t wi = 0; wi < workers_.size(); ++wi) {
    if (workers_[wi].sorter != nullptr) {
      active.push_back(wi);
    }
  }
  if (active.size() <= 1) {
    for (const size_t wi : active) {
      RETURN_IF_FAIL(workers_[wi].sorter->Finish());
    }
    return Status::kSuccess;
  }
  // Finish all per-worker sorters in parallel (`PIPE-03`).
  const int64_t deadline_ns = Transaction::ThreadStatementDeadlineNs();
  std::vector<Status> statuses(active.size(), Status::kSuccess);
  const Status par_st = RunParallelTasks(active.size(), [&](size_t idx) {
    Transaction::ScopedThreadStatementDeadline deadline_guard(deadline_ns);
    OocQueryScope ooc_scope(&ctx->ooc_metrics);
    statuses[idx] = workers_[active[idx]].sorter->Finish();
  });
  RETURN_IF_FAIL(par_st);
  for (const Status& st : statuses) {
    RETURN_IF_FAIL(st);
  }
  return Status::kSuccess;
}

Status OocSortSink::Consume(PipelineContext* ctx, size_t worker_id,
                            const DataChunk& input) {
  if (input.Empty()) {
    return Status::kSuccess;
  }
  if (ctx != nullptr) {
    RETURN_IF_FAIL(ctx->CheckCancelled());
  }
  if (columnar_memory_.has_value()) {
    const auto key_slot = direct_slots_.front();
    if (!key_slot.has_value()) {
      return Status::kCorrupt;
    }
    const size_t bytes = BufferedChunkBytes(input);
    const size_t held = columnar_memory_->HeldBytes();
    if (worker_id == 0 && input.HasLayout(input_schema_) &&
        input.Size() <= std::numeric_limits<uint32_t>::max() &&
        input.ColumnAt(*key_slot).Type() == ValueType::kInt64 &&
        !input.ColumnAt(*key_slot).IsUnsigned() &&
        !input.ColumnAt(*key_slot).IsHeterogeneous() &&
        !ctx->grant.SpillRequested() &&
        bytes <= per_worker_budget_ - std::min(per_worker_budget_, held) &&
        columnar_memory_->Reserve(bytes)) {
      columnar_batches_.push_back(input);
      ctx->ooc_metrics.RecordOperatorPeakBytes(columnar_memory_->HeldBytes());
      return Status::kSuccess;
    }
    RETURN_IF_FAIL(FallBackToRowSort(ctx));
  }
  RETURN_IF_FAIL(EnsureWorkerSorter(ctx, worker_id, input.ColumnCount()));
  WorkerState& w = workers_[worker_id];
  w.input_rows += input.Size();
  if (computed_key_indices_.empty() && !limit_.has_value()) {
    return w.sorter->AddChunk(input);
  }
  const bool can_fast_skip_topk =
      limit_.has_value() && computed_key_indices_.empty();
  const size_t sql_key_count = keys_.size();
  // Claim a unique contiguous tie-breaker range per batch (`OOC-19`) so
  // parallel workers never assign colliding sequence numbers on Top-N ties.
  int64_t seq = limit_.has_value()
                    ? next_seq_.fetch_add(static_cast<int64_t>(input.Size()),
                                          std::memory_order_relaxed)
                    : 0;
  for (size_t r = 0; r < input.Size(); ++r) {
    if (can_fast_skip_topk &&
        w.sorter->ShouldSkipTopKChunkRow(input, r, sql_key_count)) {
      ++seq;
      w.sorter->RecordSkippedRow();
      continue;
    }
    Row row = input.RowAt(r);
    // RowAt already reserves exactly Count(); reserve once more only when
    // trailing computed-key / seq columns will actually be appended.
    if (!computed_key_indices_.empty() || limit_.has_value()) {
      row.values_.reserve(row.Count() + computed_key_indices_.size() +
                          (limit_.has_value() ? 1U : 0U));
    }
    for (const size_t kidx : computed_key_indices_) {
      ASSIGN_OR_RETURN(
          Value, kv,
          EvalRowExpression(keys_[kidx].expression, input_schema_, row));
      row.values_.push_back(std::move(kv));
    }
    if (limit_.has_value()) {
      row.values_.emplace_back(seq++);
    }
    RETURN_IF_FAIL(w.sorter->AddRow(std::move(row)));
  }
  return Status::kSuccess;
}

StatusOr<std::shared_ptr<PipelineSource>> OocSortSink::Finalize(
    PipelineContext* ctx) {
  if (columnar_memory_.has_value()) {
    const auto key_slot = direct_slots_.front();
    if (!key_slot.has_value()) {
      return Status::kCorrupt;
    }
    input_rows_ = 0;
    for (const DataChunk& batch : columnar_batches_) {
      input_rows_ += batch.Size();
    }
    output_rows_ = input_rows_;
    finalized_ = true;
    auto source = std::make_shared<ColumnarIntSortOutput>(
        std::move(columnar_batches_), *key_slot, keys_[0].ascending,
        keys_[0].nulls_first.value_or(keys_[0].ascending), output_projection_,
        label_ + "Output", std::move(*columnar_memory_));
    columnar_memory_.reset();
    consumer_guard_.reset();
    return std::shared_ptr<PipelineSource>(std::move(source));
  }
  if (!combined_) {
    RETURN_IF_FAIL(Combine(ctx));
  }
  std::vector<std::unique_ptr<ExternalSorter>> active_sorters;
  std::vector<OocSortKey> merge_keys;
  bool have_payload_cols = false;
  input_rows_ = 0;
  spilled_ = false;
  for (WorkerState& w : workers_) {
    input_rows_ += w.input_rows;
    if (w.sorter == nullptr) {
      continue;
    }
    if (!have_payload_cols) {
      payload_cols_ = w.payload_cols;
      merge_keys = w.sorter_keys;
      have_payload_cols = true;
    } else if (w.payload_cols != payload_cols_) {
      return StatusError(StatusCode::kInvalidArgument,
                         "sort input column count changed between workers");
    }
    RETURN_IF_FAIL(w.sorter->Finish());
    if (w.sorter->Spilled()) {
      spilled_ = true;
    }
    active_sorters.push_back(std::move(w.sorter));
  }
  workers_.clear();
  finalized_ = true;
  // The sorter is configured with an effective limit of limit_ + offset_, so
  // it keeps enough sorted rows for the output source to skip offset_ and
  // still emit limit_ rows. Trimming the Top-N heap to that many rows does not
  // change the result, so this min() remains exact even when input_rows_ is
  // larger than limit_ + offset_.
  const size_t after_offset =
      input_rows_ > offset_ ? (input_rows_ - offset_) : 0;
  const size_t tie_key_count =
      (with_ties_ && limit_.has_value() && *limit_ > 0) ? keys_.size() : 0;
  output_rows_ =
      limit_.has_value()
          ? (with_ties_ ? after_offset : std::min(after_offset, *limit_))
          : after_offset;
  if (active_sorters.size() <= 1) {
    std::unique_ptr<ExternalSorter> single =
        active_sorters.empty() ? nullptr : std::move(active_sorters[0]);
    std::vector<OocSortKey> tie_keys;
    if (tie_key_count > 0 && tie_key_count <= merge_keys.size()) {
      tie_keys.assign(
          merge_keys.begin(),
          merge_keys.begin() + static_cast<std::ptrdiff_t>(tie_key_count));
    }
    std::shared_ptr<PipelineSource> src =
        std::make_shared<ExternalSorterOutputSource>(
            std::move(single), payload_cols_, offset_, limit_,
            output_projection_, std::move(consumer_guard_), label_ + "Output",
            std::move(tie_keys));
    consumer_guard_.reset();
    return src;
  }
  std::shared_ptr<PipelineSource> src =
      std::make_shared<KWayExternalSorterOutputSource>(
          std::move(active_sorters), std::move(merge_keys), payload_cols_,
          offset_, limit_, output_projection_, std::move(consumer_guard_),
          label_ + "Output", tie_key_count);
  consumer_guard_.reset();
  return src;
}

std::string OocSortSink::Describe() const {
  return limit_.has_value() ? (label_ + "(limit=" + std::to_string(*limit_) +
                               (with_ties_ ? ", with ties" : "") + ")")
                            : label_;
}

void OocSortSink::Explain(std::ostream& out, int indent) const {
  const std::string pad(static_cast<size_t>(std::max(0, indent)), ' ');
  if (limit_.has_value()) {
    out << pad << "TopN (limit=" << *limit_ << ", offset=" << offset_
        << (with_ties_ ? ", with ties" : "") << ")\n";
  } else {
    const bool parallel = !finalized_ || worker_count_ > 1;
    out << pad << (parallel ? "ParallelSort (" : "Sort (") << label_ << ")\n";
  }
}

void OocSortSink::DumpExplain(std::ostream& out, int indent) const {
  Explain(out, indent);
  if (finalized_ && limit_.has_value()) {
    const std::string pad(static_cast<size_t>(std::max(0, indent)), ' ');
    out << pad << "TopN heap_capacity=" << *limit_
        << " input_rows=" << input_rows_ << " output_rows=" << output_rows_
        << "\n";
  }
}

// --- OocDistinctSink ---

OocDistinctSink::OocDistinctSink(Schema input_schema,
                                 std::vector<slot_t> key_cols,
                                 std::string label,
                                 std::vector<Expression> distinct_on_exprs,
                                 bool preserve_input_order)
    : input_schema_(std::move(input_schema)),
      key_cols_(std::move(key_cols)),
      label_(std::move(label)),
      distinct_on_exprs_(std::move(distinct_on_exprs)),
      preserve_input_order_(preserve_input_order) {}

OocDistinctSink::~OocDistinctSink() {
  for (WorkerState& w : workers_) {
    w.partitioner.reset();
    std::vector<Row>().swap(w.unique_rows);
    w.index.Reset();
    if (w.grant_cache.has_value()) {
      w.grant_cache->ReleaseAll();
    }
  }
  workers_.clear();
}

StatusOr<Row> OocDistinctSink::ExtractKey(const Row& row) const {
  std::vector<Value> vals;
  if (!distinct_on_exprs_.empty()) {
    vals.reserve(distinct_on_exprs_.size());
    for (const Expression& expr : distinct_on_exprs_) {
      ASSIGN_OR_RETURN(Value, ev, EvalRowExpression(expr, input_schema_, row));
      vals.push_back(relational_detail::CanonicalDistinctValue(ev));
    }
    return Row(std::move(vals));
  }
  if (key_cols_.empty()) {
    const size_t limit =
        preserve_input_order_
            ? std::min<size_t>(row.Count(), input_schema_.ColumnCount())
            : row.Count();
    vals.reserve(limit);
    for (size_t i = 0; i < limit; ++i) {
      vals.push_back(relational_detail::CanonicalDistinctValue(row[i]));
    }
  } else {
    vals.reserve(key_cols_.size());
    for (slot_t c : key_cols_) {
      if (c >= row.Count()) {
        return StatusError(StatusCode::kCorrupt,
                           "distinct key column slot is out of range");
      }
      vals.push_back(relational_detail::CanonicalDistinctValue(row[c]));
    }
  }
  return Row(std::move(vals));
}

Status OocDistinctSink::SpillRow(RecursivePartitioner& partitioner, Row row,
                                 uint64_t seq) {
  if (preserve_input_order_) {
    if (seq > static_cast<uint64_t>(std::numeric_limits<int64_t>::max())) {
      return StatusError(StatusCode::kTooBigData,
                         "distinct spill order sequence exceeds INT64");
    }
    row.values_.resize(input_schema_.ColumnCount());
    row.values_.emplace_back(static_cast<int64_t>(seq));
  }
  return partitioner.AddRow(std::move(row));
}

Status OocDistinctSink::Init(PipelineContext* ctx, size_t worker_count) {
  consumer_guard_.emplace(&ctx->grant);
  budget_bytes_ = ctx->OperatorBudgetBytes();
  worker_count_ = std::max<size_t>(1, worker_count);
  combined_ = false;
  const size_t per_worker_budget =
      worker_count_ > 1
          ? std::max<size_t>(size_t{16} << 10, budget_bytes_ / worker_count_)
          : budget_bytes_;
  workers_.clear();
  workers_.resize(worker_count_);
  const size_t refill =
      per_worker_budget > 0
          ? std::min<size_t>(
                QueryMemoryGrant::LocalBatchCache::kDefaultRefillBytes,
                std::max<size_t>(65536, per_worker_budget / 4))
          : QueryMemoryGrant::LocalBatchCache::kDefaultRefillBytes;
  for (WorkerState& w : workers_) {
    w.budget_bytes = per_worker_budget;
    w.refill_bytes = refill;
    w.initialized = false;
    w.next_seq = 0;
    w.spilled = false;
    w.mem_bytes = 0;
    w.partition_key_status = Status::kSuccess;
    w.combined_leaves.reset();
  }
  return Status::kSuccess;
}

void OocDistinctSink::EnsureWorkerInitialized(PipelineContext* ctx,
                                              WorkerState* w) {
  if (w->initialized) {
    return;
  }
  w->initialized = true;
  if (ctx != nullptr) {
    w->grant_cache.emplace(&ctx->grant, w->refill_bytes);
  }
}

Status OocDistinctSink::OnSpillRequested(PipelineContext* ctx) {
  for (WorkerState& w : workers_) {
    if (!w.initialized) {
      continue;
    }
    if (!w.spilled && !w.unique_rows.empty()) {
      RETURN_IF_FAIL(TransitionWorkerToSpill(ctx, &w));
    }
    if (w.grant_cache.has_value()) {
      w.grant_cache->FlushUnusedCache();
    }
  }
  return Status::kSuccess;
}

Status OocDistinctSink::OnSpillRequested(PipelineContext* ctx,
                                         size_t worker_id) {
  if (worker_id >= workers_.size()) {
    return Status::kSuccess;
  }
  WorkerState& w = workers_[worker_id];
  if (!w.initialized) {
    return Status::kSuccess;
  }
  if (!w.spilled && !w.unique_rows.empty()) {
    RETURN_IF_FAIL(TransitionWorkerToSpill(ctx, &w));
  }
  if (w.grant_cache.has_value()) {
    w.grant_cache->FlushUnusedCache();
  }
  return Status::kSuccess;
}

Status OocDistinctSink::Combine(PipelineContext* ctx) {
  if (combined_) {
    return Status::kSuccess;
  }
  combined_ = true;
  std::vector<size_t> spilled_workers;
  for (size_t wi = 0; wi < workers_.size(); ++wi) {
    if (workers_[wi].spilled && workers_[wi].partitioner != nullptr) {
      spilled_workers.push_back(wi);
    }
  }
  if (spilled_workers.size() <= 1) {
    return Status::kSuccess;
  }
  const int64_t deadline_ns = Transaction::ThreadStatementDeadlineNs();
  std::vector<Status> statuses(spilled_workers.size(), Status::kSuccess);
  const Status par_st =
      RunParallelTasks(spilled_workers.size(), [&](size_t idx) {
        Transaction::ScopedThreadStatementDeadline deadline_guard(deadline_ns);
        OocQueryScope ooc_scope(&ctx->ooc_metrics);
        WorkerState& w = workers_[spilled_workers[idx]];
        PartitionLeafSet leaves;
        Status st = w.partitioner->Finalize(&leaves);
        if (st.ok()) {
          w.partitioner.reset();
          w.combined_leaves.emplace(std::move(leaves));
        }
        statuses[idx] = st;
      });
  RETURN_IF_FAIL(par_st);
  for (const Status& st : statuses) {
    RETURN_IF_FAIL(st);
  }
  return Status::kSuccess;
}

Status OocDistinctSink::TransitionWorkerToSpill(PipelineContext* ctx,
                                                WorkerState* w) {
  if (w->spilled) {
    return Status::kSuccess;
  }
  RecursivePartitioner::Options opts;
  opts.spill_store = &ctx->spill_store;
  opts.memory_budget_bytes = w->budget_bytes;
  opts.grant = &ctx->grant;
  auto candidate = std::make_unique<RecursivePartitioner>(
      opts, [this, w](const Row& r) -> uint64_t {
        StatusOr<Row> k = ExtractKey(r);
        if (!k.HasValue()) {
          // The hash functor cannot return Status. Remember the first failure
          // so Finalize surfaces it rather than bucketing every row to 0.
          if (w->partition_key_status.ok()) {
            w->partition_key_status = k.GetStatus();
          }
          return 0;
        }
        return HashCanonicalRow(k.Value());
      });

  for (size_t i = 0; i < w->unique_rows.size(); ++i) {
    if (ctx != nullptr && (i & 4095U) == 0) {
      RETURN_IF_FAIL(ctx->CheckCancelled());
    }
    RETURN_IF_FAIL(SpillRow(*candidate, w->unique_rows[i], i));
  }
  RETURN_IF_FAIL(w->partition_key_status);
  w->partitioner = std::move(candidate);
  w->next_seq = std::max<uint64_t>(w->next_seq, w->unique_rows.size());
  std::vector<Row>().swap(w->unique_rows);
  w->index.Reset();
  w->mem_bytes = 0;
  if (w->grant_cache.has_value()) {
    w->grant_cache->ReleaseAll();
  }
  w->spilled = true;
  return Status::kSuccess;
}

Status OocDistinctSink::Consume(PipelineContext* ctx, size_t worker_id,
                                const DataChunk& input) {
  if (input.Empty()) {
    return Status::kSuccess;
  }
  if (ctx != nullptr) {
    RETURN_IF_FAIL(ctx->CheckCancelled());
  }
  if (worker_id >= workers_.size()) {
    return StatusError(StatusCode::kInvalidArgument,
                       "distinct worker_id out of range");
  }
  WorkerState& w = workers_[worker_id];
  EnsureWorkerInitialized(ctx, &w);
  const bool always_spill = ProcessMemoryBudget::Global().AlwaysSpillEnabled();
  if (!w.spilled && always_spill) {
    RETURN_IF_FAIL(TransitionWorkerToSpill(ctx, &w));
  }
  const size_t max_key_cols = std::numeric_limits<size_t>::max();
  for (size_t r = 0; r < input.Size(); ++r) {
    Row row = input.RowAt(r);
    if (w.spilled) {
      RETURN_IF_FAIL(SpillRow(*w.partitioner, std::move(row), w.next_seq));
      w.next_seq += static_cast<uint64_t>(preserve_input_order_);
      continue;
    }
    std::optional<Row> computed_key;
    uint64_t hash = 0;
    if (!distinct_on_exprs_.empty()) {
      ASSIGN_OR_RETURN(Row, key, ExtractKey(row));
      hash = HashCanonicalRow(key);
      if (DistinctFlatContainsKey(w.index, key, hash)) {
        continue;
      }
      computed_key.emplace(std::move(key));
    } else {
      hash = HashRowKeyDirect(row, key_cols_, max_key_cols);
      if (DistinctFlatContainsDirect(w.index, w.unique_rows, row, hash,
                                     key_cols_, max_key_cols)) {
        continue;
      }
    }
    const size_t add_bytes = EstimateDistinctInsertBytes(
        w.index, w.unique_rows, row,
        computed_key.has_value() ? &*computed_key : nullptr);
    if ((w.budget_bytes > 0 && (add_bytes > w.budget_bytes ||
                                w.mem_bytes > w.budget_bytes - add_bytes)) ||
        (w.grant_cache.has_value() && !w.grant_cache->Reserve(add_bytes))) {
      RETURN_IF_FAIL(TransitionWorkerToSpill(ctx, &w));
      RETURN_IF_FAIL(SpillRow(*w.partitioner, std::move(row), w.next_seq));
      w.next_seq += static_cast<uint64_t>(preserve_input_order_);
      continue;
    }
    RETURN_IF_FAIL(InsertIntoDistinctFlatIndex(
        &w.index, &w.unique_rows, std::move(row), hash, std::move(computed_key),
        w.grant_cache.has_value() ? &*w.grant_cache : nullptr, add_bytes));
    ++w.next_seq;
    w.mem_bytes += add_bytes;
    ObserveBatchedPeakMemory(w.mem_bytes, &w.last_reported_peak_bytes);
  }
  return Status::kSuccess;
}

StatusOr<std::shared_ptr<PipelineSource>> OocDistinctSink::Finalize(
    PipelineContext* ctx) {
  if (!combined_) {
    RETURN_IF_FAIL(Combine(ctx));
  }
  std::vector<size_t> active_workers;
  bool any_spilled = false;
  size_t total_unique_rows = 0;
  size_t total_unique_bytes = 0;
  for (size_t i = 0; i < workers_.size(); ++i) {
    FlushBatchedPeakMemory(workers_[i].mem_bytes,
                           &workers_[i].last_reported_peak_bytes);
    RETURN_IF_FAIL(workers_[i].partition_key_status);
    if (workers_[i].spilled || !workers_[i].unique_rows.empty() ||
        workers_[i].combined_leaves.has_value()) {
      active_workers.push_back(i);
      any_spilled |= workers_[i].spilled;
      total_unique_rows += workers_[i].unique_rows.size();
      total_unique_bytes += workers_[i].mem_bytes;
    } else if (workers_[i].grant_cache.has_value()) {
      workers_[i].grant_cache->ReleaseAll();
    }
  }
  if (active_workers.empty()) {
    workers_.clear();
    auto out_guard = std::move(consumer_guard_);
    consumer_guard_.reset();
    return std::make_shared<RowVectorSource>(
        std::vector<Row>{}, label_ + "Output", std::move(out_guard));
  }
  if (active_workers.size() == 1) {
    WorkerState& only = workers_[active_workers[0]];
    if (!only.spilled) {
      std::vector<Row> rows = std::move(only.unique_rows);
      std::vector<Row>().swap(only.unique_rows);
      only.index.Reset();
      only.mem_bytes = 0;
      auto out_guard = std::move(consumer_guard_);
      consumer_guard_.reset();
      auto out_cache = std::move(only.grant_cache);
      only.grant_cache.reset();
      workers_.clear();
      return std::make_shared<RowVectorSource>(
          std::move(rows), label_ + "Output", std::move(out_guard),
          std::move(out_cache));
    }
    PartitionLeafSet leaves;
    RETURN_IF_FAIL(only.partition_key_status);
    RETURN_IF_FAIL(only.partitioner->Finalize(&leaves));
    only.partitioner.reset();
    workers_.clear();
    consumer_guard_.reset();
    return std::make_shared<DistinctOutputSource>(
        &ctx->spill_store, std::move(leaves), input_schema_, key_cols_,
        distinct_on_exprs_, preserve_input_order_, budget_bytes_, label_,
        &ctx->grant);
  }

  // Multi-worker merge:
  // If no worker spilled, merge unique_rows in memory first and transition to a
  // single RecursivePartitioner only if the merged state exceeds budget.
  Status merged_key_status = Status::kSuccess;
  auto make_merged_partitioner = [&]() {
    RecursivePartitioner::Options opts;
    opts.spill_store = &ctx->spill_store;
    opts.memory_budget_bytes = budget_bytes_;
    opts.grant = &ctx->grant;
    return std::make_unique<RecursivePartitioner>(
        opts, [this, &merged_key_status](const Row& r) -> uint64_t {
          StatusOr<Row> k = ExtractKey(r);
          if (!k.HasValue()) {
            if (merged_key_status.ok()) {
              merged_key_status = k.GetStatus();
            }
            return 0;
          }
          return HashCanonicalRow(k.Value());
        });
  };

  std::unique_ptr<RecursivePartitioner> merged_partitioner;
  if (!any_spilled) {
    const bool can_parallel_distinct =
        !preserve_input_order_ && distinct_on_exprs_.empty() &&
        total_unique_rows > 4096 && active_workers.size() >= 2 &&
        !ProcessMemoryBudget::Global().AlwaysSpillEnabled() &&
        (budget_bytes_ == 0 || total_unique_bytes <= budget_bytes_);
    if (can_parallel_distinct) {
      size_t num_parts = 4;
      const size_t max_parts = std::min<size_t>(active_workers.size(), 32);
      while (num_parts * 2 <= max_parts &&
             total_unique_rows / (num_parts * 2) >= 256) {
        num_parts *= 2;
      }
      const size_t num_active = active_workers.size();
      const int64_t deadline_ns = Transaction::ThreadStatementDeadlineNs();

      std::optional<QueryMemoryGrant::LocalBatchCache> bucket_cache;
      const size_t bucket_bytes = total_unique_rows * sizeof(uint32_t);
      bool parallel_budget_ok = true;
      if (ctx != nullptr && bucket_bytes > 0) {
        bucket_cache.emplace(
            &ctx->grant,
            QueryMemoryGrant::LocalBatchCache::kDefaultRefillBytes);
        parallel_budget_ok =
            (budget_bytes_ == 0 ||
             total_unique_bytes <=
                 budget_bytes_ - std::min(budget_bytes_, bucket_bytes)) &&
            bucket_cache->Reserve(bucket_bytes);
      }

      if (parallel_budget_ok) {
        std::vector<std::vector<std::vector<uint32_t>>> buckets(
            num_active, std::vector<std::vector<uint32_t>>(num_parts));
        std::vector<Status> scatter_statuses(num_active, Status::kSuccess);
        const Status scatter_st = RunParallelTasks(num_active, [&](size_t ai) {
          Transaction::ScopedThreadStatementDeadline deadline_guard(
              deadline_ns);
          WorkerState& w = workers_[active_workers[ai]];
          // Keep `w.index.row_hashes` before resetting slots so we avoid
          // recomputing hashes for every row across workers.
          std::vector<uint64_t> row_hashes = std::move(w.index.row_hashes);
          w.index.Reset();
          const size_t nr = w.unique_rows.size();
          scatter_statuses[ai] = RunAllocSafe(
              [&]() {
                auto& wb = buckets[ai];
                for (size_t p = 0; p < num_parts; ++p) {
                  wb[p].reserve((nr / num_parts) + 8);
                }
                for (size_t r = 0; r < nr; ++r) {
                  const uint64_t h =
                      r < row_hashes.size()
                          ? row_hashes[r]
                          : HashRowKeyDirect(
                                w.unique_rows[r], key_cols_,
                                std::numeric_limits<size_t>::max());
                  const size_t p = static_cast<size_t>(h & (num_parts - 1));
                  wb[p].push_back(static_cast<uint32_t>(r));
                }
              },
              "distinct parallel scatter allocation failed",
              StatusCode::kMemoryLimitExceeded,
              "distinct parallel scatter buffer is too large");
        });
        RETURN_IF_FAIL(scatter_st);
        for (const Status& st : scatter_statuses) {
          RETURN_IF_FAIL(st);
        }

        std::vector<std::vector<Row>> part_unique(num_parts);
        std::vector<size_t> part_bytes(num_parts, 0);
        std::vector<Status> merge_statuses(num_parts, Status::kSuccess);
        const Status merge_st = RunParallelTasks(num_parts, [&](size_t p) {
          Transaction::ScopedThreadStatementDeadline deadline_guard(
              deadline_ns);
          merge_statuses[p] = RunExceptionSafe(
              [&]() -> Status {
                DistinctFlatIndex local_index;
                auto& out_vec = part_unique[p];
                size_t local_bytes = 0;
                size_t step = 0;
                for (size_t ai = 0; ai < num_active; ++ai) {
                  WorkerState& w = workers_[active_workers[ai]];
                  for (const uint32_t r : buckets[ai][p]) {
                    if (ctx != nullptr && (step++ & 4095U) == 0) {
                      RETURN_IF_FAIL(ctx->CheckCancelled());
                    }
                    Row row = std::move(w.unique_rows[r]);
                    const uint64_t h = HashRowKeyDirect(
                        row, key_cols_, std::numeric_limits<size_t>::max());
                    if (DistinctFlatContainsDirect(
                            local_index, out_vec, row, h, key_cols_,
                            std::numeric_limits<size_t>::max())) {
                      continue;
                    }
                    const size_t add_b = EstimateDistinctInsertBytes(
                        local_index, out_vec, row, nullptr);
                    RETURN_IF_FAIL(InsertIntoDistinctFlatIndex(
                        &local_index, &out_vec, std::move(row), h, std::nullopt,
                        nullptr, add_b));
                    local_bytes += add_b;
                  }
                }
                local_index.Reset();
                part_bytes[p] = local_bytes;
                return Status::kSuccess;
              },
              "distinct parallel merge allocation failed",
              StatusCode::kRuntimeError);
        });
        std::vector<std::vector<std::vector<uint32_t>>>().swap(buckets);
        if (bucket_cache.has_value()) {
          bucket_cache->ReleaseAll();
          bucket_cache.reset();
        }
        for (WorkerState& w : workers_) {
          std::vector<Row>().swap(w.unique_rows);
          if (w.grant_cache.has_value()) {
            w.grant_cache->ReleaseAll();
          }
        }
        workers_.clear();
        RETURN_IF_FAIL(merge_st);
        for (const Status& st : merge_statuses) {
          RETURN_IF_FAIL(st);
        }

        size_t total_out = 0;
        size_t merged_mem = 0;
        for (size_t p = 0; p < num_parts; ++p) {
          total_out += part_unique[p].size();
          merged_mem += part_bytes[p];
        }
        std::optional<QueryMemoryGrant::LocalBatchCache> out_cache;
        bool hold_resident = true;
        if (ctx != nullptr && merged_mem > 0) {
          out_cache.emplace(
              &ctx->grant,
              QueryMemoryGrant::LocalBatchCache::kDefaultRefillBytes);
          hold_resident = (budget_bytes_ == 0 || merged_mem <= budget_bytes_) &&
                          out_cache->Reserve(merged_mem);
        }
        if (hold_resident) {
          std::vector<Row> merged_rows;
          RETURN_IF_FAIL(RunAllocSafe(
              [&]() {
                ReserveGeometric(merged_rows, total_out);
                for (auto& pv : part_unique) {
                  for (Row& r : pv) {
                    merged_rows.push_back(std::move(r));
                  }
                  std::vector<Row>().swap(pv);
                }
              },
              "distinct merged output allocation failed",
              StatusCode::kMemoryLimitExceeded,
              "distinct merged output buffer is too large"));
          auto out_guard = std::move(consumer_guard_);
          consumer_guard_.reset();
          return std::make_shared<RowVectorSource>(
              std::move(merged_rows), label_ + "Output", std::move(out_guard),
              std::move(out_cache));
        }
        if (out_cache.has_value()) {
          out_cache->ReleaseAll();
          out_cache.reset();
        }
        merged_partitioner = make_merged_partitioner();
        size_t spill_iter = 0;
        for (auto& pv : part_unique) {
          for (Row& r : pv) {
            if (ctx != nullptr && (spill_iter++ & 4095U) == 0) {
              RETURN_IF_FAIL(ctx->CheckCancelled());
            }
            RETURN_IF_FAIL(merged_partitioner->AddRow(std::move(r)));
            RETURN_IF_FAIL(merged_key_status);
          }
          std::vector<Row>().swap(pv);
        }
        PartitionLeafSet leaves;
        RETURN_IF_FAIL(merged_partitioner->Finalize(&leaves));
        merged_partitioner.reset();
        consumer_guard_.reset();
        return std::make_shared<DistinctOutputSource>(
            &ctx->spill_store, std::move(leaves), input_schema_, key_cols_,
            distinct_on_exprs_, preserve_input_order_, budget_bytes_, label_,
            &ctx->grant);
      }
      if (bucket_cache.has_value()) {
        bucket_cache->ReleaseAll();
        bucket_cache.reset();
      }
    }

    WorkerState& base = workers_[active_workers[0]];
    DistinctFlatIndex merged_index = std::move(base.index);
    std::vector<Row> merged_rows = std::move(base.unique_rows);
    size_t merged_mem = base.mem_bytes;
    size_t merged_last_reported_peak = base.last_reported_peak_bytes;
    std::optional<QueryMemoryGrant::LocalBatchCache> merged_cache =
        std::move(base.grant_cache);
    base.index.Reset();
    std::vector<Row>().swap(base.unique_rows);
    base.mem_bytes = 0;

    bool overflowed = false;
    size_t merge_iter = 0;
    const size_t max_key_cols = std::numeric_limits<size_t>::max();
    for (size_t idx = 1; idx < active_workers.size(); ++idx) {
      WorkerState& w = workers_[active_workers[idx]];
      // Release this worker's grant share before reserving into merged_cache so
      // rows being moved are never double-charged.
      if (w.grant_cache.has_value()) {
        w.grant_cache->ReleaseAll();
        w.grant_cache.reset();
      }
      w.index.Reset();
      for (auto& unique_row : w.unique_rows) {
        if (ctx != nullptr && (merge_iter++ & 4095U) == 0) {
          RETURN_IF_FAIL(ctx->CheckCancelled());
        }
        Row row = std::move(unique_row);
        if (overflowed) {
          RETURN_IF_FAIL(merged_partitioner->AddRow(std::move(row)));
          RETURN_IF_FAIL(merged_key_status);
          continue;
        }
        std::optional<Row> computed_key;
        uint64_t hash = 0;
        if (!distinct_on_exprs_.empty()) {
          ASSIGN_OR_RETURN(Row, key, ExtractKey(row));
          hash = HashCanonicalRow(key);
          if (DistinctFlatContainsKey(merged_index, key, hash)) {
            continue;
          }
          computed_key.emplace(std::move(key));
        } else {
          hash = HashRowKeyDirect(row, key_cols_, max_key_cols);
          if (DistinctFlatContainsDirect(merged_index, merged_rows, row, hash,
                                         key_cols_, max_key_cols)) {
            continue;
          }
        }
        const size_t add_bytes = EstimateDistinctInsertBytes(
            merged_index, merged_rows, row,
            computed_key.has_value() ? &*computed_key : nullptr);
        if ((budget_bytes_ > 0 && (add_bytes > budget_bytes_ ||
                                   merged_mem > budget_bytes_ - add_bytes)) ||
            (merged_cache.has_value() && !merged_cache->Reserve(add_bytes))) {
          FlushBatchedPeakMemory(merged_mem, &merged_last_reported_peak);
          merged_partitioner = make_merged_partitioner();
          for (Row& mr : merged_rows) {
            if (ctx != nullptr && (merge_iter++ & 4095U) == 0) {
              RETURN_IF_FAIL(ctx->CheckCancelled());
            }
            RETURN_IF_FAIL(merged_partitioner->AddRow(std::move(mr)));
            RETURN_IF_FAIL(merged_key_status);
          }
          std::vector<Row>().swap(merged_rows);
          merged_index.Reset();
          merged_mem = 0;
          if (merged_cache.has_value()) {
            merged_cache->ReleaseAll();
            merged_cache.reset();
          }
          overflowed = true;
          RETURN_IF_FAIL(merged_partitioner->AddRow(std::move(row)));
          RETURN_IF_FAIL(merged_key_status);
          continue;
        }
        RETURN_IF_FAIL(InsertIntoDistinctFlatIndex(
            &merged_index, &merged_rows, std::move(row), hash,
            std::move(computed_key),
            merged_cache.has_value() ? &*merged_cache : nullptr, add_bytes));
        merged_mem += add_bytes;
        ObserveBatchedPeakMemory(merged_mem, &merged_last_reported_peak);
      }
      std::vector<Row>().swap(w.unique_rows);
      w.mem_bytes = 0;
    }

    if (!overflowed) {
      FlushBatchedPeakMemory(merged_mem, &merged_last_reported_peak);
      merged_index.Reset();
      workers_.clear();
      auto out_guard = std::move(consumer_guard_);
      consumer_guard_.reset();
      return std::make_shared<RowVectorSource>(
          std::move(merged_rows), label_ + "Output", std::move(out_guard),
          std::move(merged_cache));
    }
  } else {
    merged_partitioner = make_merged_partitioner();
    size_t spill_iter = 0;
    for (const size_t wi : active_workers) {
      WorkerState& w = workers_[wi];
      if (w.spilled) {
        if (w.combined_leaves.has_value()) {
          PartitionLeafSet& w_leaves = *w.combined_leaves;
          for (size_t li = 0; li < w_leaves.leaves.size(); ++li) {
            RETURN_IF_FAIL(RecursivePartitioner::ReadLeafRows(
                &ctx->spill_store, w_leaves.leaves[li], [&](Row&& r) -> Status {
                  if (ctx != nullptr && (spill_iter++ & 4095U) == 0) {
                    RETURN_IF_FAIL(ctx->CheckCancelled());
                  }
                  RETURN_IF_FAIL(merged_partitioner->AddRow(std::move(r)));
                  return merged_key_status;
                }));
            w_leaves.DropLeaf(li);
          }
          w.combined_leaves.reset();
        } else if (w.partitioner != nullptr) {
          PartitionLeafSet w_leaves;
          RETURN_IF_FAIL(w.partitioner->Finalize(&w_leaves));
          w.partitioner.reset();
          for (size_t li = 0; li < w_leaves.leaves.size(); ++li) {
            RETURN_IF_FAIL(RecursivePartitioner::ReadLeafRows(
                &ctx->spill_store, w_leaves.leaves[li], [&](Row&& r) -> Status {
                  if (ctx != nullptr && (spill_iter++ & 4095U) == 0) {
                    RETURN_IF_FAIL(ctx->CheckCancelled());
                  }
                  RETURN_IF_FAIL(merged_partitioner->AddRow(std::move(r)));
                  return merged_key_status;
                }));
            w_leaves.DropLeaf(li);
          }
        }
      } else {
        for (Row& r : w.unique_rows) {
          if (ctx != nullptr && (spill_iter++ & 4095U) == 0) {
            RETURN_IF_FAIL(ctx->CheckCancelled());
          }
          RETURN_IF_FAIL(merged_partitioner->AddRow(std::move(r)));
          RETURN_IF_FAIL(merged_key_status);
        }
        std::vector<Row>().swap(w.unique_rows);
        w.index.Reset();
        w.mem_bytes = 0;
        if (w.grant_cache.has_value()) {
          w.grant_cache->ReleaseAll();
          w.grant_cache.reset();
        }
      }
    }
  }

  PartitionLeafSet leaves;
  RETURN_IF_FAIL(merged_key_status);
  RETURN_IF_FAIL(merged_partitioner->Finalize(&leaves));
  merged_partitioner.reset();
  workers_.clear();
  consumer_guard_.reset();
  return std::make_shared<DistinctOutputSource>(
      &ctx->spill_store, std::move(leaves), input_schema_, key_cols_,
      distinct_on_exprs_, preserve_input_order_, budget_bytes_, label_,
      &ctx->grant);
}

void OocDistinctSink::DumpExplain(std::ostream& out, int indent) const {
  out << std::string(static_cast<size_t>(std::max(0, indent)), ' ')
      << "HashDistinct\n";
}

}  // namespace tinylamb
