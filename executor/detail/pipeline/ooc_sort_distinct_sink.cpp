/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include <algorithm>
#include <array>
#include <cstring>
#include <limits>
#include <new>
#include <stdexcept>
#include <string>
#include <utility>
#include <vector>

#include "common/memory_budget.hpp"
#include "executor/detail/ooc/chunk_codec.hpp"
#include "executor/detail/pipeline/ooc_sinks.hpp"
#include "executor/detail/pipeline/pipeline_ops.hpp"
#include "type/row_block_codec.hpp"

namespace tinylamb {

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

  StatusOr<bool> NextBatch(PipelineContext* /*ctx*/, DataChunk* out,
                           size_t max_rows) override {
    out->Reset();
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

class ExternalSorterOutputSource final : public PipelineSource {
 public:
  ExternalSorterOutputSource(
      std::unique_ptr<ExternalSorter> sorter, size_t payload_cols,
      size_t offset, std::optional<size_t> limit,
      std::optional<std::vector<slot_t>> output_projection = std::nullopt,
      std::optional<QueryMemoryGrant::ActiveConsumerGuard> guard = std::nullopt,
      std::string label = "SortOutput")
      : sorter_(std::move(sorter)),
        payload_cols_(payload_cols),
        offset_(offset),
        limit_(limit),
        output_projection_(std::move(output_projection)),
        guard_(std::move(guard)),
        label_(std::move(label)) {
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

  StatusOr<bool> NextBatch(PipelineContext* /*ctx*/, DataChunk* out,
                           size_t max_rows) override {
    out->Reset();
    if (max_rows == 0) {
      return false;
    }
    if (pending_cursor_ < pending_batch_.Size()) {
      while (pending_cursor_ < pending_batch_.Size() &&
             out->Size() < max_rows &&
             (!limit_.has_value() || emitted_ < *limit_)) {
        out->Append(pending_batch_.RowAt(pending_cursor_++));
        ++emitted_;
      }
      if (pending_cursor_ >= pending_batch_.Size()) {
        pending_batch_.Reset();
        pending_cursor_ = 0;
      }
      if (out->Size() >= max_rows ||
          (limit_.has_value() && emitted_ >= *limit_)) {
        return true;
      }
    }
    if (!sorter_ || (limit_.has_value() && emitted_ >= *limit_)) {
      return !out->Empty();
    }
    Row row;
    while (out->Size() < max_rows) {
      if (limit_.has_value() && emitted_ >= *limit_) {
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
      if (!sorter_ || (limit_.has_value() && emitted_ >= *limit_)) {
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
};

class KWayExternalSorterOutputSource final : public PipelineSource {
 public:
  KWayExternalSorterOutputSource(
      std::vector<std::unique_ptr<ExternalSorter>> sorters,
      std::vector<OocSortKey> keys, size_t payload_cols, size_t offset,
      std::optional<size_t> limit,
      std::optional<std::vector<slot_t>> output_projection = std::nullopt,
      std::optional<QueryMemoryGrant::ActiveConsumerGuard> guard = std::nullopt,
      std::string label = "SortOutput")
      : keys_(std::move(keys)),
        payload_cols_(payload_cols),
        offset_(offset),
        limit_(limit),
        output_projection_(std::move(output_projection)),
        guard_(std::move(guard)),
        label_(std::move(label)) {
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

  StatusOr<bool> NextBatch(PipelineContext* /*ctx*/, DataChunk* out,
                           size_t max_rows) override {
    out->Reset();
    if (max_rows == 0) {
      return false;
    }
    if (pending_cursor_ < pending_batch_.Size()) {
      while (pending_cursor_ < pending_batch_.Size() &&
             out->Size() < max_rows &&
             (!limit_.has_value() || emitted_ < *limit_)) {
        out->Append(pending_batch_.RowAt(pending_cursor_++));
        ++emitted_;
      }
      if (pending_cursor_ >= pending_batch_.Size()) {
        pending_batch_.Reset();
        pending_cursor_ = 0;
      }
      if (out->Size() >= max_rows ||
          (limit_.has_value() && emitted_ >= *limit_)) {
        return true;
      }
    }
    if (streams_.empty() || (limit_.has_value() && emitted_ >= *limit_)) {
      streams_.clear();
      return !out->Empty();
    }
    while (out->Size() < max_rows) {
      if (limit_.has_value() && emitted_ >= *limit_) {
        break;
      }
      size_t best = streams_.size();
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
        if (st.has_row &&
            (best == streams_.size() ||
             CompareRows(st.current, streams_[best].current) < 0)) {
          best = i;
        }
      }
      if (best == streams_.size()) {
        streams_.clear();
        break;
      }
      Row row = std::move(streams_[best].current);
      streams_[best].has_row = false;
      if (skipped_ < offset_) {
        ++skipped_;
        continue;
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
      if (streams_.empty() || (limit_.has_value() && emitted_ >= *limit_)) {
        streams_.clear();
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
    for (size_t i = 0; i < key_orders_.size(); ++i) {
      const size_t col_idx = keys_[i].column_index;
      const bool lhs_ok = col_idx < lhs.Count();
      const bool rhs_ok = col_idx < rhs.Count();
      const bool lhs_null = !lhs_ok || lhs[col_idx].IsNull();
      const bool rhs_null = !rhs_ok || rhs[col_idx].IsNull();
      if (lhs_null || rhs_null) {
        if (lhs_null == rhs_null) {
          continue;
        }
        const bool nulls_first = key_orders_[i].NullsFirst();
        return nulls_first ? (lhs_null ? -1 : 1) : (lhs_null ? 1 : -1);
      }
      int cmp = 0;
      if (keys_[i].ignore_collation_tags &&
          lhs[col_idx].type == ValueType::kVarChar &&
          rhs[col_idx].type == ValueType::kVarChar &&
          !lhs[col_idx].IsInterval() && !rhs[col_idx].IsInterval()) {
        const int raw = lhs[col_idx].value.varchar_value.compare(
            rhs[col_idx].value.varchar_value);
        cmp = key_orders_[i].Ascending() ? raw : -raw;
      } else {
        cmp = key_orders_[i].Compare(lhs[col_idx], rhs[col_idx]);
      }
      if (cmp != 0) {
        return cmp;
      }
    }
    return 0;
  }

  std::vector<StreamState> streams_;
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
};

uint64_t HashCanonicalRow(const Row& canonical_row) {
  return std::hash<Row>{}(canonical_row);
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
      const PartitionLeaf& leaf = leaves_.leaves[li];
      auto sk_or = BuildSkewSorter(leaf, open_budget);
      if (!sk_or.HasValue()) {
        return fail_open(sk_or.GetStatus());
      }
      SkewSorterState sk = sk_or.MoveValue();
      if (sk.sorter != nullptr) {
        Row row;
        Row prev_key;
        bool have_prev = false;
        while (true) {
          auto has_or = sk.sorter->NextRow(&row);
          if (!has_or.HasValue()) {
            return fail_open(has_or.GetStatus());
          }
          if (!has_or.Value()) {
            break;
          }
          if (Status st = CheckOrderSequence(row); !st.ok()) {
            return fail_open(std::move(st));
          }
          auto key_or = ExtractTrailingKey(row, sk.key_base, sk.key_count);
          if (!key_or.HasValue()) {
            return fail_open(key_or.GetStatus());
          }
          Row key = key_or.MoveValue();
          if (!have_prev ||
              !relational_detail::GroupKeyEqual{}(prev_key, key)) {
            prev_key = std::move(key);
            have_prev = true;
            row.values_.resize(payload_width_ + 1);
            if (Status st = order_sorter->AddRow(std::move(row)); !st.ok()) {
              return fail_open(std::move(st));
            }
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

  StatusOr<bool> NextBatch(PipelineContext* /*ctx*/, DataChunk* out,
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
      while (out->Size() < max_rows) {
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
      if (skew_sorter_.sorter != nullptr) {
        Row row;
        while (out->Size() < max_rows) {
          ASSIGN_OR_RETURN(bool, has, skew_sorter_.sorter->NextRow(&row));
          if (!has) {
            skew_sorter_ = {};
            leaves_.DropLeaf(leaf_idx_ - 1);
            break;
          }
          ASSIGN_OR_RETURN(Row, key,
                           ExtractTrailingKey(row, skew_sorter_.key_base,
                                              skew_sorter_.key_count));
          if (!have_prev_key_ ||
              !relational_detail::GroupKeyEqual{}(prev_key_, key)) {
            prev_key_ = std::move(key);
            have_prev_key_ = true;
            row.values_.resize(skew_sorter_.payload_width);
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
      // Dedup EVERY spilled leaf through ExternalSorter, which streams under
      // this source's query grant and removes consecutive equal keys during
      // emission, so no leaf-sized resident containers are needed here.
      ASSIGN_OR_RETURN(SkewSorterState, sk, BuildSkewSorter(leaf));
      ++leaf_idx_;
      if (sk.sorter == nullptr) {
        leaves_.DropLeaf(leaf_idx_ - 1);
        continue;
      }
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

  struct SkewSorterState {
    std::unique_ptr<ExternalSorter> sorter;
    size_t payload_width{0};
    size_t key_base{0};
    size_t key_count{0};
  };

  [[nodiscard]] static StatusOr<Row> ExtractTrailingKey(const Row& row,
                                                        size_t key_base,
                                                        size_t key_count) {
    if (row.Count() < key_base || row.Count() - key_base != key_count) {
      return StatusError(StatusCode::kCorrupt,
                         "distinct spill row key width mismatch");
    }
    Row key;
    key.values_.assign(
        row.values_.begin() + static_cast<ptrdiff_t>(key_base),
        row.values_.begin() + static_cast<ptrdiff_t>(key_base + key_count));
    return key;
  }

  StatusOr<SkewSorterState> BuildSkewSorter(
      const PartitionLeaf& leaf,
      std::optional<size_t> budget_override = std::nullopt) {
    const size_t sorter_budget = budget_override.value_or(budget_bytes_);
    const size_t max_slot = std::numeric_limits<slot_t>::max();
    if (has_seq_suffix_ && payload_width_ > max_slot) {
      return StatusError(StatusCode::kInvalidArgument,
                         "distinct spill key column index out of range");
    }
    // Always append canonicalized distinct keys (CanonicalDistinctValue:
    // CI-folded strings, canonical NaN, +0.0) as trailing columns and sort on
    // those columns. Sorting directly on raw payload columns with
    // ignore_collation_tags=true would separate CI peers (e.g. 'A', 'B', 'a')
    // and break consecutive deduplication while leaving raw payload intact.
    SkewSorterState state;
    bool initialized = false;
    RETURN_IF_FAIL(RecursivePartitioner::ReadLeafRows(
        store_, leaf, [&](Row&& r) -> Status {
          if (has_seq_suffix_) {
            RETURN_IF_FAIL(CheckOrderSequence(r));
          }
          ASSIGN_OR_RETURN(Row, k, ExtractKey(r));
          if (!initialized) {
            const size_t raw_width =
                (has_seq_suffix_ || !distinct_on_exprs_.empty())
                    ? payload_width_
                    : r.Count();
            const size_t key_base = raw_width + (has_seq_suffix_ ? 1U : 0U);
            const size_t key_count = k.Count();
            if (key_count != 0 &&
                (key_base > max_slot || key_count - 1 > max_slot - key_base)) {
              return StatusError(
                  StatusCode::kInvalidArgument,
                  "distinct spill key column index out of range");
            }
            std::vector<OocSortKey> keys;
            keys.reserve(key_count + (has_seq_suffix_ ? 1U : 0U));
            for (size_t i = 0; i < key_count; ++i) {
              keys.push_back(
                  OocSortKey{.column_index = static_cast<slot_t>(key_base + i),
                             .ignore_collation_tags = true});
            }
            if (has_seq_suffix_) {
              keys.push_back(OocSortKey{
                  .column_index = static_cast<slot_t>(payload_width_)});
            }
            ExternalSorter::Options opts;
            opts.spill_store = store_;
            opts.memory_budget_bytes = sorter_budget;
            opts.grant = grant_;
            opts.keys = std::move(keys);
            state.sorter = std::make_unique<ExternalSorter>(std::move(opts));
            state.payload_width = raw_width;
            state.key_base = key_base;
            state.key_count = key_count;
            initialized = true;
          } else {
            if (!has_seq_suffix_ && distinct_on_exprs_.empty() &&
                r.Count() != state.payload_width) {
              return StatusError(StatusCode::kCorrupt,
                                 "inconsistent distinct spill row width");
            }
            if (k.Count() != state.key_count) {
              return StatusError(StatusCode::kCorrupt,
                                 "inconsistent distinct spill key width");
            }
          }
          r.values_.resize(state.key_base);
          r.values_.reserve(state.key_base + state.key_count);
          for (Value& kv : k.values_) {
            r.values_.push_back(std::move(kv));
          }
          return state.sorter->AddRow(std::move(r));
        }));
    if (state.sorter != nullptr) {
      RETURN_IF_FAIL(state.sorter->Finish());
    }
    return state;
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
  SkewSorterState skew_sorter_;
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
                         std::string label)
    : keys_(std::move(keys)),
      input_schema_(std::move(input_schema)),
      limit_(limit),
      offset_(offset),
      label_(std::move(label)),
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
  finalized_ = false;
  next_seq_.store(0, std::memory_order_relaxed);
  worker_count_ = std::max<size_t>(1, worker_count);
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

  std::optional<size_t> effective_limit = limit_;
  if (effective_limit.has_value()) {
    const size_t lim = *effective_limit;
    if (offset_ > std::numeric_limits<size_t>::max() - lim) {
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
  return columnar_memory_.has_value() ? FallBackToRowSort(ctx)
                                      : Status::kSuccess;
}

Status OocSortSink::Consume(PipelineContext* ctx, size_t worker_id,
                            const DataChunk& input) {
  if (input.Empty()) {
    return Status::kSuccess;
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
    PipelineContext* /*ctx*/) {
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
  std::vector<std::unique_ptr<ExternalSorter>> active_sorters;
  std::vector<OocSortKey> merge_keys;
  bool have_payload_cols = false;
  size_t total_input_rows = 0;
  bool any_spilled = false;
  size_t resolved_payload_cols = payload_cols_;
  for (WorkerState& w : workers_) {
    total_input_rows += w.input_rows;
    if (w.sorter == nullptr) {
      continue;
    }
    if (!have_payload_cols) {
      resolved_payload_cols = w.payload_cols;
      merge_keys = w.sorter_keys;
      have_payload_cols = true;
    } else if (w.payload_cols != resolved_payload_cols) {
      return StatusError(StatusCode::kInvalidArgument,
                         "sort input column count changed between workers");
    }
    if (!w.finished) {
      RETURN_IF_FAIL(w.sorter->Finish());
      w.finished = true;
    }
    if (w.sorter->Spilled()) {
      any_spilled = true;
    }
  }
  payload_cols_ = resolved_payload_cols;
  input_rows_ = total_input_rows;
  spilled_ = any_spilled;
  active_sorters.reserve(workers_.size());
  for (WorkerState& w : workers_) {
    if (w.sorter != nullptr) {
      active_sorters.push_back(std::move(w.sorter));
    }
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
  output_rows_ =
      limit_.has_value() ? std::min(after_offset, *limit_) : after_offset;
  if (active_sorters.size() <= 1) {
    std::unique_ptr<ExternalSorter> single =
        active_sorters.empty() ? nullptr : std::move(active_sorters[0]);
    std::shared_ptr<PipelineSource> src =
        std::make_shared<ExternalSorterOutputSource>(
            std::move(single), payload_cols_, offset_, limit_,
            output_projection_, std::move(consumer_guard_), label_ + "Output");
    consumer_guard_.reset();
    return src;
  }
  std::shared_ptr<PipelineSource> src =
      std::make_shared<KWayExternalSorterOutputSource>(
          std::move(active_sorters), std::move(merge_keys), payload_cols_,
          offset_, limit_, output_projection_, std::move(consumer_guard_),
          label_ + "Output");
  consumer_guard_.reset();
  return src;
}

std::string OocSortSink::Describe() const {
  return limit_.has_value()
             ? (label_ + "(limit=" + std::to_string(*limit_) + ")")
             : label_;
}

void OocSortSink::Explain(std::ostream& out, int indent) const {
  const std::string pad(static_cast<size_t>(std::max(0, indent)), ' ');
  if (limit_.has_value()) {
    out << pad << "TopN (limit=" << *limit_ << ", offset=" << offset_ << ")\n";
  } else {
    out << pad << "ParallelSort (" << label_ << ")\n";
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
    w.unique_rows.clear();
    w.index_map.clear();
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
    w.next_seq = 0;
    w.spilled = false;
    w.mem_bytes = 0;
    w.partition_key_status = Status::kSuccess;
    w.grant_cache.emplace(&ctx->grant, refill);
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
    RETURN_IF_FAIL(SpillRow(*candidate, w->unique_rows[i], i));
  }
  RETURN_IF_FAIL(w->partition_key_status);
  w->partitioner = std::move(candidate);
  w->next_seq = std::max<uint64_t>(w->next_seq, w->unique_rows.size());
  std::vector<Row>().swap(w->unique_rows);
  w->index_map.clear();
  w->mem_bytes = 0;
  if (w->grant_cache.has_value()) {
    w->grant_cache->ReleaseAll();
  }
  w->spilled = true;
  return Status::kSuccess;
}

Status OocDistinctSink::Consume(PipelineContext* ctx, size_t worker_id,
                                const DataChunk& input) {
  if (worker_id >= workers_.size()) {
    return StatusError(StatusCode::kInvalidArgument,
                       "distinct worker_id out of range");
  }
  WorkerState& w = workers_[worker_id];
  const bool always_spill = ProcessMemoryBudget::Global().AlwaysSpillEnabled();
  if (!w.spilled && always_spill) {
    RETURN_IF_FAIL(TransitionWorkerToSpill(ctx, &w));
  }
  for (size_t r = 0; r < input.Size(); ++r) {
    Row row = input.RowAt(r);
    if (w.spilled) {
      RETURN_IF_FAIL(SpillRow(*w.partitioner, std::move(row), w.next_seq));
      w.next_seq += static_cast<uint64_t>(preserve_input_order_);
      continue;
    }
    ASSIGN_OR_RETURN(Row, key, ExtractKey(row));
    if (w.index_map.contains(key)) {
      continue;
    }
    const size_t row_bytes = EstimateRowMemoryBytes(row);
    const size_t add_bytes = row_bytes + EstimateRowMemoryBytes(key) + 64;
    if ((w.budget_bytes > 0 && w.mem_bytes + add_bytes > w.budget_bytes) ||
        (w.grant_cache.has_value() && !w.grant_cache->Reserve(add_bytes))) {
      RETURN_IF_FAIL(TransitionWorkerToSpill(ctx, &w));
      RETURN_IF_FAIL(SpillRow(*w.partitioner, std::move(row), w.next_seq));
      w.next_seq += static_cast<uint64_t>(preserve_input_order_);
      continue;
    }
    const size_t new_index = w.unique_rows.size();
    try {
      w.unique_rows.push_back(std::move(row));
      try {
        w.index_map.emplace(std::move(key), new_index);
      } catch (...) {
        w.unique_rows.pop_back();
        throw;
      }
    } catch (const std::bad_alloc&) {
      if (w.grant_cache.has_value()) {
        w.grant_cache->Release(add_bytes);
      }
      return StatusError(StatusCode::kMemoryLimitExceeded,
                         "distinct in-memory allocation failed");
    } catch (const std::length_error&) {
      if (w.grant_cache.has_value()) {
        w.grant_cache->Release(add_bytes);
      }
      return StatusError(StatusCode::kMemoryLimitExceeded,
                         "distinct in-memory buffer is too large");
    }
    ++w.next_seq;
    w.mem_bytes += add_bytes;
    ProcessMemoryBudget::Global().RecordOperatorPeakBytes(w.mem_bytes);
  }
  return Status::kSuccess;
}

StatusOr<std::shared_ptr<PipelineSource>> OocDistinctSink::Finalize(
    PipelineContext* ctx) {
  std::vector<size_t> active_workers;
  bool any_spilled = false;
  for (size_t i = 0; i < workers_.size(); ++i) {
    RETURN_IF_FAIL(workers_[i].partition_key_status);
    if (workers_[i].spilled || !workers_[i].unique_rows.empty()) {
      active_workers.push_back(i);
      any_spilled |= workers_[i].spilled;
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
      only.unique_rows.clear();
      only.index_map.clear();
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
    RETURN_IF_FAIL(only.partition_key_status);
    if (!only.finalized_leaves.has_value()) {
      PartitionLeafSet leaves;
      RETURN_IF_FAIL(only.partitioner->Finalize(&leaves));
      only.finalized_leaves = std::move(leaves);
      only.partitioner.reset();
    }
    PartitionLeafSet leaves = std::move(*only.finalized_leaves);
    only.finalized_leaves.reset();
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
    WorkerState& base = workers_[active_workers[0]];
    relational_detail::GroupKeyMap merged_map = std::move(base.index_map);
    std::vector<Row> merged_rows = std::move(base.unique_rows);
    size_t merged_mem = base.mem_bytes;
    std::optional<QueryMemoryGrant::LocalBatchCache> merged_cache =
        std::move(base.grant_cache);
    base.index_map.clear();
    base.unique_rows.clear();
    base.mem_bytes = 0;

    auto restore_in_memory = [&](WorkerState* cur_w, size_t consumed_prefix) {
      base.index_map = std::move(merged_map);
      base.unique_rows = std::move(merged_rows);
      base.mem_bytes = merged_mem;
      base.grant_cache = std::move(merged_cache);
      if (cur_w != nullptr && consumed_prefix > 0) {
        if (consumed_prefix >= cur_w->unique_rows.size()) {
          std::vector<Row>().swap(cur_w->unique_rows);
        } else {
          cur_w->unique_rows.erase(cur_w->unique_rows.begin(),
                                   cur_w->unique_rows.begin() +
                                       static_cast<ptrdiff_t>(consumed_prefix));
        }
      }
    };

    bool overflowed = false;
    size_t overflow_worker_idx = active_workers.size();
    size_t overflow_row_idx = 0;
    for (size_t idx = 1; idx < active_workers.size() && !overflowed; ++idx) {
      WorkerState& w = workers_[active_workers[idx]];
      // Release this worker's grant share before reserving into merged_cache so
      // rows being moved are never double-charged.
      if (w.grant_cache.has_value()) {
        w.grant_cache->ReleaseAll();
        w.grant_cache.reset();
      }
      w.index_map.clear();
      for (size_t ri = 0; ri < w.unique_rows.size(); ++ri) {
        StatusOr<Row> key_or = ExtractKey(w.unique_rows[ri]);
        if (!key_or.HasValue()) {
          restore_in_memory(&w, ri);
          return key_or.GetStatus();
        }
        Row key = std::move(key_or.Value());
        if (merged_map.contains(key)) {
          continue;
        }
        const size_t add_bytes = EstimateRowMemoryBytes(w.unique_rows[ri]) +
                                 EstimateRowMemoryBytes(key) + 64;
        if ((budget_bytes_ > 0 && merged_mem + add_bytes > budget_bytes_) ||
            (merged_cache.has_value() && !merged_cache->Reserve(add_bytes))) {
          overflowed = true;
          overflow_worker_idx = idx;
          overflow_row_idx = ri;
          break;
        }
        const size_t new_index = merged_rows.size();
        merged_rows.push_back(std::move(w.unique_rows[ri]));
        merged_map.emplace(std::move(key), new_index);
        merged_mem += add_bytes;
        ProcessMemoryBudget::Global().RecordOperatorPeakBytes(merged_mem);
      }
      if (!overflowed) {
        std::vector<Row>().swap(w.unique_rows);
        w.mem_bytes = 0;
      }
    }

    if (!overflowed) {
      merged_map.clear();
      workers_.clear();
      auto out_guard = std::move(consumer_guard_);
      consumer_guard_.reset();
      return std::make_shared<RowVectorSource>(
          std::move(merged_rows), label_ + "Output", std::move(out_guard),
          std::move(merged_cache));
    }

    if (merged_cache.has_value()) {
      merged_cache->ReleaseAll();
    }
    merged_partitioner = make_merged_partitioner();
    auto fail_overflow = [&](Status st) -> Status {
      merged_partitioner.reset();
      restore_in_memory(&workers_[active_workers[overflow_worker_idx]],
                        overflow_row_idx);
      return st;
    };
    uint64_t merged_seq = 0;
    for (const Row& mr : merged_rows) {
      Row copy = mr;
      if (const Status st =
              SpillRow(*merged_partitioner, std::move(copy), merged_seq);
          !st.ok()) {
        return fail_overflow(st);
      }
      merged_seq += static_cast<uint64_t>(preserve_input_order_);
      if (!merged_key_status.ok()) {
        return fail_overflow(merged_key_status);
      }
    }
    for (size_t idx = overflow_worker_idx; idx < active_workers.size(); ++idx) {
      WorkerState& w = workers_[active_workers[idx]];
      const size_t start_ri =
          (idx == overflow_worker_idx) ? overflow_row_idx : 0;
      for (size_t ri = start_ri; ri < w.unique_rows.size(); ++ri) {
        Row copy = w.unique_rows[ri];
        if (const Status st =
                SpillRow(*merged_partitioner, std::move(copy), merged_seq);
            !st.ok()) {
          return fail_overflow(st);
        }
        merged_seq += static_cast<uint64_t>(preserve_input_order_);
        if (!merged_key_status.ok()) {
          return fail_overflow(merged_key_status);
        }
      }
    }
    PartitionLeafSet leaves;
    if (!merged_key_status.ok()) {
      return fail_overflow(merged_key_status);
    }
    if (const Status st = merged_partitioner->Finalize(&leaves); !st.ok()) {
      return fail_overflow(st);
    }
    merged_partitioner.reset();
    workers_.clear();
    consumer_guard_.reset();
    return std::make_shared<DistinctOutputSource>(
        &ctx->spill_store, std::move(leaves), input_schema_, key_cols_,
        distinct_on_exprs_, preserve_input_order_, budget_bytes_, label_,
        &ctx->grant);
  } else {
    merged_partitioner = make_merged_partitioner();
    for (const size_t wi : active_workers) {
      WorkerState& w = workers_[wi];
      if (w.spilled) {
        if (!w.finalized_leaves.has_value()) {
          PartitionLeafSet w_leaves;
          RETURN_IF_FAIL(w.partitioner->Finalize(&w_leaves));
          w.finalized_leaves = std::move(w_leaves);
          w.partitioner.reset();
        }
        for (const PartitionLeaf& leaf : w.finalized_leaves->leaves) {
          RETURN_IF_FAIL(RecursivePartitioner::ReadLeafRows(
              &ctx->spill_store, leaf, [&](Row&& r) -> Status {
                RETURN_IF_FAIL(merged_partitioner->AddRow(std::move(r)));
                return merged_key_status;
              }));
        }
      } else {
        uint64_t seq = 0;
        for (const Row& r : w.unique_rows) {
          Row copy = r;
          RETURN_IF_FAIL(SpillRow(*merged_partitioner, std::move(copy), seq));
          seq += static_cast<uint64_t>(preserve_input_order_);
          RETURN_IF_FAIL(merged_key_status);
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
