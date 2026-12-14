/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "executor/incremental_sort.hpp"

#include <algorithm>
#include <cassert>
#include <cstddef>
#include <functional>
#include <iostream>
#include <iterator>
#include <optional>
#include <utility>
#include <vector>

#include "common/constants.hpp"
#include "executor/data_chunk.hpp"
#include "executor/executor_base.hpp"
#include "executor/pdqsort.hpp"
#include "executor/query_memory.hpp"
#include "executor/sort.hpp"
#include "expression/column_value.hpp"
#include "expression/expression.hpp"
#include "page/row_position.hpp"
#include "transaction/transaction.hpp"
#include "type/collation.hpp"
#include "type/row.hpp"
#include "type/schema.hpp"
#include "type/type.hpp"
#include "type/value.hpp"

namespace tinylamb {

namespace {
// A bounded view of one peer group. The sort owns this view while consuming
// the group, and one lookahead row is returned to the outer streaming cursor.
class PrefixRun final : public ExecutorBase {
 public:
  PrefixRun(std::function<StatusOr<bool>(Row*, RowPosition*)> pull_row,
            Row first, RowPosition position,
            std::vector<std::pair<Row, RowPosition>> buffered,
            std::function<StatusOr<bool>(const Row&, const Row&)> peers,
            std::function<void(Row, RowPosition)> next_group,
            std::function<void()> exhausted)
      : pull_row_(std::move(pull_row)),
        first_(std::move(first)),
        position_(position),
        buffered_(std::move(buffered)),
        peers_(std::move(peers)),
        next_group_(std::move(next_group)),
        exhausted_(std::move(exhausted)) {}
  size_t NextBatch(DataChunk* destination, size_t max_rows) override {
    destination->Reset();
    size_t poll_counter = 0;
    while (!done_ && destination->Size() < max_rows) {
      if ((poll_counter++ & 1023U) == 0) {
        if (const Status st = Transaction::CheckThreadStatementTimeout();
            st != Status::kSuccess) {
          done_ = true;
          FailWith(st);
          return 0;
        }
      }
      if (first_pending_) {
        first_pending_ = false;
        destination->Append(first_, position_);
        continue;
      }
      if (buffered_idx_ < buffered_.size()) {
        auto& entry = buffered_[buffered_idx_++];
        destination->Append(std::move(entry.first), entry.second);
        continue;
      }
      Row candidate;
      RowPosition candidate_position;
      const StatusOr<bool> pulled = pull_row_(&candidate, &candidate_position);
      if (!pulled.HasValue()) {
        done_ = true;
        FailWith(pulled.GetStatus());
        return 0;
      }
      if (!pulled.Value()) {
        done_ = true;
        exhausted_();
        break;
      }
      auto equal = peers_(first_, candidate);
      if (!equal.HasValue()) {
        done_ = true;
        FailWith(equal.GetStatus());
        return 0;
      }
      if (!equal.Value()) {
        done_ = true;
        next_group_(std::move(candidate), candidate_position);
        break;
      }
      destination->Append(std::move(candidate), candidate_position);
    }
    return destination->Size();
  }
  void Dump(std::ostream& out, int /*indent*/) const override {
    out << "PrefixRun";
  }

 private:
  std::function<StatusOr<bool>(Row*, RowPosition*)> pull_row_;
  Row first_;
  RowPosition position_;
  std::vector<std::pair<Row, RowPosition>> buffered_;
  size_t buffered_idx_{0};
  std::function<StatusOr<bool>(const Row&, const Row&)> peers_;
  std::function<void(Row, RowPosition)> next_group_;
  std::function<void()> exhausted_;
  bool first_pending_{true};
  bool done_{false};
};
}  // namespace

IncrementalSortExecutor::IncrementalSortExecutor(
    Executor source, Schema schema, std::vector<SortExecutor::Key> prefix_keys,
    std::vector<SortExecutor::Key> suffix_keys)
    : source_(std::move(source)),
      schema_(std::move(schema)),
      prefix_keys_(std::move(prefix_keys)),
      suffix_keys_(std::move(suffix_keys)),
      suffix_orders_(std::make_shared<std::vector<SortKeyOrder>>()) {
  for (const auto& key : prefix_keys_) {
    prefix_orders_.push_back(MakeSortKeyOrder(key));
  }
  for (const auto& key : suffix_keys_) {
    suffix_orders_->push_back(MakeSortKeyOrder(key));
  }
  singleton_passthrough_ =
      !suffix_keys_.empty() &&
      std::ranges::all_of(suffix_keys_, [&](const auto& key) {
        return key.expression &&
               key.expression->Type() == TypeTag::kColumnValue &&
               schema_.Offset(
                   key.expression->AsColumnValue().GetColumnName()) >= 0;
      });
}

Status IncrementalSortExecutor::ObserveSingleton(const Row& row) {
  // The singleton shortcut is only enabled for direct suffix columns.
  for (size_t i = 0; i < suffix_keys_.size(); ++i) {
    const int col = schema_.Offset(
        suffix_keys_[i].expression->AsColumnValue().GetColumnName());
    RETURN_IF_FAIL((*suffix_orders_)[i].Observe(row[static_cast<size_t>(col)]));
  }
  return Status::kSuccess;
}

Status IncrementalSortExecutor::ObserveSuffixRow(const Row& row) {
  for (size_t i = 0; i < suffix_keys_.size(); ++i) {
    ASSIGN_OR_RETURN(Value, v,
                     suffix_keys_[i].expression->TryEvaluate(row, schema_));
    RETURN_IF_FAIL((*suffix_orders_)[i].Observe(v));
  }
  return Status::kSuccess;
}

Status IncrementalSortExecutor::PullSourceRow(Row* dst, RowPosition* rp,
                                              bool* got_row) {
  if (source_offset_ >= source_chunk_.Size()) {
    source_offset_ = 0;
    if (!source_ || source_->NextBatch(&source_chunk_, 1) == 0) {
      *got_row = false;
      if (source_ != nullptr && source_->GetStatus() != Status::kSuccess) {
        return source_->GetStatus();
      }
      return Status::kSuccess;
    }
  }
  *dst = source_chunk_.RowAt(source_offset_);
  *rp = source_chunk_.PositionAt(source_offset_);
  ++source_offset_;
  *got_row = true;
  return Status::kSuccess;
}

Status IncrementalSortExecutor::PullGroupSortRow(Row* dst, RowPosition* rp,
                                                 bool* got_row) {
  if (group_sort_offset_ >= group_sort_chunk_.Size()) {
    group_sort_offset_ = 0;
    if (!group_sort_ ||
        group_sort_->NextBatch(&group_sort_chunk_, kDefaultVectorSize) == 0) {
      *got_row = false;
      if (group_sort_ != nullptr &&
          group_sort_->GetStatus() != Status::kSuccess) {
        return group_sort_->GetStatus();
      }
      return Status::kSuccess;
    }
  }
  *dst = group_sort_chunk_.RowAt(group_sort_offset_);
  if (rp != nullptr) {
    *rp = group_sort_chunk_.PositionAt(group_sort_offset_);
  }
  ++group_sort_offset_;
  *got_row = true;
  return Status::kSuccess;
}

bool IncrementalSortExecutor::ArePrefixEqual(const Row& a, const Row& b) {
  // Evaluate every key: an error in a later key must not be hidden by an
  // earlier unequal key short-circuiting the comparison (the AST is the
  // semantic reference and evaluates all keys).
  bool equal = true;
  for (size_t i = 0; i < prefix_keys_.size(); ++i) {
    const auto& key = prefix_keys_[i];
    StatusOr<Value> va_or = key.expression->TryEvaluate(a, schema_);
    StatusOr<Value> vb_or = key.expression->TryEvaluate(b, schema_);
    if (!va_or.HasValue() || !vb_or.HasValue()) {
      if (sort_error_ == Status::kSuccess) {
        sort_error_ = va_or.HasValue() ? vb_or.GetStatus() : va_or.GetStatus();
      }
      // Record the first error but keep evaluating the remaining keys: an
      // error in a later key must not be hidden by an earlier key's failure,
      // matching the AST's all-keys evaluation contract. unequal stays set so
      // an errored key can never make the two rows look equal.
      equal = false;
      continue;
    }
    if (sort_error_.ok()) {
      sort_error_ = prefix_orders_[i].Observe(va_or.Value());
    }
    if (sort_error_.ok()) {
      sort_error_ = prefix_orders_[i].Observe(vb_or.Value());
    }
    if (prefix_orders_[i].Compare(va_or.Value(), vb_or.Value()) != 0) {
      equal = false;
    }
  }
  return equal;
}

bool IncrementalSortExecutor::NextStreaming(Row* dst, RowPosition* rp) {
  if (GetStatus() != Status::kSuccess) {
    return false;
  }
  if (sort_error_ != Status::kSuccess) {
    return FailWith(sort_error_);
  }
  size_t streaming_polls = 0;
  for (;;) {
    if ((streaming_polls++ & 1023U) == 0) {
      if (const Status st = Transaction::CheckThreadStatementTimeout();
          st != Status::kSuccess) {
        return FailWith(st);
      }
    }
    if (group_sort_) {
      bool got_group_row = false;
      const Status gs = PullGroupSortRow(dst, rp, &got_group_row);
      if (!gs.ok()) {
        return FailWith(gs);
      }
      if (got_group_row) {
        return true;
      }
      group_sort_.reset();
    }
    if (!has_pending_) {
      if (input_exhausted_ || !source_) {
        return false;
      }
      bool got_source_row = false;
      const Status st =
          PullSourceRow(&pending_row_, &pending_position_, &got_source_row);
      if (!st.ok()) {
        input_exhausted_ = true;
        return FailWith(st);
      }
      if (!got_source_row) {
        input_exhausted_ = true;
        return false;
      }
    }
    has_pending_ = false;
    std::vector<std::pair<Row, RowPosition>> buffered;
    QueryMemoryCharge skip_charge;
    // Lean proof:
    //   lean/TinylambOpt/ResearchProofs/EngineDecisions/Goal_Exec_RunOffset.lean
    //     (RunOffset.Goal)
    // When a downstream OFFSET covers an entire prefix-peer run, skip sorting
    // that run completely and subtract its row count from `remaining_skip_`.
    if (remaining_skip_ > 0) {
      Row first = std::move(pending_row_);
      const RowPosition first_position = pending_position_;
      if (skip_charge.TryAdd(EstimateRowBytesFast(first) +
                             sizeof(RowPosition))) {
        bool run_ended = false;
        while (1 + buffered.size() <= remaining_skip_) {
          if ((++streaming_polls & 1023U) == 0) {
            if (const Status st = Transaction::CheckThreadStatementTimeout();
                st != Status::kSuccess) {
              return FailWith(st);
            }
          }
          Row candidate;
          RowPosition candidate_position;
          bool got_candidate = false;
          const Status st =
              PullSourceRow(&candidate, &candidate_position, &got_candidate);
          if (!st.ok()) {
            input_exhausted_ = true;
            return FailWith(st);
          }
          if (!got_candidate) {
            input_exhausted_ = true;
            run_ended = true;
            break;
          }
          const bool equal = ArePrefixEqual(first, candidate);
          if (sort_error_ != Status::kSuccess) {
            return FailWith(sort_error_);
          }
          if (!equal) {
            pending_row_ = std::move(candidate);
            pending_position_ = candidate_position;
            has_pending_ = true;
            run_ended = true;
            break;
          }
          if (!skip_charge.TryAdd(EstimateRowBytesFast(candidate) +
                                  sizeof(RowPosition))) {
            buffered.emplace_back(std::move(candidate), candidate_position);
            break;
          }
          buffered.emplace_back(std::move(candidate), candidate_position);
        }
        if (run_ended) {
          if (const Status obs = ObserveSuffixRow(first); !obs.ok()) {
            return FailWith(obs);
          }
          for (const auto& entry : buffered) {
            if (const Status obs = ObserveSuffixRow(entry.first); !obs.ok()) {
              return FailWith(obs);
            }
          }
          remaining_skip_ -= (1 + buffered.size());
          ++skipped_runs_;
          continue;
        }
      }
      pending_row_ = std::move(first);
      pending_position_ = first_position;
      skip_charge.ReleaseAll();
    }
    if (remaining_skip_ == 0 && buffered.empty() && singleton_passthrough_ &&
        pending_row_.Count() == schema_.ColumnCount()) {
      Row first = std::move(pending_row_);
      const RowPosition first_position = pending_position_;
      Row candidate;
      RowPosition candidate_position;
      bool got_candidate = false;
      const Status st =
          PullSourceRow(&candidate, &candidate_position, &got_candidate);
      if (!st.ok()) {
        input_exhausted_ = true;
        return FailWith(st);
      }
      if (!got_candidate) {
        input_exhausted_ = true;
        if (const Status obs = ObserveSingleton(first); !obs.ok()) {
          return FailWith(obs);
        }
        *dst = std::move(first);
        if (rp != nullptr) {
          *rp = first_position;
        }
        ++singleton_runs_;
        return true;
      }
      const bool equal = ArePrefixEqual(first, candidate);
      if (sort_error_ != Status::kSuccess) {
        return FailWith(sort_error_);
      }
      if (!equal) {
        pending_row_ = std::move(candidate);
        pending_position_ = candidate_position;
        has_pending_ = true;
        if (const Status obs = ObserveSingleton(first); !obs.ok()) {
          return FailWith(obs);
        }
        *dst = std::move(first);
        if (rp != nullptr) {
          *rp = first_position;
        }
        ++singleton_runs_;
        return true;
      }
      pending_row_ = std::move(first);
      pending_position_ = first_position;
      buffered.emplace_back(std::move(candidate), candidate_position);
    }
    auto run = std::make_shared<PrefixRun>(
        [this](Row* out_row, RowPosition* out_pos) -> StatusOr<bool> {
          bool got = false;
          RETURN_IF_FAIL(PullSourceRow(out_row, out_pos, &got));
          return got;
        },
        std::move(pending_row_), pending_position_, std::move(buffered),
        [this](const Row& a, const Row& b) -> StatusOr<bool> {
          const bool equal = ArePrefixEqual(a, b);
          if (sort_error_ != Status::kSuccess) {
            return sort_error_;
          }
          return equal;
        },
        [this](Row next, RowPosition position) {
          pending_row_ = std::move(next);
          pending_position_ = position;
          has_pending_ = true;
        },
        [this] { input_exhausted_ = true; });
    // SortExecutor already enforces the memory budget and spills a large
    // peer group. Only that group, rather than the entire child, is consumed.
    SortExecutor::Options options;
    options.collation_domains = suffix_orders_;
    group_sort_ = std::make_shared<SortExecutor>(run, schema_, suffix_keys_, 1,
                                                 std::move(options));
    group_sort_chunk_.Reset();
    group_sort_offset_ = 0;
    while (remaining_skip_ > 0) {
      Row skipped_row;
      RowPosition skipped_pos;
      bool got_skipped = false;
      const Status gs =
          PullGroupSortRow(&skipped_row, &skipped_pos, &got_skipped);
      if (!gs.ok()) {
        return FailWith(gs);
      }
      if (!got_skipped) {
        group_sort_.reset();
        break;
      }
      --remaining_skip_;
    }
  }
}

void IncrementalSortExecutor::ExecuteIncrementalSort() {
  auto abort_with = [&](const Status& st) {
    sort_error_ = st;
    FailWith(sort_error_);
    decltype(output_){}.swap(output_);
    charge_.ReleaseAll();
    spilled_output_.reset();
    spill_reader_.reset();
  };
  Row row;
  RowPosition position;
  size_t row_iter = 0;
  while (NextStreaming(&row, &position)) {
    if ((row_iter++ & 4095U) == 0) {
      if (const Status ts = Transaction::CheckThreadStatementTimeout();
          ts != Status::kSuccess) {
        abort_with(ts);
        return;
      }
    }
    if (spilled_output_.has_value()) {
      if (const Status st = spilled_output_->Append(row, position);
          st != Status::kSuccess) {
        abort_with(st);
        return;
      }
      continue;
    }
    const size_t row_bytes = EstimateRowBytes(row) + sizeof(RowPosition);
    if (!charge_.TryAdd(row_bytes)) {
      if (output_.empty()) {
        const QueryMemoryBudget& budget = QueryMemoryBudget::Global();
        const size_t limit = budget.Limit();
        if (limit > 0 && budget.Used() + row_bytes > limit) {
          abort_with(StatusError(
              StatusCode::kMemoryLimitExceeded,
              "IncrementalSort output exceeds query memory budget"));
          return;
        }
      }
      spilled_output_.emplace();
      size_t flush_iter = 0;
      for (const auto& item : output_) {
        if ((flush_iter++ & 4095U) == 0) {
          if (const Status ts = Transaction::CheckThreadStatementTimeout();
              ts != Status::kSuccess) {
            abort_with(ts);
            return;
          }
        }
        if (const Status st = spilled_output_->Append(item.first, item.second);
            st != Status::kSuccess) {
          abort_with(st);
          return;
        }
      }
      decltype(output_){}.swap(output_);
      charge_.ReleaseAll();
      if (const Status st = spilled_output_->Append(row, position);
          st != Status::kSuccess) {
        abort_with(st);
        return;
      }
      continue;
    }
    if (output_.size() == output_.capacity()) {
      output_.reserve(std::max<size_t>(16, output_.capacity() * 2));
    }
    output_.emplace_back(std::move(row), position);
  }
  if (!ok()) {
    abort_with(GetStatus());
    return;
  }
  if (sort_error_ != Status::kSuccess) {
    abort_with(sort_error_);
    return;
  }
  if (spilled_output_.has_value()) {
    if (const Status st = spilled_output_->FinishWriting();
        st != Status::kSuccess) {
      abort_with(st);
      return;
    }
  }
}

void IncrementalSortExecutor::EnsureMaterialized() {
  if (materialized_) {
    return;
  }
  ExecuteIncrementalSort();
  materialized_ = true;
}

void IncrementalSortExecutor::MaterializePipeline() { EnsureMaterialized(); }

bool IncrementalSortExecutor::TryPushOffset(size_t offset) {
  constexpr size_t kMaxPushedRunOffset = 65536;
  if (offset == 0 || offset > kMaxPushedRunOffset || materialized_ ||
      remaining_skip_ != 0 || !singleton_passthrough_) {
    return false;
  }
  remaining_skip_ = offset;
  return true;
}

size_t IncrementalSortExecutor::NextBatch(DataChunk* destination,
                                          size_t max_rows) {
  if (destination == nullptr || max_rows == 0) {
    return 0;
  }
  destination->Reset();
  if (GetStatus() != Status::kSuccess) {
    return 0;
  }
  if (!materialized_) {
    Row row;
    RowPosition position;
    size_t stream_iter = 0;
    while (destination->Size() < max_rows) {
      if ((stream_iter++ & 4095U) == 0) {
        if (const Status ts = Transaction::CheckThreadStatementTimeout();
            ts != Status::kSuccess) {
          destination->Reset();
          FailWith(ts);
          return 0;
        }
      }
      if (!NextStreaming(&row, &position)) {
        break;
      }
      destination->Append(std::move(row), position);
    }
    return destination->Size();
  }
  if (sort_error_ != Status::kSuccess) {
    FailWith(sort_error_);
    return 0;
  }
  if (spilled_output_.has_value()) {
    if (spill_eof_) {
      return 0;
    }
    if (!spill_reader_.has_value()) {
      StatusOr<SpillFile::RowReader> opened =
          spilled_output_->OpenPositionedReader();
      if (!opened.HasValue()) {
        sort_error_ = opened.GetStatus();
        FailWith(sort_error_);
        return 0;
      }
      spill_reader_ = opened.MoveValue();
    }
    Row row;
    RowPosition position;
    bool has_row = false;
    size_t emit_iter = 0;
    while (destination->Size() < max_rows) {
      if ((emit_iter++ & 4095U) == 0) {
        if (const Status ts = Transaction::CheckThreadStatementTimeout();
            ts != Status::kSuccess) {
          destination->Reset();
          sort_error_ = ts;
          FailWith(ts);
          return 0;
        }
      }
      const Status st =
          spill_reader_->NextPositioned(&row, &position, &has_row);
      if (st != Status::kSuccess) {
        destination->Reset();
        sort_error_ = st;
        FailWith(st);
        return 0;
      }
      if (!has_row) {
        spill_eof_ = true;
        spill_reader_.reset();
        break;
      }
      destination->Append(std::move(row), position);
    }
    return destination->Size();
  }
  size_t emit_iter = 0;
  while (destination->Size() < max_rows && output_offset_ < output_.size()) {
    if ((emit_iter++ & 4095U) == 0) {
      if (const Status ts = Transaction::CheckThreadStatementTimeout();
          ts != Status::kSuccess) {
        destination->Reset();
        FailWith(ts);
        return 0;
      }
    }
    destination->Append(output_[output_offset_].first,
                        output_[output_offset_].second);
    ++output_offset_;
  }
  return destination->Size();
}

void IncrementalSortExecutor::Dump(std::ostream& o, int indent) const {
  o << "IncrementalSort";
  if (singleton_runs_ != 0) {
    o << " singleton_runs=" << singleton_runs_;
  }
  if (!prefix_keys_.empty() && prefix_keys_.front().expression) {
    const Expression& prefix = prefix_keys_.front().expression;
    if (prefix->Type() == TypeTag::kColumnValue) {
      o << " presorted=" << prefix->AsColumnValue().GetColumnName().name;
    } else {
      o << " presorted=" << prefix->ToString();
    }
  }
  o << " (prefix_keys=" << prefix_keys_.size()
    << ", suffix_keys=" << suffix_keys_.size() << ")\n"
    << Indent(static_cast<size_t>(indent) + 2);
  source_->Dump(o, indent + 2);
}

void IncrementalSortExecutor::Explain(std::ostream& o, int indent) const {
  Dump(o, indent);
}

}  // namespace tinylamb
