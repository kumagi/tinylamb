/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "executor/parallel_merge_join.hpp"

#include <algorithm>
#include <cassert>
#include <cmath>
#include <cstddef>
#include <exception>
#include <iostream>
#include <mutex>
#include <thread>
#include <utility>
#include <vector>

#include "common/constants.hpp"
#include "common/exception_status.hpp"
#include "common/join_kind.hpp"
#include "common/parallel_work.hpp"
#include "executor/data_chunk.hpp"
#include "executor/detail/scan_filter.hpp"
#include "executor/executor_base.hpp"
#include "executor/query_memory.hpp"
#include "expression/binary_expression.hpp"
#include "expression/expression.hpp"
#include "expression/rewrite.hpp"
#include "page/row_position.hpp"
#include "transaction/transaction.hpp"
#include "type/collation.hpp"
#include "type/row.hpp"
#include "type/schema.hpp"
#include "type/value.hpp"

namespace tinylamb {
namespace {

bool JoinValueEqual(const Value& left, const Value& right) {
  if (left.IsNull() || right.IsNull()) {
    return false;
  }
  const auto result = TryEvaluateBinary(BinaryOperation::kEquals, left, right);
  return result.HasValue() && !result.Value().IsNull() &&
         result.Value().Truthy();
}

bool JoinValueUnmatchable(const Value& value) {
  return value.type == ValueType::kDouble &&
         std::isnan(value.value.double_value);
}

}  // namespace

ParallelMergeJoin::ParallelMergeJoin(
    Executor left, std::vector<slot_t> left_cols, Executor right,
    std::vector<slot_t> right_cols, size_t worker_count, JoinKind kind,
    Expression residual, Schema residual_schema, size_t right_width,
    size_t left_width)
    : left_(std::move(left)),
      left_cols_(std::move(left_cols)),
      right_(std::move(right)),
      right_cols_(std::move(right_cols)),
      worker_count_(std::max<size_t>(1, worker_count)),
      kind_(kind),
      residual_(std::move(residual)),
      residual_conjuncts_(SplitConjuncts(residual_)),
      residual_schema_(std::move(residual_schema)),
      right_width_(right_width),
      left_width_(left_width) {}

bool ParallelMergeJoin::KeyCannotMatch(const Row& row,
                                       const std::vector<slot_t>& cols) {
  return std::ranges::any_of(cols, [&](slot_t col) {
    return col >= row.Count() || row[col].IsNull() ||
           JoinValueUnmatchable(row[col]);
  });
}

bool ParallelMergeJoin::PairPasses(const Row& left, const Row& right) const {
  if (!residual_) {
    return true;
  }
  const Row combined = left + right;
  if (kind_ == JoinKind::kInner) {
    // An inner-join residual is a WHERE-level filter: conjuncts may have
    // been reordered by canonicalization, so a sibling that cleanly rejects
    // the pair suppresses errors from the rest (commutative semantics).
    StatusOr<bool> pass = relational_detail::EvaluateConjunctsTolerant(
        residual_conjuncts_, [&](const Expression& conjunct) {
          return conjunct->TryEvaluate(combined, residual_schema_);
        });
    if (!pass.HasValue()) {
      RecordResidualError(pass.GetStatus());
      return false;
    }
    return pass.Value();
  }
  StatusOr<Value> res = residual_->TryEvaluate(combined, residual_schema_);
  if (!res.HasValue()) {
    RecordResidualError(res.GetStatus());
    return false;
  }
  return res.Value().Truthy();
}

void ParallelMergeJoin::RecordResidualError(const Status& status) const {
  // Multiple partition workers can hit the same predicate failure at once;
  // keep the first message and drop the rest.
  std::scoped_lock lock(residual_error_mutex_);
  if (residual_error_ == Status::kSuccess) {
    residual_error_ = status;
  }
}

int ParallelMergeJoin::CompareKeys(const Row& left,
                                   const std::vector<slot_t>& left_cols,
                                   const Row& right,
                                   const std::vector<slot_t>& right_cols) {
  const size_t n = std::min(left_cols.size(), right_cols.size());
  for (size_t i = 0; i < n; ++i) {
    const Value& lv = left[left_cols[i]];
    const Value& rv = right[right_cols[i]];
    if (JoinValueEqual(lv, rv)) {
      continue;
    }
    if (lv.IsNull() || rv.IsNull()) {
      if (lv.IsNull() && rv.IsNull()) {
        continue;
      }
      return lv.IsNull() ? -1 : 1;
    }
    const bool cross_numeric =
        (lv.type == ValueType::kInt64 && rv.type == ValueType::kDouble) ||
        (lv.type == ValueType::kDouble && rv.type == ValueType::kInt64);
    if (cross_numeric) {
      if (JoinValueUnmatchable(lv) || JoinValueUnmatchable(rv)) {
        if (JoinValueUnmatchable(lv) && JoinValueUnmatchable(rv)) {
          continue;
        }
        return JoinValueUnmatchable(lv) ? -1 : 1;
      }
      const auto lt = TryEvaluateBinary(BinaryOperation::kLessThan, lv, rv);
      if (lt.HasValue() && !lt.Value().IsNull()) {
        return lt.Value().Truthy() ? -1 : 1;
      }
    }
    // Non-numeric mixed types match SortExecutor's ValueType tag order;
    // see MergeJoin::CompareKeys.
    if (lv.type != rv.type) {
      return static_cast<int>(lv.type) < static_cast<int>(rv.type) ? -1 : 1;
    }
    const int cmp = CompareUnderCollation(lv, rv, ResolveCollation(lv, rv));
    if (cmp != 0) {
      return cmp < 0 ? -1 : 1;
    }
  }
  return 0;
}

void ParallelMergeJoin::ComputeSteeringPartitions() {
  partitions_.clear();
  const size_t left_n = left_rows_.size();
  const size_t right_n = right_rows_.size();

  if (left_n == 0 || right_n == 0) {
    partitions_.push_back(PartitionRange{.left_start = 0,
                                         .left_end = left_n,
                                         .right_start = 0,
                                         .right_end = right_n});
    return;
  }

  const size_t num_partitions =
      std::min(worker_count_, std::max<size_t>(1, left_n / 16));

  if (num_partitions <= 1) {
    partitions_.push_back(PartitionRange{.left_start = 0,
                                         .left_end = left_n,
                                         .right_start = 0,
                                         .right_end = right_n});
    return;
  }

  size_t prev_l = 0;
  size_t prev_r = 0;

  for (size_t p = 1; p < num_partitions; ++p) {
    if (const Status ts = Transaction::CheckThreadStatementTimeout();
        ts != Status::kSuccess) {
      RecordResidualError(ts);
      partitions_.clear();
      return;
    }
    size_t target_l = (left_n * p) / num_partitions;
    // Advance target_l past equal-key cluster boundary
    size_t cluster_iter = 0;
    while (target_l < left_n &&
           CompareKeys(left_rows_[target_l].first, left_cols_,
                       left_rows_[target_l - 1].first, left_cols_) == 0) {
      if ((cluster_iter++ & 4095U) == 0) {
        if (const Status ts = Transaction::CheckThreadStatementTimeout();
            ts != Status::kSuccess) {
          RecordResidualError(ts);
          partitions_.clear();
          return;
        }
      }
      ++target_l;
    }
    if (target_l >= left_n) {
      break;
    }

    // Binary search on right_rows_ for first right row >= left_rows_[target_l]
    const Row& bound_row = left_rows_[target_l].first;
    size_t low = prev_r;
    size_t high = right_n;
    while (low < high) {
      size_t mid = low + ((high - low) / 2);
      if (CompareKeys(bound_row, left_cols_, right_rows_[mid].first,
                      right_cols_) > 0) {
        low = mid + 1;
      } else {
        high = mid;
      }
    }
    size_t split_r = low;

    partitions_.push_back(PartitionRange{.left_start = prev_l,
                                         .left_end = target_l,
                                         .right_start = prev_r,
                                         .right_end = split_r});
    prev_l = target_l;
    prev_r = split_r;
  }

  partitions_.push_back(PartitionRange{.left_start = prev_l,
                                       .left_end = left_n,
                                       .right_start = prev_r,
                                       .right_end = right_n});
}

void ParallelMergeJoin::ExecuteParallelMerge() {
  std::vector<std::vector<std::pair<Row, RowPosition>>> part_outputs(
      partitions_.size());

  auto worker_func = [&](size_t part_idx) {
    const auto& range = partitions_[part_idx];
    auto& out = part_outputs[part_idx];

    // Left-outer survivors need a NULL-padded right side with the FULL right
    // width: padding only the key columns would mix two row widths in one
    // output and trip "data chunk row width mismatch" downstream.
    auto emit_padded_left = [&](size_t li) {
      const Row& left_row = left_rows_[li].first;
      std::vector<Value> vals = left_row.values_;
      // Row::Size() is the serialized byte size, not the column count; the
      // NULL padding must widen to the right row's COLUMN count.
      vals.resize(left_row.values_.size() + right_width_);
      out.emplace_back(Row(std::move(vals)), left_rows_[li].second);
    };
    // Right-outer mirror: NULL-padded left side with the full left width.
    auto emit_padded_right = [&](size_t ri) {
      const Row& right_row = right_rows_[ri].first;
      std::vector<Value> vals;
      vals.reserve(right_row.values_.size() + left_width_);
      vals.resize(left_width_);
      vals.insert(vals.end(), right_row.values_.begin(),
                  right_row.values_.end());
      out.emplace_back(Row(std::move(vals)), right_rows_[ri].second);
    };
    const bool emits_matched =
        kind_ == JoinKind::kInner || kind_ == JoinKind::kLeftOuter ||
        kind_ == JoinKind::kRightOuter || kind_ == JoinKind::kFullOuter;
    const bool pads_left =
        kind_ == JoinKind::kLeftOuter || kind_ == JoinKind::kFullOuter;
    const bool pads_right =
        kind_ == JoinKind::kRightOuter || kind_ == JoinKind::kFullOuter;

    size_t l = range.left_start;
    size_t r = range.right_start;
    size_t merge_iter = 0;

    while (l < range.left_end && r < range.right_end) {
      if ((merge_iter++ & 4095U) == 0) {
        if (const Status ts = Transaction::CheckThreadStatementTimeout();
            ts != Status::kSuccess) {
          RecordResidualError(ts);
          return;
        }
      }
      if (KeyCannotMatch(left_rows_[l].first, left_cols_)) {
        if (kind_ == JoinKind::kAnti) {
          out.emplace_back(left_rows_[l].first, left_rows_[l].second);
        } else if (pads_left) {
          emit_padded_left(l);
        }
        ++l;
        continue;
      }
      if (KeyCannotMatch(right_rows_[r].first, right_cols_)) {
        // NULL keys never match; RIGHT/FULL outer still keep the row.
        if (pads_right) {
          emit_padded_right(r);
        }
        ++r;
        continue;
      }

      int cmp = CompareKeys(left_rows_[l].first, left_cols_,
                            right_rows_[r].first, right_cols_);
      if (cmp < 0) {
        if (kind_ == JoinKind::kAnti) {
          out.emplace_back(left_rows_[l].first, left_rows_[l].second);
        } else if (pads_left) {
          emit_padded_left(l);
        }
        ++l;
      } else if (cmp > 0) {
        if (pads_right) {
          emit_padded_right(r);
        }
        ++r;
      } else {
        // Equal key cluster match.  The residual decides which pairs count
        // as matches; unmatched left rows fall back to the outer/anti
        // semantics (mirrors the serial MergeJoin).
        size_t l_end = l + 1;
        while (l_end < range.left_end &&
               CompareKeys(left_rows_[l].first, left_cols_,
                           left_rows_[l_end].first, left_cols_) == 0) {
          ++l_end;
        }
        size_t r_end = r + 1;
        while (r_end < range.right_end &&
               CompareKeys(right_rows_[r].first, right_cols_,
                           right_rows_[r_end].first, right_cols_) == 0) {
          ++r_end;
        }

        std::vector<char> matched_left(l_end - l, 0);
        std::vector<char> matched_right(r_end - r, 0);
        size_t pair_iter = 0;
        for (size_t li = l; li < l_end; ++li) {
          for (size_t ri = r; ri < r_end; ++ri) {
            if ((pair_iter++ & 4095U) == 0) {
              if (const Status ts = Transaction::CheckThreadStatementTimeout();
                  ts != Status::kSuccess) {
                RecordResidualError(ts);
                return;
              }
            }
            if (!PairPasses(left_rows_[li].first, right_rows_[ri].first)) {
              continue;
            }
            matched_left[li - l] = 1;
            matched_right[ri - r] = 1;
            if (emits_matched) {
              const std::vector<Value>& left_values =
                  left_rows_[li].first.values_;
              const std::vector<Value>& right_values =
                  right_rows_[ri].first.values_;
              std::vector<Value> vals;
              vals.reserve(left_values.size() + right_values.size());
              vals.insert(vals.end(), left_values.begin(), left_values.end());
              vals.insert(vals.end(), right_values.begin(), right_values.end());
              out.emplace_back(Row(std::move(vals)), left_rows_[li].second);
            }
          }
        }
        switch (kind_) {
          case JoinKind::kLeftOuter:
          case JoinKind::kFullOuter:
            for (size_t li = l; li < l_end; ++li) {
              if (matched_left[li - l] == 0) {
                emit_padded_left(li);
              }
            }
            if (kind_ == JoinKind::kFullOuter) {
              for (size_t ri = r; ri < r_end; ++ri) {
                if (matched_right[ri - r] == 0) {
                  emit_padded_right(ri);
                }
              }
            }
            break;
          case JoinKind::kRightOuter:
            for (size_t ri = r; ri < r_end; ++ri) {
              if (matched_right[ri - r] == 0) {
                emit_padded_right(ri);
              }
            }
            break;
          case JoinKind::kSemi:
            for (size_t li = l; li < l_end; ++li) {
              if (matched_left[li - l] != 0) {
                out.emplace_back(left_rows_[li].first, left_rows_[li].second);
              }
            }
            break;
          case JoinKind::kAnti:
            for (size_t li = l; li < l_end; ++li) {
              if (matched_left[li - l] == 0) {
                out.emplace_back(left_rows_[li].first, left_rows_[li].second);
              }
            }
            break;
          default:
            break;
        }

        l = l_end;
        r = r_end;
      }
    }

    // Trailing left rows
    size_t tail_iter = 0;
    while (l < range.left_end) {
      if ((tail_iter++ & 4095U) == 0) {
        if (const Status ts = Transaction::CheckThreadStatementTimeout();
            ts != Status::kSuccess) {
          RecordResidualError(ts);
          return;
        }
      }
      if (kind_ == JoinKind::kAnti) {
        out.emplace_back(left_rows_[l].first, left_rows_[l].second);
      } else if (pads_left) {
        emit_padded_left(l);
      }
      ++l;
    }
    // Trailing right rows (RIGHT/FULL outer keep unmatched right rows).
    while (r < range.right_end) {
      if ((tail_iter++ & 4095U) == 0) {
        if (const Status ts = Transaction::CheckThreadStatementTimeout();
            ts != Status::kSuccess) {
          RecordResidualError(ts);
          return;
        }
      }
      if (pads_right) {
        emit_padded_right(r);
      }
      ++r;
    }
  };

  if (partitions_.size() <= 1) {
    // The synchronous single-partition path must honor the same no-exception
    // boundary as the worker threads below: a throwing allocation/comparison
    // would otherwise escape ExecuteParallelMerge -> EnsureMaterialized ->
    // NextBatch and cross the executor's Status boundary.
    try {
      worker_func(0);
    } catch (...) {
      FailWith(StatusFromCurrentException("parallel merge worker failed"));
      return;
    }
  } else {
    const int64_t deadline_ns = Transaction::ThreadStatementDeadlineNs();
    const Status worker_failure =
        RunParallelTasks(partitions_.size(), [&](size_t p) {
          Transaction::ScopedThreadStatementDeadline deadline_guard(
              deadline_ns);
          worker_func(p);
        });
    if (worker_failure != Status::kSuccess) {
      // Never let an exception cross the executor boundary: latch it as a
      // sticky Status so consumers observe a failed materialization.
      FailWith(worker_failure);
      return;
    }
  }

  size_t total_out = 0;
  for (const auto& out : part_outputs) {
    total_out += out.size();
  }
  output_.reserve(total_out);
  size_t collect_iter = 0;
  for (auto& out : part_outputs) {
    for (auto& item : out) {
      if ((collect_iter++ & 4095U) == 0) {
        if (const Status ts = Transaction::CheckThreadStatementTimeout();
            ts != Status::kSuccess) {
          decltype(output_){}.swap(output_);
          charge_.ReleaseAll();
          FailWith(ts);
          return;
        }
      }
      const size_t row_bytes =
          EstimateRowBytes(item.first) + sizeof(std::pair<Row, RowPosition>);
      if (!charge_.TryAdd(row_bytes)) {
        decltype(output_){}.swap(output_);
        charge_.ReleaseAll();
        FailWith(StatusError(
            StatusCode::kMemoryLimitExceeded,
            "ParallelMergeJoin output exceeds query memory budget"));
        return;
      }
      output_.push_back(std::move(item));
    }
  }
}

void ParallelMergeJoin::EnsureMaterialized() {
  if (materialized_ || GetStatus() != Status::kSuccess) {
    return;
  }
  // ExecuteParallelMerge only emits for inner/outer/semi/anti; other kinds
  // (kSingle, kMark, kNullAwareAnti) would drain both inputs and then
  // silently produce an empty success, so reject them up front.
  switch (kind_) {
    case JoinKind::kInner:
    case JoinKind::kLeftOuter:
    case JoinKind::kRightOuter:
    case JoinKind::kFullOuter:
    case JoinKind::kSemi:
    case JoinKind::kAnti:
      break;
    default:
      residual_error_ =
          StatusError(StatusCode::kInvalidArgument,
                      "ParallelMergeJoin does not support this join kind");
      FailWith(residual_error_);
      materialized_ = true;
      return;
  }
  left_rows_.clear();
  right_rows_.clear();
  output_.clear();
  output_offset_ = 0;

  QueryMemoryCharge input_charge;
  const auto release_inputs = [&]() noexcept {
    decltype(left_rows_){}.swap(left_rows_);
    decltype(right_rows_){}.swap(right_rows_);
    input_charge.ReleaseAll();
  };
  const auto consume_input =
      [&](const Executor& child,
          std::vector<std::pair<Row, RowPosition>>& target) -> bool {
    DataChunk batch;
    while (child && child->NextBatch(&batch) != 0) {
      if (const Status st = Transaction::CheckThreadStatementTimeout();
          st != Status::kSuccess) {
        release_inputs();
        FailWith(st);
        materialized_ = true;
        return false;
      }
      size_t batch_bytes = 0;
      const size_t base = target.size();
      for (size_t i = 0; i < batch.Size(); ++i) {
        Row row = batch.RowAt(i);
        const size_t row_bytes =
            EstimateRowBytesFast(row) + sizeof(std::pair<Row, RowPosition>);
        if (__builtin_add_overflow(batch_bytes, row_bytes, &batch_bytes)) {
          target.resize(base);
          release_inputs();
          FailWith(StatusError(
              StatusCode::kMemoryLimitExceeded,
              "ParallelMergeJoin input exceeds query memory budget"));
          materialized_ = true;
          return false;
        }
        target.emplace_back(std::move(row), batch.PositionAt(i));
      }
      if (!input_charge.TryAdd(batch_bytes)) {
        release_inputs();
        FailWith(
            StatusError(StatusCode::kMemoryLimitExceeded,
                        "ParallelMergeJoin input exceeds query memory budget"));
        materialized_ = true;
        return false;
      }
    }
    return true;
  };
  if (!consume_input(left_, left_rows_) ||
      !consume_input(right_, right_rows_)) {
    return;
  }
  // NULL-padding needs the full right row width; rows can only supply it
  // when the right side is non-empty, so constructors may pass it explicitly
  // (mirrors the serial MergeJoin's width contract).
  if (right_width_ == 0 && !right_rows_.empty()) {
    right_width_ = right_rows_.front().first.values_.size();
  }
  if (left_width_ == 0 && !left_rows_.empty()) {
    left_width_ = left_rows_.front().first.values_.size();
  }
  const bool preserve_left =
      kind_ == JoinKind::kLeftOuter || kind_ == JoinKind::kFullOuter;
  const bool preserve_right =
      kind_ == JoinKind::kRightOuter || kind_ == JoinKind::kFullOuter;
  if ((preserve_left && !left_rows_.empty() && right_rows_.empty() &&
       right_width_ == 0) ||
      (preserve_right && !right_rows_.empty() && left_rows_.empty() &&
       left_width_ == 0)) {
    release_inputs();
    residual_error_ = StatusError(StatusCode::kInvalidArgument,
                                  "outer join requires the empty input width");
    FailWith(residual_error_);
    materialized_ = true;
    return;
  }
  // A failed child must stop materialization here: continuing would run the
  // merge over truncated input and serve the partial join as success
  // (mirrors SharedBuildParallelHashJoin).
  // Evaluate both children: short-circuiting on a failed left child would
  // skip latching the right child's distinct failure.
  const bool left_failed = left_ != nullptr && FailWithChildOf(*left_);
  const bool right_failed = right_ != nullptr && FailWithChildOf(*right_);
  if (left_failed || right_failed) {
    release_inputs();
    materialized_ = true;
    return;
  }

  // Child inputs are non-rewindable; failures above latch materialized_ so a
  // subsequent NextBatch() surfaces the sticky error instead of re-draining.
  try {
    ComputeSteeringPartitions();
    ExecuteParallelMerge();
  } catch (const std::bad_alloc&) {
    release_inputs();
    decltype(output_){}.swap(output_);
    charge_.ReleaseAll();
    FailWith(Status::kMemoryLimitExceeded);
    materialized_ = true;
    return;
  } catch (const std::exception& e) {
    release_inputs();
    decltype(output_){}.swap(output_);
    charge_.ReleaseAll();
    FailWith(StatusError(StatusCode::kRuntimeError, e.what()));
    materialized_ = true;
    return;
  }
  release_inputs();
  materialized_ = true;
}

void ParallelMergeJoin::MaterializePipeline() { EnsureMaterialized(); }

size_t ParallelMergeJoin::NextBatch(DataChunk* destination, size_t max_rows) {
  if (destination == nullptr || max_rows == 0) {
    return 0;
  }
  destination->Reset();
  EnsureMaterialized();
  // A failed worker/child is latched as a sticky Status by
  // EnsureMaterialized; stop before serving the empty output_ as a clean EOF
  // (mirrors MergeJoin::NextBatch).
  if (GetStatus() != Status::kSuccess) {
    return 0;
  }
  // PairPasses latches a failed residual as "no match", so the materialized
  // output can hold rows that only LOOK like inner-join drops or anti-join
  // matches. Next() surfaces the sticky error; the batched path must not
  // serve those rows as a successful, silently wrong result.
  if (residual_error_ != Status::kSuccess) {
    FailWith(residual_error_);
    return 0;
  }
  if (output_offset_ >= output_.size()) {
    return 0;
  }
  const size_t count = std::min(max_rows, output_.size() - output_offset_);
  for (size_t i = 0; i < count; ++i) {
    if ((i & 4095U) == 0) {
      if (const Status ts = Transaction::CheckThreadStatementTimeout();
          ts != Status::kSuccess) {
        destination->Reset();
        FailWith(ts);
        return 0;
      }
    }
    destination->Append(output_[output_offset_ + i].first,
                        output_[output_offset_ + i].second);
  }
  output_offset_ += count;
  return count;
}

void ParallelMergeJoin::Dump(std::ostream& o, int /*indent*/) const {
  o << "ParallelMergeJoin(workers=" << worker_count_
    << ", partitions=" << partitions_.size()
    << ", kind=" << static_cast<int>(kind_) << ")";
}

void ParallelMergeJoin::Explain(std::ostream& o, int indent) const {
  Dump(o, indent);
}

}  // namespace tinylamb
