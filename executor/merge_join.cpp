/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "executor/merge_join.hpp"

#include <algorithm>
#include <cmath>
#include <cstddef>
#include <ostream>
#include <stdexcept>
#include <utility>
#include <vector>

#include "common/constants.hpp"
#include "common/join_kind.hpp"
#include "executor/detail/engine_decisions.hpp"
#include "executor/detail/scan_filter.hpp"
#include "executor/executor_base.hpp"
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

MergeJoin::MergeJoin(Executor left, std::vector<slot_t> left_columns,
                     Executor right, std::vector<slot_t> right_columns,
                     JoinKind kind, size_t left_width, size_t right_width,
                     Expression residual, Schema residual_schema)
    : left_(std::move(left)),
      right_(std::move(right)),
      left_columns_(std::move(left_columns)),
      right_columns_(std::move(right_columns)),
      kind_(kind),
      left_width_(left_width),
      right_width_(right_width),
      residual_(std::move(residual)),
      residual_conjuncts_(SplitConjuncts(residual_)),
      residual_schema_(std::move(residual_schema)) {
  const bool keys_valid =
      !left_columns_.empty() && left_columns_.size() == right_columns_.size();
  CHECK_MSG(keys_valid, "MergeJoin requires equally-sized non-empty keys");
  // The emit path only knows inner/left/right/semi/anti; a null-aware-anti,
  // mark, or single join here would silently fall through to the inner path
  // and emit wrong rows. Fail loudly, like the relational factory does.
  // NOLINTBEGIN(readability-simplify-boolean-expr): CHECK_MSG negates
  // condition.
  CHECK_MSG(kind != JoinKind::kNullAwareAnti && kind != JoinKind::kMark &&
                kind != JoinKind::kSingle,
            "MergeJoin does not support null-aware anti / mark / single joins");
  // NOLINTEND(readability-simplify-boolean-expr)
}

bool MergeJoin::KeyCannotMatch(const Row& row,
                               const std::vector<slot_t>& columns) {
  return std::ranges::any_of(columns, [&](slot_t column) {
    return column >= row.Count() || row[column].IsNull() ||
           JoinValueUnmatchable(row[column]);
  });
}

int MergeJoin::CompareKeys(const Row& left, const Row& right) const {
  for (size_t i = 0; i < left_columns_.size(); ++i) {
    const Value& lhs = left[left_columns_[i]];
    const Value& rhs = right[right_columns_[i]];
    if (JoinValueEqual(lhs, rhs)) {
      continue;
    }
    if (lhs.IsNull() || rhs.IsNull()) {
      if (lhs.IsNull() && rhs.IsNull()) {
        continue;
      }
      return lhs.IsNull() ? -1 : 1;
    }
    const bool cross_numeric =
        (lhs.type == ValueType::kInt64 && rhs.type == ValueType::kDouble) ||
        (lhs.type == ValueType::kDouble && rhs.type == ValueType::kInt64);
    if (cross_numeric) {
      if (JoinValueUnmatchable(lhs) || JoinValueUnmatchable(rhs)) {
        if (JoinValueUnmatchable(lhs) && JoinValueUnmatchable(rhs)) {
          continue;
        }
        return JoinValueUnmatchable(lhs) ? -1 : 1;
      }
      const auto lt = TryEvaluateBinary(BinaryOperation::kLessThan, lhs, rhs);
      if (lt.HasValue() && !lt.Value().IsNull()) {
        return lt.Value().Truthy() ? -1 : 1;
      }
    }
    // Non-numeric mixed types arrive ordered by SortExecutor's ValueType tag
    // order (INT64 < VARCHAR < DOUBLE < DATE < ARRAY).
    if (lhs.type != rhs.type) {
      return static_cast<int>(lhs.type) < static_cast<int>(rhs.type) ? -1 : 1;
    }
    const int cmp = CompareUnderCollation(lhs, rhs, ResolveCollation(lhs, rhs));
    if (cmp != 0) {
      return cmp < 0 ? -1 : 1;
    }
  }
  return 0;
}

Row MergeJoin::Concatenate(size_t i, size_t j) const {
  return left_rows_[i] + right_rows_[j];
}

bool MergeJoin::PairPasses(size_t i, size_t j) const {
  if (residual_error_ != Status::kSuccess) {
    return false;
  }
  if (!residual_) {
    return true;
  }
  const Row& left = left_rows_[i];
  const Row& right = right_rows_[j];
  pair_scratch_.values_.clear();
  pair_scratch_.values_.reserve(left.values_.size() + right.values_.size());
  pair_scratch_.values_.insert(pair_scratch_.values_.end(),
                               left.values_.begin(), left.values_.end());
  pair_scratch_.values_.insert(pair_scratch_.values_.end(),
                               right.values_.begin(), right.values_.end());
  const Row& combined = pair_scratch_;
  if (kind_ == JoinKind::kInner) {
    // An inner-join residual is a WHERE-level filter: conjuncts may have
    // been reordered by canonicalization, so a sibling that cleanly rejects
    // the pair suppresses errors from the rest (commutative semantics).
    StatusOr<bool> pass = relational_detail::EvaluateConjunctsTolerant(
        residual_conjuncts_, [&](const Expression& conjunct) {
          return conjunct->TryEvaluate(combined, residual_schema_);
        });
    if (!pass.HasValue()) {
      residual_error_ = pass.GetStatus();
      return false;
    }
    return pass.Value();
  }
  StatusOr<Value> res = residual_->TryEvaluate(combined, residual_schema_);
  if (!res.HasValue()) {
    residual_error_ = res.GetStatus();
    return false;
  }
  return res.Value().Truthy();
}

void MergeJoin::Materialize() {
  if (materialized_) {
    return;
  }
  materialized_ = true;
  DataChunk batch;
  while (left_->NextBatch(&batch) != 0) {
    if (const Status st = Transaction::CheckThreadStatementTimeout();
        st != Status::kSuccess) {
      FailWith(st);
      return;
    }
    for (size_t i = 0; i < batch.Size(); ++i) {
      Row row = batch.RowAt(i);
      materialized_charge_.Add(EstimateRowBytes(row));
      left_rows_.push_back(std::move(row));
      left_positions_.push_back(batch.PositionAt(i));
    }
  }
  if (FailWithChildOf(*left_)) {
    output_.clear();
    return;
  }
  for (;;) {
    const size_t fetched = right_->NextBatch(&batch);
    if (const Status st = Transaction::CheckThreadStatementTimeout();
        st != Status::kSuccess) {
      FailWith(st);
      return;
    }
    if (fetched == 0) {
      break;
    }
    for (size_t i = 0; i < batch.Size(); ++i) {
      Row row = batch.RowAt(i);
      materialized_charge_.Add(EstimateRowBytes(row));
      right_rows_.push_back(std::move(row));
    }
  }
  if (FailWithChildOf(*right_)) {
    output_.clear();
    return;
  }

  if (left_width_ == 0 && !left_rows_.empty()) {
    left_width_ = left_rows_.front().values_.size();
  }
  if (right_width_ == 0 && !right_rows_.empty()) {
    right_width_ = right_rows_.front().values_.size();
  }
  const bool is_outer = kind_ == JoinKind::kLeftOuter ||
                        kind_ == JoinKind::kRightOuter ||
                        kind_ == JoinKind::kFullOuter;
  if (is_outer) {
    if (residual_schema_.ColumnCount() > 0) {
      const size_t combined_width = residual_schema_.ColumnCount();
      if (left_width_ == 0 && right_width_ > 0 &&
          right_width_ <= combined_width) {
        left_width_ = combined_width - right_width_;
      } else if (right_width_ == 0 && left_width_ > 0 &&
                 left_width_ <= combined_width) {
        right_width_ = combined_width - left_width_;
      }
    }
    if (left_width_ == 0 && !left_columns_.empty()) {
      left_width_ = *std::ranges::max_element(left_columns_) + 1;
    }
    if (right_width_ == 0 && !right_columns_.empty()) {
      right_width_ = *std::ranges::max_element(right_columns_) + 1;
    }
  }

  const bool semi = kind_ == JoinKind::kSemi;
  const bool anti = kind_ == JoinKind::kAnti;
  auto emit_left = [&](size_t index) {
    output_.push_back(left_rows_[index]);
    output_positions_.push_back(left_positions_[index]);
  };

  if (semi || anti) {
    size_t left_index = 0;
    size_t right_index = 0;
    while (left_index < left_rows_.size() && right_index < right_rows_.size()) {
      if (KeyCannotMatch(left_rows_[left_index], left_columns_)) {
        if (anti) {
          emit_left(left_index);
        }
        ++left_index;
        continue;
      }
      if (KeyCannotMatch(right_rows_[right_index], right_columns_)) {
        ++right_index;
        continue;
      }
      const int comparison =
          CompareKeys(left_rows_[left_index], right_rows_[right_index]);
      if (comparison < 0) {
        if (anti) {
          emit_left(left_index);
        }
        ++left_index;
        continue;
      }
      if (comparison > 0) {
        ++right_index;
        continue;
      }

      // Equal-key runs: the residual decides which pairs count as matches.
      const size_t run_left_begin = left_index;
      size_t left_end = left_index;
      while (left_end < left_rows_.size() &&
             !KeyCannotMatch(left_rows_[left_end], left_columns_) &&
             CompareKeys(left_rows_[left_end], right_rows_[right_index]) == 0) {
        ++left_end;
      }
      size_t right_end = right_index;
      while (right_end < right_rows_.size() &&
             !KeyCannotMatch(right_rows_[right_end], right_columns_) &&
             CompareKeys(left_rows_[run_left_begin], right_rows_[right_end]) ==
                 0) {
        ++right_end;
      }
      std::vector<char> matched_left(left_end - run_left_begin, 0);
      size_t pair_evals = 0;
      for (size_t i = run_left_begin;
           i < left_end && residual_error_ == Status::kSuccess; ++i) {
        for (size_t j = right_index;
             j < right_end && residual_error_ == Status::kSuccess; ++j) {
          if ((++pair_evals & 1023U) == 0) {
            if (const Status st = Transaction::CheckThreadStatementTimeout();
                st != Status::kSuccess) {
              output_.clear();
              FailWith(st);
              return;
            }
          }
          if (!PairPasses(i, j)) {
            continue;
          }
          matched_left[i - run_left_begin] = 1;
          break;
        }
      }
      if (residual_error_ != Status::kSuccess) {
        return;
      }
      for (size_t i = run_left_begin; i < left_end; ++i) {
        const bool matched = matched_left[i - run_left_begin] != 0;
        if (semi == matched) {
          emit_left(i);
        }
      }
      left_index = left_end;
      right_index = right_end;
    }
    if (anti) {
      while (left_index < left_rows_.size()) {
        emit_left(left_index++);
      }
    }
    return;
  }

  const bool left_outer =
      kind_ == JoinKind::kLeftOuter || kind_ == JoinKind::kFullOuter;
  const bool right_outer =
      kind_ == JoinKind::kRightOuter || kind_ == JoinKind::kFullOuter;
  const Row null_left{std::vector<Value>(left_width_)};
  const Row null_right{std::vector<Value>(right_width_)};
  auto emit_padded_left = [&](size_t index) {
    output_.push_back(left_rows_[index] + null_right);
  };
  auto emit_padded_right = [&](const Row& right_row) {
    output_.push_back(null_left + right_row);
  };
  size_t left_index = 0;
  size_t right_index = 0;
  while (left_index < left_rows_.size() && right_index < right_rows_.size()) {
    if (KeyCannotMatch(left_rows_[left_index], left_columns_)) {
      if (left_outer) {
        emit_padded_left(left_index);
      }
      ++left_index;
      continue;
    }
    if (KeyCannotMatch(right_rows_[right_index], right_columns_)) {
      if (right_outer) {
        emit_padded_right(right_rows_[right_index]);
      }
      ++right_index;
      continue;
    }
    const int comparison =
        CompareKeys(left_rows_[left_index], right_rows_[right_index]);
    if (comparison < 0) {
      if (left_outer) {
        emit_padded_left(left_index);
      }
      ++left_index;
      continue;
    }
    if (comparison > 0) {
      if (right_outer) {
        emit_padded_right(right_rows_[right_index]);
      }
      ++right_index;
      continue;
    }

    // Equal-key runs crossed through the residual filter; sides without a
    // single surviving pair are unmatched and get NULL-padded.
    size_t left_end = left_index;
    while (left_end < left_rows_.size() &&
           !KeyCannotMatch(left_rows_[left_end], left_columns_) &&
           CompareKeys(left_rows_[left_end], right_rows_[right_index]) == 0) {
      ++left_end;
    }
    size_t right_end = right_index;
    while (right_end < right_rows_.size() &&
           !KeyCannotMatch(right_rows_[right_end], right_columns_) &&
           CompareKeys(left_rows_[left_index], right_rows_[right_end]) == 0) {
      ++right_end;
    }
    const size_t l_cnt = left_end - left_index;
    const size_t r_cnt = right_end - right_index;
    // Lean proof:
    // lean/TinylambOpt/ResearchProofs/EngineDecisions/Goal_Exec_HotRunTiles.lean
    // (sound): split large equal-key runs in pair-ordinal tile space and
    // reconstruct exact outer unmatched left/right indices from surviving hits.
    if (l_cnt > 0 && r_cnt > 0 && l_cnt <= (SIZE_MAX / r_cnt) &&
        (l_cnt * r_cnt) >= 4096) {
      constexpr size_t kTileWidth = 2048;
      const size_t n_tiles =
          engine_decisions::HotRunTileCount(l_cnt, r_cnt, kTileWidth);
      std::vector<std::pair<size_t, size_t>> hits;
      size_t pair_evals = 0;
      for (size_t t = 0; t < n_tiles && residual_error_ == Status::kSuccess;
           ++t) {
        for (const auto& [li, rj] :
             engine_decisions::HotRunTilePairs(l_cnt, r_cnt, kTileWidth, t)) {
          if (residual_error_ != Status::kSuccess) {
            break;
          }
          if ((++pair_evals & 1023U) == 0) {
            if (const Status st = Transaction::CheckThreadStatementTimeout();
                st != Status::kSuccess) {
              output_.clear();
              FailWith(st);
              return;
            }
          }
          if (PairPasses(left_index + li, right_index + rj)) {
            hits.emplace_back(li, rj);
          }
        }
      }
      if (residual_error_ != Status::kSuccess) {
        return;
      }
      const engine_decisions::HotRunOuterResult res =
          engine_decisions::FinishHotRunOuter(l_cnt, r_cnt, hits);
      for (const auto& [li, rj] : hits) {
        output_.push_back(left_rows_[left_index + li] +
                          right_rows_[right_index + rj]);
      }
      if (left_outer) {
        for (const size_t li : res.unmatched_left) {
          emit_padded_left(left_index + li);
        }
      }
      if (right_outer) {
        for (const size_t rj : res.unmatched_right) {
          emit_padded_right(right_rows_[right_index + rj]);
        }
      }
    } else {
      std::vector<char> matched_left(l_cnt, 0);
      std::vector<char> matched_right(r_cnt, 0);
      size_t pair_evals = 0;
      for (size_t i = left_index;
           i < left_end && residual_error_ == Status::kSuccess; ++i) {
        for (size_t j = right_index;
             j < right_end && residual_error_ == Status::kSuccess; ++j) {
          if ((++pair_evals & 1023U) == 0) {
            if (const Status st = Transaction::CheckThreadStatementTimeout();
                st != Status::kSuccess) {
              output_.clear();
              FailWith(st);
              return;
            }
          }
          if (!PairPasses(i, j)) {
            continue;
          }
          matched_left[i - left_index] = 1;
          matched_right[j - right_index] = 1;
          output_.push_back(left_rows_[i] + right_rows_[j]);
        }
      }
      if (residual_error_ != Status::kSuccess) {
        return;
      }
      for (size_t i = left_index; i < left_end; ++i) {
        if (left_outer && matched_left[i - left_index] == 0) {
          emit_padded_left(i);
        }
      }
      for (size_t j = right_index; j < right_end; ++j) {
        if (right_outer && matched_right[j - right_index] == 0) {
          emit_padded_right(right_rows_[j]);
        }
      }
    }
    left_index = left_end;
    right_index = right_end;
  }
  if (left_outer) {
    while (left_index < left_rows_.size()) {
      emit_padded_left(left_index++);
    }
  }
  if (right_outer) {
    while (right_index < right_rows_.size()) {
      emit_padded_right(right_rows_[right_index++]);
    }
  }
}

size_t MergeJoin::NextBatch(DataChunk* destination, size_t max_rows) {
  destination->Reset();
  if (max_rows == 0) {
    return 0;
  }
  try {
    Materialize();
  } catch (const std::bad_alloc&) {
    decltype(left_rows_){}.swap(left_rows_);
    decltype(left_positions_){}.swap(left_positions_);
    decltype(right_rows_){}.swap(right_rows_);
    decltype(output_){}.swap(output_);
    decltype(output_positions_){}.swap(output_positions_);
    materialized_charge_.ReleaseAll();
    FailWith(Status::kMemoryLimitExceeded);
    return 0;
  } catch (const std::exception& e) {
    decltype(left_rows_){}.swap(left_rows_);
    decltype(left_positions_){}.swap(left_positions_);
    decltype(right_rows_){}.swap(right_rows_);
    decltype(output_){}.swap(output_);
    decltype(output_positions_){}.swap(output_positions_);
    materialized_charge_.ReleaseAll();
    FailWith(StatusError(StatusCode::kRuntimeError, e.what()));
    return 0;
  }
  if (GetStatus() != Status::kSuccess) {
    return 0;
  }
  if (residual_error_ != Status::kSuccess) {
    FailWith(residual_error_);
    return 0;
  }
  const bool keep_pos = (kind_ == JoinKind::kSemi || kind_ == JoinKind::kAnti);
  while (destination->Size() < max_rows && output_index_ < output_.size()) {
    const RowPosition rp =
        keep_pos ? output_positions_[output_index_] : RowPosition();
    destination->Append(output_[output_index_], rp);
    ++output_index_;
  }
  return destination->Size();
}

void MergeJoin::Dump(std::ostream& o, int indent) const {
  o << "MergeJoin (sorted keys)";
  o << "\n" << Indent(static_cast<size_t>(indent) + 2);
  left_->Dump(o, indent + 2);
  o << "\n" << Indent(static_cast<size_t>(indent) + 2);
  right_->Dump(o, indent + 2);
}

}  // namespace tinylamb
