/** Copyright 2023 KUMAZAKI Hiroki. Licensed under Apache-2.0. */

#include "executor/lookup_join.hpp"

#include <algorithm>
#include <cmath>
#include <cstddef>
#include <memory>
#include <optional>
#include <ostream>
#include <sstream>
#include <utility>
#include <vector>

#include "common/constants.hpp"
#include "common/scope_exit.hpp"
#include "common/status_or.hpp"
#include "executor/detail/expression_eval.hpp"
#include "executor/detail/scan_filter.hpp"
#include "executor/executor_base.hpp"
#include "expression/binary_expression.hpp"
#include "expression/collation.hpp"
#include "expression/rewrite.hpp"
#include "index/index.hpp"
#include "index/index_scan_iterator.hpp"
#include "table/table.hpp"
#include "transaction/transaction.hpp"
#include "type/collation.hpp"
#include "type/value.hpp"

namespace tinylamb {
namespace {

StatusOr<bool> JoinValueCmp(const Value& lhs, const Value& rhs,
                            BinaryOperation op) {
  if (lhs.IsNull() || rhs.IsNull()) {
    return false;
  }
  const StatusOr<Value> result = TryEvaluateBinary(op, lhs, rhs);
  if (!result.HasValue()) {
    // Keys of incomparable types never match, as in a hash join. Any other
    // error, such as a collation conflict, belongs to the query.
    if (lhs.type != rhs.type) {
      return false;
    }
    return result.GetStatus();
  }
  return !result.Value().IsNull() && result.Value().Truthy();
}

Status CheckTimeouts(Transaction& txn) {
  RETURN_IF_FAIL(txn.CheckStatementTimeout());
  return Transaction::CheckThreadStatementTimeout();
}

bool JoinKeyUnmatchable(const Value& v) {
  return relational_detail::ValueContainsUnmatchable(v);
}

bool UsableRangeBound(const Value& v, ValueType key_type) {
  return !v.IsNull() && !JoinKeyUnmatchable(v) && v.type == key_type &&
         (v.type == ValueType::kDate || v.type == ValueType::kTime ||
          v.type == ValueType::kTimestamp || v.type == ValueType::kDatetime ||
          (v.type == ValueType::kInt64 && !v.IsUnsigned()));
}

TransactionManager::IndexReadGuard AcquireLookupJoinReadGuard(
    Transaction& txn, const Index& index,
    TransactionManager::IndexReadGuard guard) {
  return guard.HoldsLock() ? std::move(guard)
                           : txn.AcquireIndexReadGuard(index.Root());
}

}  // namespace

LookupJoin::LookupJoin(Transaction& txn, Executor left,
                       std::vector<slot_t> left_cols, const Table& tbl,
                       const Index& idx, std::vector<slot_t> right_cols,
                       std::optional<size_t> range_position,
                       BinaryOperation range_operation,
                       std::optional<slot_t> second_range_column,
                       std::optional<BinaryOperation> second_range_operation,
                       TransactionManager::IndexReadGuard index_read_guard,
                       JoinKind kind, Expression residual,
                       Schema residual_schema)
    : txn_(txn),
      left_(std::move(left)),
      left_cols_(std::move(left_cols)),
      right_(tbl),
      right_idx_(idx),
      index_read_guard_(
          AcquireLookupJoinReadGuard(txn, idx, std::move(index_read_guard))),
      right_it_(nullptr),
      right_cols_(std::move(right_cols)),
      range_position_(range_position),
      range_operation_(range_operation),
      second_range_column_(second_range_column),
      second_range_operation_(second_range_operation),
      kind_(kind),
      residual_(std::move(residual)),
      residual_conjuncts_(SplitConjuncts(residual_)),
      residual_schema_(std::move(residual_schema)) {
  const bool kind_supported =
      kind_ == JoinKind::kInner || kind_ == JoinKind::kLeftOuter ||
      kind_ == JoinKind::kSemi || kind_ == JoinKind::kAnti;
  CHECK_MSG(kind_supported,
            "LookupJoin supports only INNER, LEFT OUTER, SEMI, and ANTI joins");
  for (size_t i = 0; i < right_cols_.size(); ++i) {
    CHECK_MSG(i < right_idx_.sc_.key_.size(),
              "LookupJoin: probe columns exceed the index key prefix");
    CHECK_MSG(right_cols_[i] < right_.GetSchema().ColumnCount(),
              "LookupJoin: probe columns exceed the index key prefix");
    CHECK_MSG(right_.GetSchema().GetColumn(right_cols_[i]).Name() ==
                  right_.GetSchema().GetColumn(right_idx_.sc_.key_[i]).Name(),
              "LookupJoin: probe columns are not in index key order");
  }
  if (txn_.IndexKeysMayBeStale(right_idx_.Root())) {
    FailWith(Status::kConflicts);
  }
  initial_mutation_epoch_ = txn_.IndexMutationEpoch(right_idx_.Root());
  index_read_guard_ = TransactionManager::IndexReadGuard();
  if (range_position_ && *range_position_ >= left_cols_.size()) {
    range_position_.reset();
  }
  if (!range_position_) {
    second_range_column_.reset();
    second_range_operation_.reset();
  } else {
    const Column& col =
        right_.GetSchema().GetColumn(right_idx_.sc_.key_[*range_position_]);
    range_key_type_ = col.IsUnsigned() ? ValueType::kNull : col.Type();
  }
  at_most_one_ = !range_position_.has_value() &&
                 right_idx_.StoresSingleValue() &&
                 left_cols_.size() == right_idx_.sc_.key_.size();
}

void LookupJoin::BuildSeekRange(const Row& left_key) {
  const size_t prefix =
      std::min(range_position_.value_or(left_key.values_.size()),
               left_key.values_.size());
  size_t seekable = 0;
  while (seekable < prefix && (right_idx_.sc_.KeyCollation(seekable) ==
                                   Collation::kCaseInsensitive ||
                               !HoldsCaseInsensitiveText(left_key[seekable]))) {
    ++seekable;
  }
  widened_probe_ = seekable < prefix;
  begin_key_.assign(
      left_key.values_.begin(),
      left_key.values_.begin() + static_cast<std::ptrdiff_t>(seekable));
  end_key_ = begin_key_;
  if (!range_position_ || widened_probe_) {
    return;
  }
  std::optional<Value> lower, upper;
  const auto place = [&](const Value& bound, BinaryOperation op) {
    if (UsableRangeBound(bound, range_key_type_)) {
      const bool mirrored = op == BinaryOperation::kGreaterThan ||
                            op == BinaryOperation::kGreaterThanEquals;
      (mirrored ? lower : upper) = bound;
    }
  };
  place(left_key[*range_position_], range_operation_);
  if (second_range_operation_) {
    if (std::optional<Value> bound = SecondRangeBound()) {
      place(*bound, *second_range_operation_);
    }
  }
  if (lower) {
    begin_key_.push_back(*lower);
  }
  if (upper) {
    end_key_.push_back(*upper);
  }
}

std::optional<Value> LookupJoin::SecondRangeBound() const {
  if (!second_range_column_ ||
      *second_range_column_ >= hold_left_.values_.size()) {
    return std::nullopt;
  }
  return hold_left_[*second_range_column_];
}

StatusOr<bool> LookupJoin::Matches(const Row& left_key,
                                   const Row& right_row) const {
  if (left_key.values_.size() != right_cols_.size()) {
    return false;
  }
  // As in any conjunction, a FALSE key hides an error raised by another one.
  Status failure = Status::kSuccess;
  const auto rejects = [&](const Value& lhs, const Value& rhs,
                           BinaryOperation op) {
    const StatusOr<bool> matched = JoinValueCmp(lhs, rhs, op);
    if (!matched.HasValue()) {
      if (failure == Status::kSuccess) {
        failure = matched.GetStatus();
      }
      return false;
    }
    return !matched.Value();
  };
  for (size_t i = 0; i < left_key.values_.size(); ++i) {
    const slot_t column = right_cols_[i];
    if (column >= right_row.values_.size()) {
      return false;
    }
    const Value& right_value = right_row[column];
    if (range_position_ && i == *range_position_) {
      if (rejects(right_value, left_key[i], range_operation_)) {
        return false;
      }
      if (second_range_operation_) {
        std::optional<Value> bound = SecondRangeBound();
        if (!bound || rejects(right_value, *bound, *second_range_operation_)) {
          return false;
        }
      }
      continue;
    }
    if (rejects(left_key[i], right_value, BinaryOperation::kEquals)) {
      return false;
    }
  }
  RETURN_IF_FAIL(failure);
  return true;
}

bool LookupJoin::EmitUnmatchedLeft(Row* dst) {
  if (kind_ == JoinKind::kLeftOuter) {
    *dst =
        hold_left_ + Row(std::vector<Value>(right_.GetSchema().ColumnCount()));
  } else {
    *dst = std::move(hold_left_);
  }
  hold_left_.Clear();
  return true;
}

bool LookupJoin::Load() {
  if (GetStatus() != Status::kSuccess) {
    return false;
  }
  const bool emit_unmatched =
      kind_ == JoinKind::kLeftOuter || kind_ == JoinKind::kAnti;
  size_t steps = 0;
  for (;;) {
    if ((steps++ & 255U) == 0) {
      if (const Status ts = CheckTimeouts(txn_); ts != Status::kSuccess) {
        FailWith(ts);
        return false;
      }
    }
    if (left_batch_pos_ >= left_batch_.Size()) {
      left_batch_.Reset();
      left_batch_pos_ = 0;
      // Release L3 before pulling from left_ so an IndexScan child on the same
      // shard is sole owner during its own NextBatch().
      right_it_.reset();
      index_read_guard_ = TransactionManager::IndexReadGuard();
      if (left_->NextBatch(&left_batch_) == 0) {
        hold_left_.Clear();
        hold_left_key_.Clear();
        if (left_->GetStatus() != Status::kSuccess) {
          FailWith(left_->GetStatus());
        }
        return false;
      }
      if (txn_.HasTransactionManager()) {
        index_read_guard_ = txn_.AcquireIndexReadGuard(right_idx_.Root());
        if (!index_read_guard_.HoldsLock() ||
            txn_.IndexMutationEpoch(right_idx_.Root()) !=
                initial_mutation_epoch_ ||
            txn_.IndexKeysMayBeStale(right_idx_.Root())) {
          index_read_guard_ = TransactionManager::IndexReadGuard();
          FailWith(Status::kConflicts);
          return false;
        }
      }
    }
    hold_left_ = left_batch_.RowAt(left_batch_pos_);
    ++left_batch_pos_;
    auto left_key_result = hold_left_.TryExtract(left_cols_);
    if (!left_key_result.HasValue()) {
      FailWith(left_key_result.GetStatus());
      return false;
    }
    hold_left_key_ = left_key_result.MoveValue();
    const Row& left_key = hold_left_key_;
    // SQL's `NULL = NULL` is UNKNOWN, so a NULL equality key can never match;
    // a NaN key has no stable position in the memcomparable order. Both are
    // skipped before any seek (or emitted unmatched for LEFT/ANTI).
    if (std::ranges::any_of(left_key.values_, [](const Value& value) {
          return value.IsNull() || JoinKeyUnmatchable(value);
        })) {
      if (emit_unmatched) {
        left_matched_ = false;
        pending_unmatched_ = true;
        return true;
      }
      continue;
    }
    // The interval probe's second bound never rides in the extracted key: a
    // NULL / NaN bound can never compare TRUE either, so the left row has no
    // matches at all (the same skip/unmatched path as above).
    if (second_range_operation_) {
      std::optional<Value> bound = SecondRangeBound();
      if (!bound) {
        FailWith(
            StatusError(StatusCode::kInvalidArgument,
                        "LookupJoin: second range bound column out of range"));
        return false;
      }
      if (bound->IsNull() || JoinKeyUnmatchable(*bound)) {
        if (emit_unmatched) {
          left_matched_ = false;
          pending_unmatched_ = true;
          return true;
        }
        continue;
      }
    }
    BuildSeekRange(left_key);
    right_it_ = std::make_unique<IndexScanIterator>(right_, right_idx_, txn_,
                                                    begin_key_, end_key_, true,
                                                    false, &index_read_guard_);
    if (right_it_->IsValid()) {
      left_matched_ = false;
      pending_unmatched_ = false;
      return true;
    }
    if (right_it_->GetStatus() != Status::kSuccess) {
      FailWith(right_it_->GetStatus());
      return false;
    }
    if (emit_unmatched) {
      left_matched_ = false;
      pending_unmatched_ = true;
      return true;
    }
  }
}

bool LookupJoin::NextRow(Row* dst) {
  if (!hold_left_.IsValid() && !Load()) {
    return false;
  }
  const bool emit_unmatched =
      kind_ == JoinKind::kLeftOuter || kind_ == JoinKind::kAnti;
  for (;;) {
    if (pending_unmatched_) {
      pending_unmatched_ = false;
      return EmitUnmatchedLeft(dst);
    }
    if (!right_it_->IsValid()) {
      if (right_it_->GetStatus() != Status::kSuccess) {
        return FailWith(right_it_->GetStatus());
      }
      if (!left_matched_ && emit_unmatched) {
        return EmitUnmatchedLeft(dst);
      }
      hold_left_.Clear();
      if (!Load()) {
        return false;
      }
      continue;
    }
    Row right_row = **right_it_;
    if (right_it_->GetStatus() != Status::kSuccess) {
      return FailWith(right_it_->GetStatus());
    }
    if (!right_row.IsValid()) {
      ++*right_it_;
      continue;
    }
    const StatusOr<bool> key_match = Matches(hold_left_key_, right_row);
    if (!key_match.HasValue()) {
      return FailWith(key_match.GetStatus());
    }
    bool matched = key_match.Value();
    if (matched && residual_) {
      const Row combined = hold_left_ + right_row;
      if (kind_ == JoinKind::kInner) {
        const StatusOr<bool> pass =
            relational_detail::EvaluateConjunctsTolerant(
                residual_conjuncts_, [&](const Expression& conjunct) {
                  return conjunct->TryEvaluate(combined, residual_schema_);
                });
        if (!pass.HasValue()) {
          return FailWith(pass.GetStatus());
        }
        matched = pass.Value();
      } else {
        auto eval = residual_->TryEvaluate(combined, residual_schema_);
        if (!eval.HasValue()) {
          return FailWith(eval.GetStatus());
        }
        matched = !eval.Value().IsNull() && eval.Value().Truthy();
      }
    }
    if (matched) {
      left_matched_ = true;
      if (kind_ == JoinKind::kSemi) {
        *dst = std::move(hold_left_);
        hold_left_.Clear();
        return true;
      }
      if (kind_ == JoinKind::kAnti) {
        hold_left_.Clear();
        if (!Load()) {
          return false;
        }
        continue;
      }
      // Only a MATCH short-circuits so widened fallback bounds still scan.
      if (at_most_one_ && !widened_probe_) {
        *dst = hold_left_ + right_row;
        hold_left_.Clear();
        return true;
      }
    }
    ++*right_it_;
    if (!right_it_->IsValid() && right_it_->GetStatus() != Status::kSuccess) {
      return FailWith(right_it_->GetStatus());
    }
    if (matched) {
      *dst = hold_left_ + right_row;
      if (!right_it_->IsValid()) {
        hold_left_.Clear();
      }
      return true;
    }
  }
}

size_t LookupJoin::NextBatch(DataChunk* destination, size_t max_rows) {
  destination->Reset();
  if (!ok() || max_rows == 0) {
    return 0;
  }
  if (const Status ts = CheckTimeouts(txn_); ts != Status::kSuccess) {
    FailWith(ts);
    return 0;
  }
  const bool need_guard =
      !index_read_guard_.HoldsLock() && txn_.HasTransactionManager();
  if (need_guard) {
    index_read_guard_ = txn_.AcquireIndexReadGuard(right_idx_.Root());
    if (!index_read_guard_.HoldsLock() ||
        txn_.IndexMutationEpoch(right_idx_.Root()) != initial_mutation_epoch_ ||
        txn_.IndexKeysMayBeStale(right_idx_.Root())) {
      index_read_guard_ = TransactionManager::IndexReadGuard();
      FailWith(Status::kConflicts);
      return 0;
    }
  }
  const ScopeExit release_on_exit([&] {
    if (need_guard) {
      index_read_guard_ = TransactionManager::IndexReadGuard();
    }
  });
  Row row;
  while (destination->Size() < max_rows && NextRow(&row)) {
    destination->Append(std::move(row));
  }
  return destination->Size();
}

void LookupJoin::Dump(std::ostream& o, int indent) const {
  std::stringstream ss;
  ss << "left: {";
  for (size_t i = 0; i < left_cols_.size(); ++i) {
    if (0 < i) {
      ss << ", ";
    }
    ss << left_cols_[i];
  }
  ss << "} right: with " << right_idx_ << " {";
  for (size_t i = 0; i < right_cols_.size(); ++i) {
    if (0 < i) {
      ss << ", ";
    }
    ss << right_cols_[i];
    if (range_position_ && i == *range_position_) {
      ss << ' ' << ToString(range_operation_);
    }
  }
  ss << "}";
  if (at_most_one_) {
    // Auditable in logs: the probe is a point lookup on a single-value unique
    // key, so the cursor steps the outer side on the first match instead of
    // walking on.
    ss << " at-most-one";
  }
  if (kind_ == JoinKind::kLeftOuter) {
    ss << " kind=LEFT";
  } else if (kind_ == JoinKind::kSemi) {
    ss << " kind=SEMI";
  } else if (kind_ == JoinKind::kAnti) {
    ss << " kind=ANTI";
  }
  o << "LookupJoin: " << ss.str() << "\n"
    << Indent(static_cast<size_t>(indent) + 2);
  left_->Dump(o, indent + 2);
  o << "\n" << Indent(static_cast<size_t>(indent) + 2) << right_.GetSchema();
}
}  // namespace tinylamb
