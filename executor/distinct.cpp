/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "executor/distinct.hpp"

#include <cstddef>
#include <ostream>
#include <string>
#include <utility>
#include <vector>

#include "common/constants.hpp"
#include "common/hash.hpp"
#include "common/status_or.hpp"
#include "page/row_position.hpp"
#include "transaction/transaction.hpp"
#include "type/collation.hpp"
#include "type/interval.hpp"
#include "type/row.hpp"
#include "type/value.hpp"
#include "type/value_type.hpp"

namespace tinylamb {
namespace {

// DISTINCT collapses rows that are equal under SQL ordering semantics via
// EqualUnderCollation (type/collation.hpp): all NaNs compare equal (GoogleSQL
// groups every NaN into a single result row), -0.0 equals +0.0, floating point
// comparison is exact rather than within an epsilon, interval-shaped VARCHAR
// text compares by parsed interval value, and case-insensitive VARCHARs fold
// before comparing.
bool DistinctEquals(const Row& a, const Row& b) {
  if (a.values_.size() != b.values_.size()) {
    return false;
  }
  for (size_t i = 0; i < a.values_.size(); ++i) {
    // One peer rule for DISTINCT and ORDER BY: NaN collapses, -0.0 equals
    // +0.0, interval-equivalent text matches, and a case-insensitive VARCHAR
    // pair is equal once folded (type/collation.hpp).
    if (!EqualUnderCollation(a[i], b[i])) {
      return false;
    }
  }
  return true;
}

}  // namespace

bool DistinctRowEqual::operator()(const Row& left, const Row& right) const {
  return DistinctEquals(left, right);
}

size_t DistinctRowHash::operator()(const Row& row) const {
  size_t seed = row.values_.size();
  for (const Value& value : row.values_) {
    size_t h = 0;
    if (value.type == ValueType::kVarChar && !value.IsNull() &&
        value.IsInterval()) {
      // EqualUnderCollation compares interval-shaped text by its parsed
      // value ('1 day' == '24 hour'), so raw text hashing would split equal
      // peers into different buckets. Hash the canonical components instead.
      const auto parsed = IntervalValue::TryParse(value.value.varchar_value);
      if (parsed.HasValue()) {
        size_t seed2 = 0;
        for (const int64_t part : {parsed.Value().months, parsed.Value().days,
                                   parsed.Value().nanos}) {
          seed2 = HashCombine64(seed2, std::hash<int64_t>{}(part));
        }
        h = seed2;
      } else {
        h = std::hash<Value>{}(value);
      }
    } else if (value.type == ValueType::kVarChar && !value.IsNull()) {
      // Fold every text cell, tagged or not: one CI-tagged side is enough
      // for EqualUnderCollation to compare folded text, so both peers must
      // land in the same bucket. Equal binary text still hashes equally.
      h = HashFoldedForCollation(value.value.varchar_value);
    } else {
      h = std::hash<Value>{}(value);
    }
    seed = HashCombine64(seed, h);
  }
  return seed;
}

size_t DistinctExecutor::NextBatch(DataChunk* destination, size_t max_rows) {
  destination->Reset();
  if (!ok()) {
    return 0;
  }
  while (destination->Size() < max_rows) {
    if ((input_rows_ & 4095U) == 0) {
      if (const Status ts = Transaction::CheckThreadStatementTimeout();
          ts != Status::kSuccess) {
        FailWith(ts);
        destination->Reset();
        return 0;
      }
    }
    if (input_offset_ >= input_batch_.Size()) {
      if (const Status ts = Transaction::CheckThreadStatementTimeout();
          ts != Status::kSuccess) {
        FailWith(ts);
        destination->Reset();
        return 0;
      }
      input_offset_ = 0;
      if (source_->NextBatch(&input_batch_) == 0) {
        if (FailWithChildOf(*source_)) {
          destination->Reset();
          return 0;
        }
        break;
      }
    }
    Row row = input_batch_.RowAt(input_offset_);
    const RowPosition position = input_batch_.PositionAt(input_offset_);
    ++input_offset_;
    ++input_rows_;
    if (distinct_on_.empty() && key_cols_.empty()) {
      const auto [it, inserted] = seen_.insert(std::move(row));
      if (inserted) {
        const size_t entry_bytes =
            EstimateRowBytesFast(*it) + (sizeof(void*) * 2);
        if (!charge_.TryAdd(entry_bytes)) {
          seen_.erase(it);
          FailWith(StatusError(StatusCode::kMemoryLimitExceeded,
                               "DistinctExecutor exceeds query memory budget"));
          destination->Reset();
          return 0;
        }
        destination->Append(*it, position);
      }
    } else {
      Row current_keys;
      if (!distinct_on_.empty()) {
        current_keys.values_.reserve(distinct_on_.size());
        for (const auto& expr : distinct_on_) {
          StatusOr<Value> key = expr->TryEvaluate(row, schema_);
          if (!key.HasValue()) {
            FailWith(key.GetStatus());
            destination->Reset();
            return 0;
          }
          current_keys.values_.push_back(key.MoveValue());
        }
      } else {
        current_keys.values_.reserve(key_cols_.size());
        for (slot_t c : key_cols_) {
          // A positional key outside the input row is a plan error, not a
          // NULL key: substituting Value() would fold unrelated rows together
          // and silently lose DISTINCT results.
          if (static_cast<size_t>(c) >= row.Count()) {
            FailWith(StatusError(StatusCode::kInvalidArgument,
                                 "DISTINCT key column out of range"));
            destination->Reset();
            return 0;
          }
          current_keys.values_.push_back(row[static_cast<size_t>(c)]);
        }
      }
      const auto [it, inserted] = seen_keys_.insert(std::move(current_keys));
      if (inserted) {
        const size_t entry_bytes =
            EstimateRowBytesFast(*it) + (sizeof(void*) * 2);
        if (!charge_.TryAdd(entry_bytes)) {
          seen_keys_.erase(it);
          FailWith(StatusError(StatusCode::kMemoryLimitExceeded,
                               "DistinctExecutor exceeds query memory budget"));
          destination->Reset();
          return 0;
        }
        destination->Append(std::move(row), position);
      }
    }
  }
  emitted_rows_ += destination->Size();
  return destination->Size();
}

void DistinctExecutor::Dump(std::ostream& output, int indent) const {
  // T1793: the historical line was the bare node name (a "profile" without
  // any rows).  Measured counters join only after a drain, matching the
  // Selection::DumpHeader rows_seen_ contract.
  output << "HashDistinct";
  if (input_rows_ > 0 || emitted_rows_ > 0) {
    output << " (input_rows=" << input_rows_
           << ", output_rows=" << emitted_rows_ << ")";
  }
  output << "\n" << Indent(static_cast<size_t>(indent) + 2);
  source_->Dump(output, indent + 2);
}

size_t SortDistinctExecutor::NextBatch(DataChunk* destination,
                                       size_t max_rows) {
  if (!ok()) {
    return 0;
  }
  destination->Reset();
  while (destination->Size() < max_rows) {
    if ((input_rows_ & 4095U) == 0) {
      if (const Status ts = Transaction::CheckThreadStatementTimeout();
          ts != Status::kSuccess) {
        FailWith(ts);
        destination->Reset();
        return 0;
      }
    }
    if (input_offset_ >= input_batch_.Size()) {
      if (const Status ts = Transaction::CheckThreadStatementTimeout();
          ts != Status::kSuccess) {
        FailWith(ts);
        destination->Reset();
        return 0;
      }
      input_offset_ = 0;
      if (source_->NextBatch(&input_batch_) == 0) {
        FailWithChildOf(*source_);
        break;
      }
    }
    Row row = input_batch_.RowAt(input_offset_);
    const RowPosition position = input_batch_.PositionAt(input_offset_);
    ++input_offset_;
    ++input_rows_;
    if (have_previous_ && DistinctEquals(previous_, row)) {
      continue;
    }
    previous_ = row;
    have_previous_ = true;
    destination->Append(std::move(row), position);
  }
  emitted_rows_ += destination->Size();
  return destination->Size();
}

void SortDistinctExecutor::Dump(std::ostream& output, int indent) const {
  // T1793: see DistinctExecutor::Dump.
  output << "SortDistinct";
  if (input_rows_ > 0 || emitted_rows_ > 0) {
    output << " (input_rows=" << input_rows_
           << ", output_rows=" << emitted_rows_ << ")";
  }
  output << "\n" << Indent(static_cast<size_t>(indent) + 2);
  source_->Dump(output, indent + 2);
}
}  // namespace tinylamb
