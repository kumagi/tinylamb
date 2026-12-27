/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "executor/detail/work_table_index.hpp"

#include <functional>
#include <utility>

#include "common/hash.hpp"
#include "executor/detail/expression_eval.hpp"
#include "type/collation.hpp"
#include "type/value.hpp"

namespace tinylamb::relational_detail {

bool WorkTableRowEqual::operator()(const Row& left, const Row& right) const {
  if (left.values_.size() != right.values_.size()) {
    return false;
  }
  for (size_t i = 0; i < left.values_.size(); ++i) {
    // NULL equals NULL, NaN collapses, -0.0 equals +0.0, and each VARCHAR folds
    // only by its own `und:ci` tag (matching CanonicalDistinctValue / DISTINCT
    // / GROUP BY — an untagged 'X' never collapses into `und:ci` 'x').
    const Value& lv = left.values_[i];
    const Value& rv = right.values_[i];
    if (lv.type == ValueType::kVarChar && rv.type == ValueType::kVarChar) {
      if (CompareFoldedVarChar(
              lv.value.varchar_value,
              CollationOf(lv) == Collation::kCaseInsensitive && !lv.IsJson(),
              rv.value.varchar_value,
              CollationOf(rv) == Collation::kCaseInsensitive && !rv.IsJson()) !=
          0) {
        return false;
      }
      continue;
    }
    if (CanonicalDistinctValue(lv) != CanonicalDistinctValue(rv)) {
      return false;
    }
  }
  return true;
}

size_t WorkTableRowHash::operator()(const Row& row) const {
  uint64_t hash = HashNull64();
  for (const Value& value : row.values_) {
    uint64_t h = 0;
    if (value.type == ValueType::kVarChar && !value.IsNull()) {
      // Fold all text cells so CI-tagged and untagged peers land in one bucket.
      h = HashFoldedForCollation(value.value.varchar_value);
    } else {
      h = std::hash<Value>()(CanonicalDistinctValue(value));
    }
    hash = HashCombine64(hash, h);
  }
  return static_cast<size_t>(HashUint64(hash));
}

WorkTableIndexCounters& WorkTableIndexStats() {
  static WorkTableIndexCounters counters;
  return counters;
}

WorkTableIndex::WorkTableIndex(WorkTableIndex&& other) noexcept
    : count_stats_(other.count_stats_),
      local_inserts_(std::exchange(other.local_inserts_, 0)),
      local_duplicates_(std::exchange(other.local_duplicates_, 0)),
      rows_(std::move(other.rows_)) {}

WorkTableIndex& WorkTableIndex::operator=(WorkTableIndex&& other) noexcept {
  if (this != &other) {
    FlushStats();
    count_stats_ = other.count_stats_;
    local_inserts_ = std::exchange(other.local_inserts_, 0);
    local_duplicates_ = std::exchange(other.local_duplicates_, 0);
    rows_ = std::move(other.rows_);
  }
  return *this;
}

WorkTableIndex::~WorkTableIndex() noexcept { FlushStats(); }

void WorkTableIndex::FlushStats() noexcept {
  if (!count_stats_ || (local_inserts_ == 0 && local_duplicates_ == 0)) {
    return;
  }
  WorkTableIndexCounters& counters = WorkTableIndexStats();
  if (local_inserts_ != 0) {
    counters.inserts.fetch_add(std::exchange(local_inserts_, 0),
                               std::memory_order_relaxed);
  }
  if (local_duplicates_ != 0) {
    counters.duplicates.fetch_add(std::exchange(local_duplicates_, 0),
                                  std::memory_order_relaxed);
  }
}

bool WorkTableIndex::Insert(const Row& row) {
  const auto [it, inserted] = rows_.insert(row);
  (void)it;
  if (count_stats_) {
    ++local_inserts_;
    if (!inserted) {
      ++local_duplicates_;
    }
  }
  return inserted;
}

bool WorkTableIndex::Contains(const Row& row) const {
  return rows_.contains(row);
}

}  // namespace tinylamb::relational_detail
