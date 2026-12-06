/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#ifndef TINYLAMB_EXECUTOR_DETAIL_SCAN_TUPLE_FILTER_HPP
#define TINYLAMB_EXECUTOR_DETAIL_SCAN_TUPLE_FILTER_HPP

#include <array>
#include <bit>
#include <cstring>
#include <memory>
#include <span>
#include <string>
#include <string_view>
#include <vector>

#include "common/runtime_filter.hpp"
#include "executor/detail/relation.hpp"
#include "table/lstable_bridge.hpp"

namespace tinylamb::relational_detail {

// A necessary match domain, never a substitute for the join. Bound to the
// immutable scan image used to prove that pruning whole groups cannot hide
// evaluation errors. A changed/unavailable image must ignore this filter.
struct ScanTupleFilter {
  static constexpr size_t kMaxColumns = 8;

  std::shared_ptr<QueryMemoryCharge> charge;
  std::string source;
  std::shared_ptr<const LSTableStore> store;
  std::vector<slot_t> columns;
  std::vector<ValueType> column_types;
  std::shared_ptr<const BloomRuntimeFilter> bloom;

  static uint64_t HashIntKey(int64_t value) noexcept {
    return BloomRuntimeFilter::Hash(value, 0);
  }

  static uint64_t HashStringKey(std::string_view key) noexcept {
    constexpr uint64_t kMul = 0xc6a4a7935bd1e995ULL;
    uint64_t h = 14695981039346656037ULL ^ (key.size() * kMul);
    const char* p = key.data();
    size_t n = key.size();
    while (n >= 8) {
      uint64_t w = 0;
      std::memcpy(&w, p, sizeof(w));
      w *= kMul;
      w ^= w >> 47;
      w *= kMul;
      h ^= w;
      h *= kMul;
      p += 8;
      n -= 8;
    }
    if (n > 0) {
      uint64_t tail = 0;
      for (size_t i = 0; i < n; ++i) {
        tail |= static_cast<uint64_t>(static_cast<unsigned char>(p[i]))
                << (i * 8);
      }
      tail *= kMul;
      tail ^= tail >> 47;
      tail *= kMul;
      h ^= tail;
      h *= kMul;
    }
    h ^= h >> 47;
    h *= kMul;
    h ^= h >> 47;
    return h;
  }

  static int64_t FingerprintHashes(std::span<const uint64_t> hashes) noexcept {
    uint64_t hash = 0x9e3779b97f4a7c15ULL;
    for (uint64_t h : hashes) {
      hash ^= h;
      hash *= 0x100000001b3ULL;
    }
    return std::bit_cast<int64_t>(hash);
  }

  static int64_t Fingerprint(std::span<const int64_t> values) noexcept {
    uint64_t hash = 0x9e3779b97f4a7c15ULL;
    for (int64_t value : values) {
      hash ^= HashIntKey(value);
      hash *= 0x100000001b3ULL;
    }
    return std::bit_cast<int64_t>(hash);
  }

  [[nodiscard]] bool Reject(const LSTablePageBlock& block, size_t row) const {
    if (!bloom || columns.empty() || columns.size() > kMaxColumns) {
      return false;
    }
    if (!column_types.empty() && column_types.size() != columns.size()) {
      return false;
    }
    std::array<uint64_t, kMaxColumns> hashes{};
    // Validate the complete domain before rejecting even a NULL key.
    for (size_t i = 0; i < columns.size(); ++i) {
      const slot_t column = columns[i];
      if (column >= block.columns.size()) {
        return false;
      }
      const LSTableColumnBlock& blk_col = block.columns[column];
      const ValueType expected =
          column_types.empty() ? ValueType::kInt64 : column_types[i];
      if (blk_col.type != expected) {
        return false;
      }
      if (expected == ValueType::kInt64) {
        if (blk_col.is_unsigned) {
          return false;
        }
      } else if (expected != ValueType::kDate &&
                 expected != ValueType::kVarChar) {
        return false;
      }
    }
    for (size_t i = 0; i < columns.size(); ++i) {
      const auto& column = block.columns[columns[i]];
      if (column.IsNull(row)) {
        // NULL cannot match an equality key but may be an outer-join
        // unmatched row; keep it and let the join operator decide.
        return false;
      }
      if (column.type == ValueType::kVarChar) {
        hashes[i] = HashStringKey(column.VarcharAt(row));
      } else {
        hashes[i] = HashIntKey(column.IntAt(row));
      }
    }
    return bloom->Reject(
        FingerprintHashes(std::span(hashes).first(columns.size())));
  }
};

}  // namespace tinylamb::relational_detail
#endif
