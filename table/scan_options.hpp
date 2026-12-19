/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#ifndef TINYLAMB_TABLE_SCAN_OPTIONS_HPP
#define TINYLAMB_TABLE_SCAN_OPTIONS_HPP

#include <optional>
#include <unordered_set>
#include <vector>

#include "common/constants.hpp"
#include "table/full_scan_iterator.hpp"

namespace tinylamb {

struct TableScanOptions {
  std::optional<std::vector<slot_t>> projection = std::nullopt;
  const std::unordered_set<int64_t>* key_filter = nullptr;
  std::optional<slot_t> key_column = std::nullopt;
  const std::vector<IntegerPeekCompare>* peek_compares = nullptr;
  // Supersedes `key_filter`; caller guarantees group outlives the scan.
  const RuntimeFilterGroup* runtime_filter = nullptr;
  // kNull is accepted only for a group that rejects unconditionally.
  ValueType runtime_filter_type = ValueType::kNull;
  bool lock_rows = false;
  bool wait_for_write_intent = true;
  bool typed_batches_only = false;
  // The query grant must outlive the scan.
  QueryMemoryGrant* grant = nullptr;
};

}  // namespace tinylamb

#endif  // TINYLAMB_TABLE_SCAN_OPTIONS_HPP
