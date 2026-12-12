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
  std::optional<std::vector<slot_t>> projection;
  // Borrowed. The set and the compare vector must outlive the scan.
  const std::unordered_set<int64_t>* key_filter = nullptr;
  std::optional<slot_t> key_column = std::nullopt;
  const std::vector<IntegerPeekCompare>* peek_compares = nullptr;
  // Dynamic join filter (common/runtime_filter.hpp) over `key_column`. When
  // set it supersedes `key_filter`: one pre-decode peek decides the exact-set,
  // min/max and Bloom shapes alike. Same lifetime contract -- a raw pointer
  // that must outlive the scan.
  const RuntimeFilterGroup* runtime_filter = nullptr;
  // Comparison domain `runtime_filter` was built over. INT64 and DATE share the
  // int64 bit domain but not the comparison domain, so the pre-decode peek
  // refuses to apply the filter when the scanned column's declared type does
  // not match. kNull means "unknown" and is ACCEPTED ONLY for a group that
  // rejects unconditionally (it compares no values); on any other group an
  // unknown build domain must not be applied to an INT64/DATE column.
  ValueType runtime_filter_type = ValueType::kNull;
  // DML source scans set lock_rows: every occupied slot is write-intent
  // locked BEFORE its row is resolved, so the yielded image is the head
  // version. The head can be this transaction's own uncommitted write.
  // wait_for_write_intent picks AddWriteSet (wait) over
  // TryAddWriteSet (fail fast on a foreign pending intent).
  bool lock_rows = false;
  bool wait_for_write_intent = true;
  // The caller consumes only DecodeNextTypedBatch(). Start at the first
  // physical slot and let the batch decoder resolve visibility and decode.
  bool typed_batches_only = false;
};

}  // namespace tinylamb

#endif  // TINYLAMB_TABLE_SCAN_OPTIONS_HPP
