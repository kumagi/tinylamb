/**
 * Copyright 2023 KUMAZAKI Hiroki
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

#ifndef TINYLAMB_FULL_SCAN_ITERATOR_HPP
#define TINYLAMB_FULL_SCAN_ITERATOR_HPP
#include <cstdint>
#include <memory>
#include <optional>
#include <span>
#include <unordered_set>
#include <vector>

#include "common/constants.hpp"
#include "common/incarnation.hpp"
#include "common/runtime_filter.hpp"
#include "page/out_of_line_store.hpp"
#include "page/page_ref.hpp"
#include "page/row_position.hpp"
#include "table/iterator_base.hpp"
#include "type/row.hpp"

namespace tinylamb {
class Table;
class TlcsFile;
class Transaction;
struct LSTableColumnBlock;
struct LSTableLazyTransient;
struct LSTablePageBlock;
struct LSTableStore;

// Pre-decode reject for INT64/DATE `column <cmp> constant` (full schema index).
struct IntegerPeekCompare {
  slot_t column{0};
  BinaryOperation op{BinaryOperation::kEquals};
  int64_t constant{0};
  // Lets scan iterators compare their compiled residual predicates without
  // opening a hand-written field-by-field loop.
  bool operator==(const IntegerPeekCompare&) const = default;
};

// Block-level zone-map reject for binary-collated, non-interval, non-timestamp
// VARCHAR `column <op> constant` (or literal-prefix `LIKE`) in full schema
// index. Callers must keep the exact residual filter for surviving blocks.
struct VarcharPeekCompare {
  slot_t column{0};
  BinaryOperation op{BinaryOperation::kEquals};
  std::string constant;
  bool operator==(const VarcharPeekCompare&) const = default;
};

[[nodiscard]] inline bool MatchIntegerCompare(int64_t left, BinaryOperation op,
                                              int64_t right,
                                              bool left_unsigned = false) {
  if (left_unsigned) {
    // The column stores the uint64 payload in an int64 cell. SQL comparison
    // against a signed integer keeps negative constants below every unsigned
    // value, then compares non-negative constants in the unsigned domain.
    if (right < 0) {
      switch (op) {
        case BinaryOperation::kEquals:
          return false;
        case BinaryOperation::kNotEquals:
          return true;
        case BinaryOperation::kLessThan:
        case BinaryOperation::kLessThanEquals:
          return false;
        case BinaryOperation::kGreaterThan:
        case BinaryOperation::kGreaterThanEquals:
          return true;
        default:
          return false;
      }
    }
    const auto unsigned_left = static_cast<uint64_t>(left);
    const auto unsigned_right = static_cast<uint64_t>(right);
    switch (op) {
      case BinaryOperation::kEquals:
        return unsigned_left == unsigned_right;
      case BinaryOperation::kNotEquals:
        return unsigned_left != unsigned_right;
      case BinaryOperation::kLessThan:
        return unsigned_left < unsigned_right;
      case BinaryOperation::kLessThanEquals:
        return unsigned_left <= unsigned_right;
      case BinaryOperation::kGreaterThan:
        return unsigned_left > unsigned_right;
      case BinaryOperation::kGreaterThanEquals:
        return unsigned_left >= unsigned_right;
      default:
        return false;
    }
  }
  switch (op) {
    case BinaryOperation::kEquals:
      return left == right;
    case BinaryOperation::kNotEquals:
      return left != right;
    case BinaryOperation::kLessThan:
      return left < right;
    case BinaryOperation::kLessThanEquals:
      return left <= right;
    case BinaryOperation::kGreaterThan:
      return left > right;
    case BinaryOperation::kGreaterThanEquals:
      return left >= right;
    default:
      return false;
  }
}

// Schema-typed row batch decoded straight from page images: fixed-width
// payloads land in `cells` (DOUBLE bit-cast through int64), VARCHAR bytes in
// per-slot byte arenas with per-row end offsets, one null byte per cell.
// Consumed by the executor's cache-fill fold so the hot scan path never
// constructs a Value per cell; `slot_types`/`slot_unsigned` mirror the
// projected schema so raw payloads can be turned into canonical Values only
// where the fold needs them (new group keys, materialized rows).
struct TypedCellBatch {
  size_t stride{0};
  std::vector<ValueType> slot_types;
  std::vector<bool> slot_unsigned;
  std::vector<int64_t> cells;                       // rows * stride payloads
  std::vector<uint8_t> nulls;                       // rows * stride bytes
  std::vector<std::vector<uint8_t>> varchar_bytes;  // per VARCHAR slot
  // Per VARCHAR slot, exactly one cumulative end offset per decoded row
  // (no extra sentinel): Varchar(row) uses ends[row-1] as the begin offset,
  // and ends[row] holds the final row's end. Do not index ends[rows].
  std::vector<std::vector<uint32_t>> varchar_ends;
  size_t rows{0};
  // Opt-in tuple identity for consumers such as TopN; plain folds pay no
  // position-buffer allocation or writes.
  bool capture_positions{false};
  std::vector<RowPosition> positions;

  void Configure(size_t stride_in, std::vector<ValueType> types,
                 std::vector<bool> unsigned_flags) {
    stride = stride_in;
    slot_types = std::move(types);
    slot_unsigned = std::move(unsigned_flags);
    varchar_bytes.clear();
    varchar_ends.clear();
    for (const ValueType type : slot_types) {
      if (type == ValueType::kVarChar || type == ValueType::kBytes) {
        varchar_bytes.emplace_back();
        varchar_ends.emplace_back();
      }
    }
  }
  // Drops decoded rows, keeps capacity and the schema description.  cells/
  // nulls keep their sticky full-batch size (see DecodeNextTypedBatch): the
  // decode writes every cell a consumer can reach for rows < `rows`, and
  // readers null-check (or use the varchar arenas) before touching a cell,
  // so stale payloads beyond `rows` are never observable.
  void Reset() {
    rows = 0;
    positions.clear();
    for (auto& ends : varchar_ends) {
      ends.clear();
    }
    for (auto& bytes : varchar_bytes) {
      bytes.clear();
    }
  }
  // Varchar cell (row, varchar ordinal among VARCHAR slots). Callers hold the
  // batch alive while consuming views. Unavailable cells return an empty view.
  [[nodiscard]] std::string_view Varchar(size_t row,
                                         size_t varchar_slot) const {
    if (row >= rows || varchar_slot >= varchar_ends.size() ||
        varchar_slot >= varchar_bytes.size()) {
      return {};
    }
    const auto& ends = varchar_ends[varchar_slot];
    const auto& bytes = varchar_bytes[varchar_slot];
    if (row >= ends.size()) {
      return {};
    }
    const uint32_t begin = row == 0 ? 0U : ends[row - 1];
    const uint32_t end = ends[row];
    if (begin >= end || end > bytes.size()) {
      return {};
    }
    return {reinterpret_cast<const char*>(bytes.data()) + begin, end - begin};
  }
};

// Full scan over a table's row-page chain (or an explicit page list).
//
// Visibility contract: rows are served through Transaction::ReadVersion so
// every snapshot sees its own MVCC version.  Read-only transactions may skip
// that path per page when the page carries no version chain (see
// PhysicalReadEligible in full_scan_iterator.cpp): a mutator registers its
// write set -- creating the chain -- before it can touch page bytes, so a
// chain-free page's image is a committed state, and GC erases a chain only
// once no active snapshot needs anything older than the physical image.
// Pages with chains fall back to ReadVersion as before.
//
// Lifetime contract: table_ and txn_ must outlive the iterator. If
// key_filter_ / runtime_filter_ / extra runtime filter groups /
// peek_compares_ are supplied, those objects must also outlive the iterator --
// they are held as raw pointers, so passing the address of a temporary is a
// dangling-pointer bug. Rows handed out via
// operator* own their data and stay valid after the iterator's page latch is
// dropped.
// Each worker has its own cursor. Dereferencing a cursor may materialize its
// current row, so operations on the same cursor must be serialized.
class FullScanIterator : public IteratorBase {
 public:
  // Non-copyable by design: instances are owned by smart pointers and
  // referenced by raw pointers throughout the executor/graph object web.
  FullScanIterator(const FullScanIterator&) = delete;
  FullScanIterator& operator=(const FullScanIterator&) = delete;
  FullScanIterator(FullScanIterator&&) = delete;
  FullScanIterator& operator=(FullScanIterator&&) = delete;
  ~FullScanIterator() override;
  bool operator==(const FullScanIterator& rhs) const {
    return table_ == rhs.table_ && txn_ == rhs.txn_ && pos_ == rhs.pos_ &&
           projection_ == rhs.projection_ && pages_ == rhs.pages_ &&
           page_index_ == rhs.page_index_ && key_filter_ == rhs.key_filter_ &&
           key_column_ == rhs.key_column_ &&
           peek_compares_ == rhs.peek_compares_ &&
           varchar_peek_compares_ == rhs.varchar_peek_compares_ &&
           runtime_filter_ == rhs.runtime_filter_ &&
           runtime_filter_column_ == rhs.runtime_filter_column_ &&
           runtime_filter_type_ == rhs.runtime_filter_type_ &&
           extra_runtime_filters_ == rhs.extra_runtime_filters_ &&
           varchar_runtime_filters_ == rhs.varchar_runtime_filters_ &&
           composite_runtime_filters_ == rhs.composite_runtime_filters_ &&
           status_ == rhs.status_ && lock_rows_ == rhs.lock_rows_ &&
           wait_for_write_intent_ == rhs.wait_for_write_intent_;
  }

  bool operator!=(const FullScanIterator& rhs) const {
    return !(operator==(rhs));
  }

  [[nodiscard]] bool IsValid() const override;
  [[nodiscard]] Status GetStatus() const override { return status_; }
  [[nodiscard]] RowPosition Position() const override { return pos_; }
  // Dynamic join filter, installed after construction and before the scan has
  // produced its first row (IteratorBase::SetRuntimeFilter).
  void SetRuntimeFilter(const RuntimeFilterGroup* group, slot_t column,
                        ValueType type) override;
  void AddExtraRuntimeFilter(const RuntimeFilterGroup* group, slot_t column,
                             ValueType type) override;
  void AddVarcharRuntimeFilter(const RuntimeFilterGroup* group,
                               slot_t column) override;
  [[nodiscard]] bool EnforcesVarcharRuntimeFilters() const noexcept override;
  void AddCompositeRuntimeFilter(
      const RuntimeFilterGroup* group, const std::vector<slot_t>& columns,
      const std::vector<uint8_t>& case_insensitive) override;
  [[nodiscard]] bool EnforcesCompositeRuntimeFilters() const noexcept override;
  // Borrowed. The vector must outlive the scan. Applies block-level VARCHAR
  // zone-map pruning on TLCS stub pages for binary-collated, non-interval,
  // non-timestamp VARCHAR columns (collated, interval, or timestamp-like
  // comparisons are conservatively skipped); callers must still evaluate the
  // exact residual predicate on surviving rows.
  void SetVarcharPeekCompares(const std::vector<VarcharPeekCompare>* peeks);

  struct MaterializeTelemetry {
    uint64_t materialized_rows{0};
    uint64_t materialized_varchar_bytes{0};
  };
  static void ResetMaterializeTelemetry() noexcept;
  [[nodiscard]] static MaterializeTelemetry GetMaterializeTelemetry() noexcept;
  IteratorBase& operator++() override;
  IteratorBase& operator--() override;
  void DropPageLatch() override;
  const Row& operator*() const override;
  Row& operator*() override;
  size_t DecodeNextTypedBatch(TypedCellBatch* batch, size_t max_rows) override;
  void Dump(std::ostream& o, int indent) const override;

 private:
  friend class Table;
  friend class FullScan;
  friend class
      FullScanIteratorTest_EqualityComparesVarcharAndCompositeRuntimeFilters_Test;
  FullScanIterator(
      const Table* table, Transaction* txn,
      std::optional<std::vector<slot_t>> projection = std::nullopt,
      const std::unordered_set<int64_t>* key_filter = nullptr,
      std::optional<slot_t> key_column = std::nullopt,
      const std::vector<IntegerPeekCompare>* peek_compares = nullptr,
      bool lock_rows = false, bool wait_for_write_intent = true,
      const RuntimeFilterGroup* runtime_filter = nullptr,
      ValueType runtime_filter_type = ValueType::kNull,
      bool typed_batches_only = false);
  FullScanIterator(
      const Table* table, Transaction* txn, std::vector<page_id_t> pages,
      std::optional<std::vector<slot_t>> projection,
      const std::unordered_set<int64_t>* key_filter = nullptr,
      std::optional<slot_t> key_column = std::nullopt,
      const std::vector<IntegerPeekCompare>* peek_compares = nullptr,
      const RuntimeFilterGroup* runtime_filter = nullptr,
      ValueType runtime_filter_type = ValueType::kNull);

  // Soundness gate for the pre-decode peek: a group is only applied when the
  // scanned column is INT64/DATE and shares the filter's comparison domain.
  [[nodiscard]] const RuntimeFilterGroup* AcceptsColumn(
      const RuntimeFilterGroup* group, std::optional<slot_t> column,
      ValueType type) const;
  void DeserializeCurrent(std::string_view row);
  // Lazily builds (and caches) the row-path decode plan for this scan's
  // projection; nullptr when the projection is malformed.
  [[nodiscard]] const RowDecodePlan* RowPlan();
  // Pre-decode integer peeks: combine fixed-width spans once per schema,
  // walking only variable-width cells for rows without a null bitmap.
  // Bitmap rows keep the canonical column walk.
  struct PlannedPeek {
    struct VariableSkip {
      ValueType type{ValueType::kNull};
      uint32_t fixed_after{0};
    };
    bool valid{false};
    slot_t column{0};
    slot_t stored_count{0};
    uint32_t offset{0};  // payload-relative
    std::vector<VariableSkip> variable_skips;
  };
  [[nodiscard]] PlannedPeek BuildPeek(slot_t column) const;
  // Direct planned peek; kNull = NULL value, kError = corrupt image (same
  // contract as Row::TryPeekInteger). kFallback signals a bitmap row: caller
  // retries via Row::TryPeekInteger. A corrupt column count is reported as
  // kError, not kNull, so filtered and unfiltered scans share the same
  // kCorrupt channel. kError carries the decode failure as a Status so a
  // corrupt image never escapes as a C++ exception across a StatusOr
  // boundary.
  struct PeekOutcome {
    enum class Kind : uint8_t {
      kValue,
      kNull,
      kFallback,
      kError
    } kind{Kind::kNull};
    int64_t value{0};
    Status status{Status::kSuccess};
  };
  [[nodiscard]] static PeekOutcome PeekIntegerPlanned(const PlannedPeek& peek,
                                                      std::string_view row);
  [[nodiscard]] int64_t PeekCompareValue(const PlannedPeek& peek,
                                         const char* row) const;
  [[nodiscard]] StatusOr<bool> PassesPeekFilters(std::string_view row);
  [[nodiscard]] StatusOr<bool> PassesExtraRuntimeFilters(std::string_view row);
  // Resolves the next visible row image (the SeekVisibleRow ladder), leaving
  // pos_ ON the returned row (operator++ advances past it); nullopt at
  // exhaustion or on a latched failure.
  [[nodiscard]] std::optional<std::string_view> NextVisibleImage();
  void SeekVisibleRow();
  void ReseekWithRuntimeFilters();
  template <typename ColResolver>
  [[nodiscard]] bool MatchColumnarRow(uint32_t row,
                                      ColResolver&& resolve_col) const noexcept;
  template <typename ColResolver>
  void MaterializeColumnarRow(std::span<const slot_t> cols, uint32_t row,
                              ColResolver&& resolve_col) const;
  template <typename ColResolver, typename SingleByteFn>
  [[nodiscard]] bool EmitColumnarDense(TypedCellBatch* batch,
                                       size_t count_offset, uint32_t r0,
                                       size_t take, ColResolver&& resolve_col,
                                       SingleByteFn&& single_byte_fn);
  template <typename ColResolver, typename SingleByteFn>
  [[nodiscard]] bool EmitColumnarSparse(
      TypedCellBatch* batch, size_t count_offset, const uint32_t* match_rows,
      size_t n_match, ColResolver&& resolve_col, SingleByteFn&& single_byte_fn);
  template <typename ColResolver, typename PosFn>
  [[nodiscard]] bool EmitColumnarRowAt(TypedCellBatch* batch, size_t count_idx,
                                       uint32_t row, ColResolver&& resolve_col,
                                       PosFn&& pos_fn);
  size_t FillExtraZoneMaps(
      std::array<std::pair<slot_t, const RuntimeFilterGroup*>, 8>* out)
      const noexcept;
  [[nodiscard]] bool TryInitLSTableScan();
  [[nodiscard]] const LSTablePageBlock* CurrentLSTableBlock() const noexcept;
  [[nodiscard]] size_t LSTableBlockIndex(
      const LSTablePageBlock* blk) const noexcept;
  void ResetLSTableLazyCache(size_t bi = SIZE_MAX) const noexcept;
  [[nodiscard]] const LSTableColumnBlock* ResolveLSTableColumn(
      size_t bi, slot_t col) const;
  [[nodiscard]] bool ResolveLSTableColumns(size_t bi,
                                           std::span<const slot_t> cols) const;
  [[nodiscard]] bool ResolveLSTableFilterColumns(size_t bi) const;
  [[nodiscard]] std::vector<slot_t> CollectNeededLSTableColumns() const;
  [[nodiscard]] bool AllRequiredLSTableColumnsPresent(
      const LSTableStore& store) const;
  void RefreshLSTableStoreForFilterColumns();
  [[nodiscard]] bool LSTableRowMatches(uint32_t row) const noexcept;
  [[nodiscard]] bool LSTableBlockAllRowsMatch(
      const LSTablePageBlock& blk) const noexcept;
  void SeekLSTableRow(bool force_zone_maps = false);
  void EnsureLSTableRowMaterialized() const;
  size_t DecodeNextTypedBatchFromLSTable(TypedCellBatch* batch,
                                         size_t max_rows);
  [[nodiscard]] const std::shared_ptr<const TlcsFile>& EnsureBackingTlcs()
      const;
  void ClearStubBlockState();
  void ComputeStubBlockMatches(uint32_t start_row = 0);
  [[nodiscard]] bool TryEnterStubPage();
  [[nodiscard]] bool AdvanceFromStubPage();
  [[nodiscard]] bool StubBlockAllRowsMatch(const TlcsFile& tlcs,
                                           uint32_t block_idx) const noexcept;
  void GatherStubFilterCols(bool include_keep_cols,
                            std::vector<slot_t>* out) const;
  [[nodiscard]] bool EnsureStubBlockColumns(
      uint32_t block_idx, page_id_t pid, std::span<const slot_t> columns,
      std::span<const uint32_t> surviving_rows = {}) const;
  [[nodiscard]] bool StubRowMatches(uint32_t row) const noexcept;
  void EnsureStubRowMaterialized() const;
  size_t DecodeStubBlockBatch(TypedCellBatch* batch, size_t count_offset,
                              size_t max_rows);
  // Builds the projected-schema decode plan used by DecodeNextTypedBatch;
  // empty (typed decoding refused) for schemas carrying unsupported types.
  void BuildTypedDecodePlan();
  bool AdvancePage();
  // Pins `page_id` with a shared latch. On failure records the status, leaves
  // page_ empty, and returns false.
  [[nodiscard]] bool PinPage(page_id_t page_id);
  void FlushMaterializeTelemetry() const noexcept;
  void FlushRuntimeFilterRejections() const noexcept;

  const Table* table_;
  Transaction* txn_;
  mutable RowPosition pos_;
  mutable Row current_row_;
  TableLease table_lease_;
  std::shared_ptr<const OutOfLineGenerationPin> ool_pin_;
  std::unique_ptr<PageRef> page_;
  std::shared_ptr<const LSTableStore> lstable_store_;
  size_t lstable_page_cursor_{0};
  uint32_t lstable_row_cursor_{0};
  mutable bool lstable_row_materialized_{true};
  mutable size_t lstable_lazy_block_idx_{SIZE_MAX};
  mutable std::vector<const LSTableColumnBlock*> lstable_lazy_cols_;
  mutable std::unique_ptr<LSTableLazyTransient> lstable_lazy_transient_;
  // Valid only while this shared page latch remains held.
  std::optional<bool> physical_read_eligible_;
  std::optional<std::vector<slot_t>> projection_;
  std::optional<std::vector<page_id_t>> pages_;
  size_t page_index_{0};
  const std::unordered_set<int64_t>* key_filter_{nullptr};
  std::optional<slot_t> key_column_;
  const std::vector<IntegerPeekCompare>* peek_compares_{nullptr};
  const std::vector<VarcharPeekCompare>* varchar_peek_compares_{nullptr};
  // Dynamic join filter (common/runtime_filter.hpp). Takes precedence over
  // key_filter_ when set: a group covers the exact-set, min/max and Bloom
  // shapes uniformly, so the pre-decode peek below is one call either way.
  const RuntimeFilterGroup* runtime_filter_{nullptr};
  mutable uint64_t pending_rf_rejected_{0};
  std::optional<slot_t> runtime_filter_column_;
  ValueType runtime_filter_type_{ValueType::kNull};
  struct ExtraRuntimeFilter {
    const RuntimeFilterGroup* group{nullptr};
    slot_t column{0};
    mutable uint64_t pending_rejected{0};
    bool operator==(const ExtraRuntimeFilter& rhs) const noexcept {
      return group == rhs.group && column == rhs.column;
    }
  };
  std::vector<ExtraRuntimeFilter> extra_runtime_filters_;
  std::vector<ExtraRuntimeFilter> varchar_runtime_filters_;
  struct CompositeRuntimeFilter {
    const RuntimeFilterGroup* group{nullptr};
    std::vector<slot_t> columns;
    std::vector<uint8_t> case_insensitive;
    mutable uint64_t pending_rejected{0};
    bool operator==(const CompositeRuntimeFilter& rhs) const noexcept {
      return group == rhs.group && columns == rhs.columns &&
             case_insensitive == rhs.case_insensitive;
    }
  };
  std::vector<CompositeRuntimeFilter> composite_runtime_filters_;
  mutable std::string composite_tuple_scratch_;
  bool lock_rows_{false};
  bool wait_for_write_intent_{true};
  // Positions whose write intent this scan acquired and still holds; used to
  // undo scan-side locking when a later intent acquisition fails mid-scan.
  std::vector<RowPosition> scan_acquired_;
  // Projected-schema typed decode plan (empty = typed decoding refused).
  std::vector<ValueType> typed_slot_types_;
  std::vector<bool> typed_slot_unsigned_;
  std::vector<slot_t> typed_keep_slots_;
  // Row-path projected decode plan for DeserializeCurrent (built lazily;
  // row_plan_failed_ = malformed projection, keep the legacy per-row path).
  std::optional<RowDecodePlan> row_plan_;
  bool row_plan_failed_{false};
  // Planned peek column info, parallel to peek_compares_ (lazily built).
  std::vector<PlannedPeek> peek_plan_;
  bool peek_plan_built_{false};
  PlannedPeek key_peek_plan_{};
  bool key_peek_built_{false};
  // Per kept slot: VARCHAR ordinal among kept slots, or SIZE_MAX for
  // fixed-width slots. Precomputed so the decode loop never rescans the
  // plan per row to map a kept slot to its varchar arena.
  std::vector<size_t> typed_varchar_slot_;
  // Leading fixed-width (8-byte) stored columns decode at payload-relative
  // offsets that are constants of the schema; the prefix ends before the
  // first VARCHAR column (stored column 0..typed_const_prefix_-1).  The
  // payload base itself moves by the null-bitmap width, which the row's
  // null FLAG decides, so the decode derives it per row.
  slot_t typed_const_prefix_{0};
  uint32_t typed_const_prefix_end_{0};  // payload + this = cursor after prefix
  // Prefix decode fast path (no-null-bitmap rows only): typed_prefix_kept_ =
  // how many kept slots sit inside the constant prefix; typed_prefix_all_kept_
  // says the prefix covers every kept slot of this projection, and
  // typed_prefix_identity_ that the kept slots are exactly 0..n-1 (so the
  // decode is a contiguous byteswap loop vectorizable 4 cells at a time).
  size_t typed_prefix_kept_{0};
  bool typed_prefix_all_kept_{false};
  bool typed_prefix_identity_{false};
  struct StubBlockCache;
  mutable std::shared_ptr<const TlcsFile> backing_tlcs_;
  mutable bool backing_tlcs_checked_{false};
  uint32_t stub_block_idx_{UINT32_MAX};
  page_id_t stub_current_pid_{0};
  page_id_t stub_next_page_id_{0};
  uint32_t stub_block_row_count_{0};
  bool stub_matches_computed_{false};
  size_t stub_match_cursor_{0};
  std::vector<uint32_t> stub_match_rows_;
  // Per-block memo of the block-level checks SeekVisibleRow used to repeat
  // for every row (each one takes TlcsFile's directory-cache mutex, which
  // serialized parallel scans).  Reset whenever stub_block_idx_ changes.
  // Only a "keep reading" zone-map verdict is cached, so a runtime filter
  // that tightens mid-scan can only cost reads, never drop rows.
  bool stub_zone_maps_pass_{false};
  int8_t stub_all_rows_match_{-1};  // -1 unknown, 0 no, 1 yes
  mutable bool stub_row_materialized_{true};
  mutable std::unique_ptr<StubBlockCache> stub_cache_;
  page_id_t stub_decoded_pid_{0};
  std::shared_ptr<const std::vector<std::string>> stub_decoded_rows_;
  uint64_t advance_steps_{0};
  mutable uint64_t local_materialized_rows_{0};
  mutable uint64_t local_materialized_varchar_bytes_{0};
  mutable Status status_{Status::kSuccess};
};

}  // namespace tinylamb

#endif  // TINYLAMB_FULL_SCAN_ITERATOR_HPP
