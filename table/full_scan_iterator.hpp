/** Copyright 2023 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#ifndef TINYLAMB_FULL_SCAN_ITERATOR_HPP
#define TINYLAMB_FULL_SCAN_ITERATOR_HPP
#include <array>
#include <compare>
#include <cstdint>
#include <functional>
#include <memory>
#include <optional>
#include <span>
#include <unordered_set>
#include <vector>

#include "common/constants.hpp"
#include "common/container_util.hpp"
#include "common/incarnation.hpp"
#include "common/runtime_filter.hpp"
#include "common/status_or.hpp"
#include "page/out_of_line_store.hpp"
#include "page/page_ref.hpp"
#include "page/row_position.hpp"
#include "table/iterator_base.hpp"
#include "type/row.hpp"

namespace tinylamb {
class QueryMemoryGrant;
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
  // Unsigned columns store uint64 in int64; negative signed constants sort
  // below every unsigned value.
  const std::strong_ordering ord =
      left_unsigned ? (right < 0 ? std::strong_ordering::greater
                                 : (static_cast<uint64_t>(left) <=>
                                    static_cast<uint64_t>(right)))
                    : (left <=> right);
  switch (op) {
    case BinaryOperation::kEquals:
      return ord == std::strong_ordering::equal;
    case BinaryOperation::kNotEquals:
      return ord != std::strong_ordering::equal;
    case BinaryOperation::kLessThan:
      return ord == std::strong_ordering::less;
    case BinaryOperation::kLessThanEquals:
      return ord != std::strong_ordering::greater;
    case BinaryOperation::kGreaterThan:
      return ord == std::strong_ordering::greater;
    case BinaryOperation::kGreaterThanEquals:
      return ord != std::strong_ordering::less;
    default:
      return false;
  }
}

// Borrowed for one DecodeNextTypedBatch call. On success select consumes a
// nonempty prefix and returns increasing row offsets relative to that slice.
// False leaves the input for ordinary decoding. Only an entirely selected
// output batch sets applied.
struct TypedColumnSelection {
  // Physical slots in predicate order. The resolved views are borrowed
  // only for the callback, before gathering any payload columns.
  std::span<const slot_t> columns;
  // Caller-owned scratch for column resolution. A short span declines
  // selection without accessing the pointers or consuming any rows.
  std::span<const LSTableColumnBlock*> scratch;
  std::vector<uint32_t>* rows{};
  std::function<StatusOr<bool>(std::span<const LSTableColumnBlock* const>,
                               uint32_t, size_t&, std::vector<uint32_t>*)>
      select;
  bool applied{};
  // Non-null only when select implements every predicate in this exact
  // list. The iterator still uses it for zone maps and on callback decline.
  const std::vector<IntegerPeekCompare>* covered_peeks{};
};

// Schema-typed row batch decoded from page images (no trailing sentinel on
// ends; one null byte per cell).
struct TypedCellBatch {
  size_t stride{0};
  std::vector<ValueType> slot_types;
  std::vector<bool> slot_unsigned;
  std::vector<int64_t> cells;
  std::vector<uint8_t> nulls;
  std::vector<std::vector<int64_t>> col_cells;
  std::vector<std::vector<uint8_t>> varchar_bytes;
  std::vector<std::vector<uint32_t>> varchar_ends;
  std::vector<std::vector<uint8_t>> varchar_dict_codes;
  std::vector<uint8_t> varchar_dict_code_bytes;
  std::vector<uint64_t> varchar_dict_ids;
  std::vector<uint64_t> varchar_dict_gens;
  std::vector<uint8_t> varchar_dict_ordered;
  std::vector<std::shared_ptr<const std::vector<std::string>>> varchar_dicts;
  size_t rows{0};
  bool any_null{false};
  bool prefer_columnar{false};
  bool columnar_layout{false};
  bool capture_positions{false};
  std::vector<RowPosition> positions;
  TypedColumnSelection* selection{};

  void Configure(size_t stride_in, std::vector<ValueType> types,
                 std::vector<bool> unsigned_flags) {
    stride = stride_in;
    slot_types = std::move(types);
    slot_unsigned = std::move(unsigned_flags);
    col_cells.resize(stride);
    varchar_bytes.clear();
    varchar_ends.clear();
    varchar_dict_codes.clear();
    varchar_dict_code_bytes.clear();
    varchar_dict_ids.clear();
    varchar_dict_gens.clear();
    varchar_dict_ordered.clear();
    varchar_dicts.clear();
    for (const ValueType type : slot_types) {
      if (type == ValueType::kVarChar || type == ValueType::kBytes) {
        varchar_bytes.emplace_back();
        varchar_ends.emplace_back();
        varchar_dict_codes.emplace_back();
        varchar_dict_code_bytes.push_back(1);
        varchar_dict_ids.push_back(0);
        varchar_dict_gens.push_back(0);
        varchar_dict_ordered.push_back(0);
        varchar_dicts.emplace_back();
      }
    }
  }
  // Drops decoded rows while keeping capacity, schema, and sticky cells/nulls.
  void Reset() {
    rows = 0;
    any_null = false;
    columnar_layout = false;
    positions.clear();
    for (auto& ends : varchar_ends) {
      ends.clear();
    }
    for (auto& bytes : varchar_bytes) {
      bytes.clear();
    }
    for (auto& codes : varchar_dict_codes) {
      codes.clear();
    }
    std::ranges::fill(varchar_dict_code_bytes, uint8_t{1});
    std::ranges::fill(varchar_dict_ids, uint64_t{0});
    std::ranges::fill(varchar_dict_gens, uint64_t{0});
    std::ranges::fill(varchar_dict_ordered, uint8_t{0});
    for (auto& dict : varchar_dicts) {
      dict.reset();
    }
  }
  void MaterializeColumnarToRowMajor(size_t count) {
    if (!columnar_layout) {
      return;
    }
    if (count > 0 && stride > 0) {
      const size_t needed = count * stride;
      if (cells.size() < needed) {
        cells.resize(needed);
      }
      if (nulls.size() < needed) {
        nulls.resize(needed);
      }
      std::memset(nulls.data(), 0, needed);
      for (size_t k = 0; k < stride; ++k) {
        if (k < slot_types.size() && (slot_types[k] == ValueType::kVarChar ||
                                      slot_types[k] == ValueType::kBytes)) {
          continue;
        }
        if (k < col_cells.size() && col_cells[k].size() >= count) {
          const int64_t* src = col_cells[k].data();
          int64_t* dst = cells.data() + k;
          for (size_t r = 0; r < count; ++r) {
            dst[r * stride] = src[r];
          }
        }
      }
    }
    columnar_layout = false;
  }
  void MaterializeDictSlotToBytes(size_t vslot) {
    if (vslot >= varchar_dicts.size() || varchar_dicts[vslot] == nullptr) {
      return;
    }
    const auto& entries = *varchar_dicts[vslot];
    const auto& codes = varchar_dict_codes[vslot];
    const uint8_t cb = vslot < varchar_dict_code_bytes.size()
                           ? varchar_dict_code_bytes[vslot]
                           : uint8_t{1};
    auto& dst_bytes = varchar_bytes[vslot];
    auto& dst_ends = varchar_ends[vslot];
    if (cb == 1 || cb == 2 || cb == 4) {
      const size_t nrows = codes.size() / cb;
      ReserveGeometric(dst_ends, nrows);
      for (size_t r = 0; r < nrows; ++r) {
        uint32_t c = 0;
        if (cb == 1) {
          c = codes[r];
        } else if (cb == 2) {
          uint16_t c16 = 0;
          std::memcpy(&c16, codes.data() + (r * 2), sizeof(c16));
          c = c16;
        } else {
          std::memcpy(&c, codes.data() + (r * 4), sizeof(c));
        }
        if (c < entries.size()) {
          const std::string& s = entries[c];
          dst_bytes.insert(dst_bytes.end(), s.begin(), s.end());
        }
        dst_ends.push_back(static_cast<uint32_t>(dst_bytes.size()));
      }
    }
    varchar_dict_codes[vslot].clear();
    if (vslot < varchar_dict_code_bytes.size()) {
      varchar_dict_code_bytes[vslot] = 1;
    }
    if (vslot < varchar_dict_ids.size()) {
      varchar_dict_ids[vslot] = 0;
    }
    if (vslot < varchar_dict_gens.size()) {
      varchar_dict_gens[vslot] = 0;
    }
    if (vslot < varchar_dict_ordered.size()) {
      varchar_dict_ordered[vslot] = 0;
    }
    varchar_dicts[vslot].reset();
  }
  [[nodiscard]] std::string_view Varchar(size_t row,
                                         size_t varchar_slot) const {
    if (row >= rows) {
      return {};
    }
    if (varchar_slot < varchar_dicts.size() &&
        varchar_dicts[varchar_slot] != nullptr) {
      const uint8_t cb = varchar_slot < varchar_dict_code_bytes.size()
                             ? varchar_dict_code_bytes[varchar_slot]
                             : uint8_t{1};
      const auto& codes = varchar_dict_codes[varchar_slot];
      if ((cb == 1 || cb == 2 || cb == 4) &&
          (row + 1) * static_cast<size_t>(cb) <= codes.size()) {
        uint32_t code = 0;
        if (cb == 1) {
          code = codes[row];
        } else if (cb == 2) {
          uint16_t c16 = 0;
          std::memcpy(&c16, codes.data() + (row * 2), sizeof(c16));
          code = c16;
        } else {
          std::memcpy(&code, codes.data() + (row * 4), sizeof(code));
        }
        const auto& entries = *varchar_dicts[varchar_slot];
        return code < entries.size() ? std::string_view(entries[code])
                                     : std::string_view{};
      }
    }
    if (varchar_slot >= varchar_ends.size() ||
        varchar_slot >= varchar_bytes.size() ||
        row >= varchar_ends[varchar_slot].size()) {
      return {};
    }
    const auto& ends = varchar_ends[varchar_slot];
    const auto& bytes = varchar_bytes[varchar_slot];
    const uint32_t begin = row == 0 ? 0U : ends[row - 1];
    const uint32_t end = ends[row];
    if (begin >= end || end > bytes.size()) {
      return {};
    }
    return {reinterpret_cast<const char*>(bytes.data()) + begin, end - begin};
  }
};

// Full scan over a table's row-page chain or explicit page list. Callers
// guarantee table_, txn_, and borrowed filter/peek pointers outlive iterator.
class FullScanIterator : public IteratorBase {
 public:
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

  [[nodiscard]] bool IsValid() const override;
  [[nodiscard]] Status GetStatus() const override { return status_; }
  [[nodiscard]] RowPosition Position() const override { return pos_; }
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
  // Borrowed (must outlive scan); TLCS stub block-level VARCHAR zone-map
  // pruning only; callers still evaluate the exact residual predicate.
  void SetVarcharPeekCompares(
      const std::vector<VarcharPeekCompare>* peeks) override;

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
  friend class
      FullScanIteratorTest_LSTableBatchedSliceFilterMatchesPerRowOracleAndFallback_Test;
  friend class FullScanIteratorTest_RuntimeFilterSelectivityOrderAndBypass_Test;
  FullScanIterator(
      const Table* table, Transaction* txn,
      std::optional<std::vector<slot_t>> projection = std::nullopt,
      const std::unordered_set<int64_t>* key_filter = nullptr,
      std::optional<slot_t> key_column = std::nullopt,
      const std::vector<IntegerPeekCompare>* peek_compares = nullptr,
      bool lock_rows = false, bool wait_for_write_intent = true,
      const RuntimeFilterGroup* runtime_filter = nullptr,
      ValueType runtime_filter_type = ValueType::kNull,
      bool typed_batches_only = false, QueryMemoryGrant* grant = nullptr);
  FullScanIterator(
      const Table* table, Transaction* txn, std::vector<page_id_t> pages,
      std::optional<std::vector<slot_t>> projection,
      const std::unordered_set<int64_t>* key_filter = nullptr,
      std::optional<slot_t> key_column = std::nullopt,
      const std::vector<IntegerPeekCompare>* peek_compares = nullptr,
      const RuntimeFilterGroup* runtime_filter = nullptr,
      ValueType runtime_filter_type = ValueType::kNull,
      QueryMemoryGrant* grant = nullptr);

  [[nodiscard]] const RuntimeFilterGroup* AcceptsColumn(
      const RuntimeFilterGroup* group, std::optional<slot_t> column,
      ValueType type) const;
  void DeserializeCurrent(std::string_view row);
  [[nodiscard]] const RowDecodePlan* RowPlan();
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
  // kFallback signals a null-bitmap row (retry via Row::TryPeekInteger).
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
  [[nodiscard]] std::optional<std::string_view> NextVisibleImage();
  void SeekVisibleRow();
  void ReseekWithRuntimeFilters();
  template <typename ColResolver>
  [[nodiscard]] bool MatchColumnarRow(uint32_t row,
                                      ColResolver&& resolve_col) const noexcept;
  template <typename ColResolver>
  void MaterializeColumnarRow(std::span<const slot_t> cols, uint32_t row,
                              ColResolver&& resolve_col) const;
  template <typename ColResolver, typename PosFn>
  [[nodiscard]] bool EmitColumnarRowAt(TypedCellBatch* batch, size_t count_idx,
                                       uint32_t row, ColResolver&& resolve_col,
                                       PosFn&& pos_fn);
  size_t FillExtraZoneMaps(
      std::array<std::pair<slot_t, const RuntimeFilterGroup*>, 8>* out,
      bool skip_bypassed = false) const noexcept;
  [[nodiscard]] bool TryInitLSTableScan();
  [[nodiscard]] bool CheckLSTableResume();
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
  enum class LSTableSliceFilterResult : uint8_t {
    kSelection,
    kAllMatched,
    kFallbackPerRow,
  };
  static constexpr size_t kLSTableFilterChunk = 2048;
  void ClearLSTableMatchCache() const noexcept;
  [[nodiscard]] LSTableSliceFilterResult FilterLSTableSlice(
      uint32_t r0, size_t slice_len, std::vector<uint32_t>* out_sel) noexcept;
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
                                           uint32_t block_idx) const;
  void GatherStubFilterCols(bool include_keep_cols,
                            std::vector<slot_t>* out) const;
  [[nodiscard]] bool EnsureStubBlockColumns(
      uint32_t block_idx, page_id_t pid, std::span<const slot_t> columns,
      std::span<const uint32_t> surviving_rows = {}) const;
  void EnsureStubRowMaterialized() const;
  size_t DecodeStubBlockBatch(TypedCellBatch* batch, size_t count_offset,
                              size_t max_rows);
  void BuildTypedDecodePlan();
  bool AdvancePage();
  [[nodiscard]] bool PinPage(page_id_t page_id);
  void FlushMaterializeTelemetry() const noexcept;
  void FlushRuntimeFilterRejections() const noexcept;

  friend struct FullScanInternal;
  const Table* table_;
  Transaction* txn_;
  mutable RowPosition pos_;
  mutable Row current_row_;
  TableLease table_lease_;
  std::shared_ptr<const OutOfLineGenerationPin> ool_pin_;
  std::unique_ptr<PageRef> page_;
  std::shared_ptr<const LSTableStore> lstable_store_;
  txn_id_t lstable_owner_{TableLease::kInvalidOwner};
  uint64_t lstable_snapshot_ts_{0};
  size_t lstable_page_cursor_{0};
  uint32_t lstable_row_cursor_{0};
  mutable bool lstable_row_materialized_{true};
  mutable size_t lstable_match_block_idx_{SIZE_MAX};
  mutable uint32_t lstable_match_scanned_end_{0};
  mutable size_t lstable_match_cursor_{0};
  mutable std::vector<uint32_t> lstable_match_rows_;
  mutable size_t lstable_lazy_block_idx_{SIZE_MAX};
  mutable std::vector<const LSTableColumnBlock*> lstable_lazy_cols_;
  QueryMemoryGrant* scan_grant_{nullptr};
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
  static constexpr size_t kMaxExtraRuntimeFilters = 7;
  static constexpr size_t kMaxVarcharRuntimeFilters = 7;
  static constexpr size_t kMaxCompositeRuntimeFilters = 7;
  template <size_t MaxN>
  struct RuntimeFilterOrderState {
    std::array<uint8_t, MaxN> order{};
    size_t count{0};
    uint64_t batches{0};
  };
  mutable RuntimeFilterOrderState<kMaxExtraRuntimeFilters> extra_rf_order_;
  mutable RuntimeFilterOrderState<kMaxVarcharRuntimeFilters> varchar_rf_order_;
  mutable RuntimeFilterOrderState<kMaxCompositeRuntimeFilters>
      composite_rf_order_;
  mutable std::string composite_tuple_scratch_;
  bool lock_rows_{false};
  bool wait_for_write_intent_{true};
  std::vector<RowPosition> scan_acquired_;
  std::vector<ValueType> typed_slot_types_;
  std::vector<bool> typed_slot_unsigned_;
  std::vector<slot_t> typed_keep_slots_;
  std::optional<RowDecodePlan> row_plan_;
  bool row_plan_failed_{false};
  std::vector<PlannedPeek> peek_plan_;
  bool peek_plan_built_{false};
  PlannedPeek key_peek_plan_{};
  bool key_peek_built_{false};
  std::vector<size_t> typed_varchar_slot_;  // SIZE_MAX for fixed-width slots
  slot_t typed_const_prefix_{0};
  uint32_t typed_const_prefix_end_{0};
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
  // Per-block memo of zone-map/all-match checks (reset on stub_block_idx_
  // change); only "pass" is cached so tightening filters never drop rows.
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
