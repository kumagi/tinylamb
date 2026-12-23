/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#ifndef TINYLAMB_EXECUTOR_DETAIL_OOC_TUPLE_ROW_LAYOUT_HPP
#define TINYLAMB_EXECUTOR_DETAIL_OOC_TUPLE_ROW_LAYOUT_HPP

#include <cstddef>
#include <cstdint>
#include <memory>
#include <optional>
#include <span>
#include <vector>

#include "common/status_or.hpp"
#include "common/value_type.hpp"
#include "expression/data_chunk.hpp"
#include "expression/state_ir.hpp"
#include "expression/tile_view.hpp"
#include "type/schema.hpp"

namespace tinylamb::ooc {

// Fixed-width binary row layout shared by blocking pipeline operators
// (HashJoin, GroupAgg, ExternalSorter, Window).
//
// Layout of each row (8-byte aligned):
//   [0, validity_bytes) : NULL bitmask (1 bit per column, 1 == NULL)
//   [offsets[c], ...)   : column c fixed slot:
//                           kInt64 / kDate / kTime -> 8B int64_t
//                           kDouble          -> 8B double
//                           kTimestamp / kDatetime -> 16B TimestampValue
//                                               (reserved == 0)
//                           kInterval        -> 24B IntervalValue
//                           kNumeric         -> 8B int64_t (kDec64, p <= 18),
//                                               16B Decimal128Bits (kDec128,
//                                               19 <= p <= 38), or 24B native
//                                               Numeric128 incl. scale (kNone)
//                           kVarChar / Bytes -> 16B StringSlice (<=12B inline,
//                                               >12B 4B prefix + 8B arena ptr)
//                           kNull            -> 0B (always NULL via bitmask)
class TupleRowLayout {
 public:
  TupleRowLayout() = default;

  static bool IsSupportedType(ValueType t) noexcept {
    return t == ValueType::kInt64 || t == ValueType::kDate ||
           t == ValueType::kTime || t == ValueType::kTimestamp ||
           t == ValueType::kDatetime || t == ValueType::kInterval ||
           t == ValueType::kDouble || t == ValueType::kVarChar ||
           t == ValueType::kBytes || t == ValueType::kNumeric ||
           t == ValueType::kNull;
  }

  static bool CanRepresent(const Schema& schema) noexcept;
  static bool CanRepresent(const DataChunk& chunk) noexcept;
  static bool CanRepresent(const TileView& tile) noexcept;

  bool Initialize(const Schema& schema);
  // Optional trailing position is part of RowWidth, outside the SQL columns.
  bool Initialize(const Schema& schema, bool keep_positions);
  [[nodiscard]] bool KeepsPositions() const noexcept { return keep_positions_; }
  bool Initialize(std::span<const ValueType> types,
                  std::span<const uint8_t> is_unsigned = {},
                  std::span<const DecimalLayout> decimal_layouts = {},
                  std::span<const uint8_t> decimal_scales = {});

  [[nodiscard]] size_t ColumnCount() const noexcept { return types_.size(); }
  [[nodiscard]] size_t RowWidth() const noexcept { return row_width_; }
  [[nodiscard]] size_t ValidityBytes() const noexcept {
    return validity_bytes_;
  }
  [[nodiscard]] ValueType TypeAt(size_t col) const noexcept {
    return types_[col];
  }
  [[nodiscard]] bool IsUnsignedAt(size_t col) const noexcept {
    return is_unsigned_[col] != 0;
  }
  [[nodiscard]] DecimalLayout DecimalLayoutAt(size_t col) const noexcept {
    return decimal_layouts_[col];
  }
  [[nodiscard]] uint8_t DecimalScaleAt(size_t col) const noexcept {
    return decimal_scales_[col];
  }
  [[nodiscard]] size_t OffsetAt(size_t col) const noexcept {
    return offsets_[col];
  }
  [[nodiscard]] bool HasVarLen() const noexcept { return has_varlen_; }

  // Sufficient proof that every probe compares identically to both keys.
  // Distinct encodings of equal values may conservatively return false.
  [[nodiscard]] bool IdenticalKeys(
      const uint8_t* a, const uint8_t* b,
      std::span<const size_t> columns) const noexcept;
  static bool IsNullBit(const uint8_t* row, size_t col) noexcept {
    return (row[col / 8] & (uint8_t{1} << (col % 8))) != 0;
  }
  static void SetNullBit(uint8_t* row, size_t col) noexcept {
    row[col / 8] |= static_cast<uint8_t>(uint8_t{1} << (col % 8));
  }

 private:
  std::vector<ValueType> types_;
  std::vector<uint8_t> is_unsigned_;
  std::vector<DecimalLayout> decimal_layouts_;
  std::vector<uint8_t> decimal_scales_;
  std::vector<size_t> offsets_;
  size_t validity_bytes_{0};
  size_t row_width_{0};
  bool has_varlen_{false};
  bool keep_positions_{false};
};

// Contiguous block-based binary tuple store (zero std::vector<Row>, zero
// per-string malloc). Worker-local collections can be logically merged in
// O(#blocks) via AdoptFrom() without copying tuple bytes.
class TupleDataCollection {
 public:
  static constexpr size_t kBlockBytes = 65536;

  explicit TupleDataCollection(TupleRowLayout layout = {});

  void Reset(TupleRowLayout layout);
  void Clear();

  [[nodiscard]] const TupleRowLayout& Layout() const noexcept {
    return layout_;
  }
  [[nodiscard]] size_t RowCount() const noexcept { return total_rows_; }
  [[nodiscard]] bool Empty() const noexcept { return total_rows_ == 0; }
  [[nodiscard]] size_t BlockCount() const noexcept { return blocks_.size(); }
  [[nodiscard]] size_t RowsInBlock(size_t block_idx) const noexcept {
    return block_row_counts_[block_idx];
  }
  [[nodiscard]] const uint8_t* BlockData(size_t block_idx) const noexcept {
    return blocks_[block_idx].data();
  }
  [[nodiscard]] uint8_t* RowPtr(size_t block_idx,
                                size_t row_in_block) noexcept {
    return blocks_[block_idx].data() + row_in_block * layout_.RowWidth();
  }
  [[nodiscard]] const uint8_t* RowPtr(size_t block_idx,
                                      size_t row_in_block) const noexcept {
    return blocks_[block_idx].data() + row_in_block * layout_.RowWidth();
  }
  [[nodiscard]] size_t MemoryBytes() const noexcept { return memory_bytes_; }

  // Appends all logical rows of `chunk` (honoring SelectionVector if set).
  // Returns false if `chunk` contains unsupported/heterogeneous columns.
  [[nodiscard]] size_t AppendAllocationBytes(const DataChunk& chunk) const;
  bool AppendChunk(const DataChunk& chunk);
  [[nodiscard]] size_t AppendAllocationBytes(const TileView& tile) const;
  bool AppendTile(const TileView& tile);

  // Zero-copy logical merge of another collection with identical layout.
  void AdoptFrom(TupleDataCollection&& other);

  // Builds flat row-pointer index for O(1) random access by dense row_id.
  void BuildRowIndex(std::vector<const uint8_t*>* out_ptrs) const;

  // Scatters a full block `[0, RowsInBlock(block_idx))` into `out` (columnar,
  // zero-copy StringSlice arena retention). Safe to call concurrently from
  // multiple workers on distinct `block_idx` values.
  void ScatterBlockToChunk(size_t block_idx, DataChunk* out) const;

  // A present projection can be empty (preserve only multiplicity).
  void GatherRowsToChunk(
      std::span<const uint8_t* const> row_ptrs, DataChunk* out,
      std::optional<std::span<const size_t>> projection = std::nullopt) const;

  // Native TileView scatter/gather directly into `TileColumnWriter`s in
  // `arena` (no intermediate DataChunk or per-column std::vector). When
  // `copy_strings` is false, >12B `StringSlice`s reference this collection's
  // `StringArena`s and retain them via `BufferPin` on `*out`.
  [[nodiscard]] Status ScatterBlockToTile(size_t block_idx, TileArena& arena,
                                          TileView* out,
                                          bool copy_strings = false) const;
  [[nodiscard]] Status GatherRowsToTile(
      std::span<const uint8_t* const> row_ptrs, TileArena& arena, TileView* out,
      std::optional<std::span<const size_t>> projection = std::nullopt,
      bool copy_strings = false) const;

  // Appends a subset of columns from `row_ptrs` into `out` (or all columns).
  [[nodiscard]] const std::shared_ptr<StringArena>& Arena() const noexcept {
    return arena_;
  }
  [[nodiscard]] const std::vector<std::shared_ptr<const StringArena>>&
  RetainedArenas() const noexcept {
    return retained_arenas_;
  }

 private:
  uint8_t* AllocateRows(size_t count, size_t* out_block_idx,
                        size_t* out_start_in_block);
  void RetainArena(const std::shared_ptr<const StringArena>& arena);

  TupleRowLayout layout_;
  size_t rows_per_block_{1};
  size_t total_rows_{0};
  size_t memory_bytes_{0};
  std::vector<std::vector<uint8_t>> blocks_;
  std::vector<size_t> block_row_counts_;
  std::shared_ptr<StringArena> arena_;
  std::vector<std::shared_ptr<const StringArena>> retained_arenas_;
};

// Vectorized multi-column key hash (arbitrary count of int64/date/double/
// StringSlice columns, zero Row/Value creation).
void HashTupleKeys(const DataChunk& chunk, std::span<const size_t> key_cols,
                   uint64_t* out_hashes, uint8_t* out_has_null = nullptr);
void HashTupleKeys(const TileView& tile, std::span<const size_t> key_cols,
                   uint64_t* out_hashes, uint8_t* out_has_null = nullptr);

// Vectorized binary key equality between a packed TupleRowLayout row and a
// logical row in `probe` (zero Row/Value creation, 4B prefix short-circuit).
bool TupleRowKeysEqual(const TupleRowLayout& build_layout,
                       const uint8_t* build_row, const DataChunk& probe,
                       size_t probe_logical_row,
                       std::span<const size_t> build_key_cols,
                       std::span<const size_t> probe_key_cols,
                       bool null_safe = false) noexcept;
bool TupleRowKeysEqual(const TupleRowLayout& build_layout,
                       const uint8_t* build_row, const TileView& probe,
                       uint32_t probe_logical_row,
                       std::span<const size_t> build_key_cols,
                       std::span<const size_t> probe_key_cols,
                       bool null_safe = false) noexcept;

// Sort key specification for fixed-width normalized binary radix sort keys.
struct RadixSortKeySpec {
  size_t col_idx{0};
  bool ascending{true};
  bool nulls_first{false};
};

// Encodes fixed-width big-endian normalized sort keys (for LSD/MSD Radix Sort)
// for every row in `row_ptrs`. Returns bytes per key (> 0) if all key columns
// are int64/double/date or fixed-prefix varchar (up to `str_prefix_len`
// bytes), or 0 if not representable.
size_t ComputeNormalizedKeyWidth(const TupleRowLayout& layout,
                                 std::span<const RadixSortKeySpec> keys,
                                 size_t str_prefix_len = 12) noexcept;

void EncodeNormalizedSortKeys(const TupleRowLayout& layout,
                              std::span<const uint8_t* const> row_ptrs,
                              std::span<const RadixSortKeySpec> keys,
                              size_t key_width, uint8_t* out_keys,
                              size_t str_prefix_len = 12) noexcept;

// Builds K15 `JitSortKeySpec`s matching `layout` for `EncodeSortKeysRows` /
// `CompareSortRows`. Returns `false` if `keys` exceeds `kMaxSortStageKeys`,
// `str_prefix_len > kMaxSortStrPrefixLen`, or any column is unsupported.
[[nodiscard]] bool BuildJitSortKeySpecs(const TupleRowLayout& layout,
                                        std::span<const RadixSortKeySpec> keys,
                                        std::vector<JitSortKeySpec>* out,
                                        size_t str_prefix_len = 12) noexcept;

// In-place LSD Radix Sort over `(normalized_key[key_width], row_index)` pairs.
// Stable; O(N * key_width) time with zero comparison callbacks. When
// `diff_mask` (`[key_width]`) is non-null, byte positions with `diff_mask[b] ==
// 0` are skipped in O(1).
void RadixSortRowIndices(const uint8_t* norm_keys, size_t count,
                         size_t key_width, std::vector<uint32_t>* out_order,
                         const uint8_t* diff_mask = nullptr);

}  // namespace tinylamb::ooc

#endif  // TINYLAMB_EXECUTOR_DETAIL_OOC_TUPLE_ROW_LAYOUT_HPP
