/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#ifndef TINYLAMB_EXECUTOR_DETAIL_OOC_TILE_BUILDER_HPP
#define TINYLAMB_EXECUTOR_DETAIL_OOC_TILE_BUILDER_HPP

#include <cassert>
#include <cstddef>
#include <cstdint>
#include <optional>
#include <span>
#include <utility>
#include <vector>

#include "common/log_message.hpp"
#include "common/status_or.hpp"
#include "common/value_type.hpp"
#include "expression/tile_view.hpp"
#include "page/row_position.hpp"
#include "type/collation.hpp"
#include "type/row.hpp"
#include "type/schema.hpp"
#include "type/value.hpp"

namespace tinylamb {

namespace tile_detail {

// Resolves a non-NULL physical row of kFlat/kConst/kDict/kRle to
// `(value_array_base, element_index)`.
[[nodiscard]] inline std::pair<const void*, size_t> ResolveSlot(
    const TileColumnView& col, uint32_t phys_row) noexcept {
  assert(phys_row < col.phys_rows && !col.IsNullPhysical(phys_row));
  switch (col.encoding) {
    case TileEncoding::kFlat:
      return {col.data, phys_row};
    case TileEncoding::kConst:
      return {col.data, 0};
    case TileEncoding::kDict:
      return {col.meta.dict.values, col.DictCodeAt(phys_row)};
    case TileEncoding::kRle:
      return {col.data, col.RleRunIndex(phys_row)};
    case TileEncoding::kForBp:
    case TileEncoding::kRowRef:
      CHECK_MSG(false, "tile_detail::ResolveSlot unsupported encoding");
      return {nullptr, 0};
  }
  return {nullptr, 0};
}

[[nodiscard]] constexpr bool IsIntLikePhysKind(PhysTypeKind kind) noexcept {
  return kind == PhysTypeKind::kI1 || kind == PhysTypeKind::kI8 ||
         kind == PhysTypeKind::kI16 || kind == PhysTypeKind::kI32 ||
         kind == PhysTypeKind::kI64;
}

[[nodiscard]] inline int64_t ReadIntElement(const void* base, size_t idx,
                                            PhysType pt) noexcept {
  switch (pt.kind) {
    case PhysTypeKind::kI1:
      return static_cast<const uint8_t*>(base)[idx] != 0 ? 1 : 0;
    case PhysTypeKind::kI8:
      return pt.is_unsigned
                 ? static_cast<int64_t>(static_cast<const uint8_t*>(base)[idx])
                 : static_cast<int64_t>(static_cast<const int8_t*>(base)[idx]);
    case PhysTypeKind::kI16:
      return pt.is_unsigned
                 ? static_cast<int64_t>(static_cast<const uint16_t*>(base)[idx])
                 : static_cast<int64_t>(static_cast<const int16_t*>(base)[idx]);
    case PhysTypeKind::kI32:
      return pt.is_unsigned
                 ? static_cast<int64_t>(static_cast<const uint32_t*>(base)[idx])
                 : static_cast<int64_t>(static_cast<const int32_t*>(base)[idx]);
    case PhysTypeKind::kI64:
    case PhysTypeKind::kDec64:
      return static_cast<const int64_t*>(base)[idx];
    default:
      CHECK_MSG(false, "tile_detail::ReadIntElement non-integer PhysType");
      return 0;
  }
}

// Reads a non-NULL integer-like element (kI1..kI64 or kDec64) across
// kFlat/kConst/kDict/kRle/kForBp.
[[nodiscard]] inline int64_t ReadIntPhysical(const TileColumnView& col,
                                             uint32_t phys_row) noexcept {
  assert(phys_row < col.phys_rows && !col.IsNullPhysical(phys_row));
  if (col.encoding == TileEncoding::kForBp) {
    return col.ForBpValueAt(phys_row);
  }
  const auto [base, idx] = ResolveSlot(col, phys_row);
  return ReadIntElement(base, idx, col.phys_type);
}

[[nodiscard]] inline double ReadDoublePhysical(const TileColumnView& col,
                                               uint32_t phys_row) noexcept {
  assert(col.phys_type.kind == PhysTypeKind::kF64);
  const auto [base, idx] = ResolveSlot(col, phys_row);
  return static_cast<const double*>(base)[idx];
}

[[nodiscard]] inline TimestampValue ReadTimestampPhysical(
    const TileColumnView& col, uint32_t phys_row) noexcept {
  assert(col.phys_type.kind == PhysTypeKind::kTs128);
  const auto [base, idx] = ResolveSlot(col, phys_row);
  return static_cast<const TimestampValue*>(base)[idx];
}

[[nodiscard]] inline IntervalValue ReadIntervalPhysical(
    const TileColumnView& col, uint32_t phys_row) noexcept {
  assert(col.phys_type.kind == PhysTypeKind::kInterval24);
  const auto [base, idx] = ResolveSlot(col, phys_row);
  return static_cast<const IntervalValue*>(base)[idx];
}

[[nodiscard]] inline const StringSlice& ReadSlicePhysical(
    const TileColumnView& col, uint32_t phys_row) noexcept {
  assert(col.phys_type.kind == PhysTypeKind::kSlice16);
  const auto [base, idx] = ResolveSlot(col, phys_row);
  return static_cast<const StringSlice*>(base)[idx];
}

[[nodiscard]] inline Decimal128Bits ReadDec128Physical(
    const TileColumnView& col, uint32_t phys_row) noexcept {
  assert(col.phys_type.kind == PhysTypeKind::kDec128);
  const auto [base, idx] = ResolveSlot(col, phys_row);
  return static_cast<const Decimal128Bits*>(base)[idx];
}

[[nodiscard]] inline const Value& ReadBoxedPhysical(
    const TileColumnView& col, uint32_t phys_row) noexcept {
  assert(col.phys_type.kind == PhysTypeKind::kBoxedValue);
  const auto [base, idx] = ResolveSlot(col, phys_row);
  return static_cast<const Value*>(base)[idx];
}

[[nodiscard]] inline Numeric128 ReadNumericPhysical(
    const TileColumnView& col, uint32_t phys_row) noexcept {
  if (col.phys_type.kind == PhysTypeKind::kDec64) {
    return Decimal64ToNumeric(ReadIntPhysical(col, phys_row),
                              col.phys_type.scale);
  }
  if (col.phys_type.kind == PhysTypeKind::kDec128) {
    return ReadDec128Physical(col, phys_row).ToNumeric(col.phys_type.scale);
  }
  const Value& v = ReadBoxedPhysical(col, phys_row);
  assert(v.type == ValueType::kNumeric);
  return v.value.numeric_value;
}

inline void SetNullBit(uint64_t* bm, uint32_t row) noexcept {
  bm[row >> 6U] |= (uint64_t{1} << (row & 63U));
}

[[nodiscard]] inline bool TestNullBit(const uint64_t* bm,
                                      uint32_t row) noexcept {
  return bm != nullptr && ((bm[row >> 6U] >> (row & 63U)) & 1ULL) != 0ULL;
}

inline void SetNullBitRange(uint64_t* bm, uint32_t begin,
                            uint32_t end) noexcept {
  if (begin >= end) return;
  const size_t first_w = begin >> 6U;
  const size_t last_w = (end - 1U) >> 6U;
  const uint64_t first_mask = ~uint64_t{0} << (begin & 63U);
  const uint32_t end_rem = end & 63U;
  const uint64_t last_mask =
      end_rem == 0 ? ~uint64_t{0} : ((uint64_t{1} << end_rem) - 1ULL);
  if (first_w == last_w) {
    bm[first_w] |= (first_mask & last_mask);
    return;
  }
  bm[first_w] |= first_mask;
  for (size_t w = first_w + 1; w < last_w; ++w) {
    bm[w] = ~uint64_t{0};
  }
  bm[last_w] |= last_mask;
}

}  // namespace tile_detail

enum class TileJoinPositionSide : uint8_t {
  kNone = 0,
  kLeft = 1,
  kRight = 2,
};

// Grant-billed columnar TileView builder layered over TileColumnWriter and
// TileArena (L22: 64B alignment + 64B zeroed tail padding,
// `null_bm == nullptr <=> null_count == 0`).
//
// - Column writers are allocated lazily on the first non-NULL value, so empty
//   tiles allocate 0 bytes and all-NULL columns emit `MakeConstNull`.
// - Unless `exact_capacity` is true, allocation starts at `min(max_rows, 64)`
//   (or the first batch's row count if larger) and grows 4x up to `max_rows`
//   so small batches on wide schemas stay inside tight OOC grants.
// - Losslessly promotes columns when runtime values diverge from the initial
//   layout (`kNull` -> inferred, `kDec64` -> `kDec128` -> `kBoxedValue`, and
//   `kBoxedValue` for ARRAY/STRUCT/JSON/VECTOR/INT64-tag-4/mixed-collation/
//   heterogeneous values).
// - Zero-column tiles (`ColumnCount() == 0` with `Size() > 0`) and optional
//   `RowPosition` sidebands are supported. Passing a valid `RowPosition` when
//   `keep_positions` is false lazily enables and backfills the sideband.
// - On any allocation failure during `Append*` or `Finish`, `Abort()` rewinds
//   `arena` to the `Reset` watermark and marks the builder inactive. Like
//   `TileColumnWriter`, the destructor does not rewind `arena`; callers that
//   abandon a live builder early should call `Abort()`.
class TileBuilder {
 public:
  // Keep `kNullRowIndex` (`UINT32_MAX`) reserved as the NULL-row sentinel.
  static constexpr uint32_t kMaxRows = kNullRowIndex - 1U;

  TileBuilder() = default;
  TileBuilder(const TileBuilder&) = delete;
  TileBuilder& operator=(const TileBuilder&) = delete;
  TileBuilder(TileBuilder&&) noexcept = default;
  TileBuilder& operator=(TileBuilder&&) noexcept = default;
  ~TileBuilder() = default;

  void Reset(TileArena& arena, const Schema& schema, uint32_t max_rows,
             bool keep_positions = false, bool exact_capacity = false,
             AliasSetId alias_set = ReprFacts::kUnknownAliasSet);
  void ResetUntyped(TileArena& arena, size_t col_count, uint32_t max_rows,
                    bool keep_positions = false, bool exact_capacity = false,
                    AliasSetId alias_set = ReprFacts::kUnknownAliasSet);
  void ResetFromColumns(TileArena& arena, std::span<const TileColumnView> proto,
                        uint32_t max_rows, bool keep_positions = false,
                        bool exact_capacity = false,
                        AliasSetId alias_set = ReprFacts::kUnknownAliasSet);

  [[nodiscard]] bool Active() const noexcept { return active_; }
  [[nodiscard]] size_t ColumnCount() const noexcept { return cols_.size(); }
  [[nodiscard]] uint32_t Size() const noexcept { return rows_; }
  [[nodiscard]] bool Empty() const noexcept { return rows_ == 0; }
  [[nodiscard]] uint32_t MaxRows() const noexcept { return max_rows_; }
  [[nodiscard]] uint32_t Remaining() const noexcept {
    return max_rows_ > rows_ ? max_rows_ - rows_ : 0;
  }
  [[nodiscard]] bool Full() const noexcept { return rows_ >= max_rows_; }

  [[nodiscard]] Status AppendRow(const Row& row, RowPosition pos = {});
  [[nodiscard]] Status AppendCombinedRow(const Row& left, const Row& right,
                                         RowPosition pos = {});
  [[nodiscard]] Status AppendNullPaddedRow(const Row& present,
                                           size_t null_width, bool null_on_left,
                                           RowPosition pos = {});
  [[nodiscard]] Status AppendNullBatch(uint32_t count);

  // Gathers `logical_rows` (indexed into `src`'s logical row space; supports
  // `kNullRowIndex` for NULL-extended rows). `slots == std::nullopt` selects
  // all columns of `src`; an empty span selects 0 columns. When `copy_strings`
  // is false, `src`'s `BufferPin`s are retained on the finished `TileView`;
  // if `src` borrows unpinned strings from a `TileArena`, the caller must keep
  // that arena alive for the lifetime of the finished `TileView`.
  [[nodiscard]] Status AppendGather(
      const TileView& src, std::span<const uint32_t> logical_rows,
      std::optional<std::span<const size_t>> slots = std::nullopt,
      bool copy_strings = true);

  // Gathers aligned `(left_rows[i], right_rows[i])` pairs (either may contain
  // `kNullRowIndex` for outer-join padding) into `[0, left_n)` and
  // `[left_n, left_n + right_n)`.
  [[nodiscard]] Status AppendJoinedGather(
      const TileView& left, std::span<const uint32_t> left_rows,
      const TileView& right, std::span<const uint32_t> right_rows,
      std::optional<std::span<const size_t>> left_slots = std::nullopt,
      std::optional<std::span<const size_t>> right_slots = std::nullopt,
      bool copy_strings = true,
      TileJoinPositionSide pos_side = TileJoinPositionSide::kNone);

  // Commits all columns into `*out` and deactivates this builder.
  [[nodiscard]] Status Finish(TileView* out);

  // Idempotent rollback to the `Reset` arena watermark.
  void Abort() noexcept;

 private:
  struct ColState {
    ValueType logical_type{ValueType::kNull};
    PhysType phys_type{};
    Collation collation{Collation::kNone};
    uint8_t precision{0};
    bool is_bool{false};
    bool is_json{false};
    bool is_heterogeneous{false};
    bool has_mixed_collation{false};
    bool observed_collation{false};
    bool has_non_null{false};
    uint32_t null_count{0};
    TileColumnWriter writer;
  };

  void InitCommon(TileArena& arena, uint32_t max_rows, bool keep_positions,
                  bool exact_capacity, AliasSetId alias_set) noexcept;
  [[nodiscard]] Status CheckCanAppend(size_t add_rows) const noexcept;
  [[nodiscard]] Status EnsureCapacity(uint32_t need);
  [[nodiscard]] Status EnsurePositions(uint32_t existing_rows);
  [[nodiscard]] Status EnsureWriter(ColState& col, uint32_t existing_rows);
  [[nodiscard]] TileColumnWriter::Options WriterOptions(
      const ColState& col) const noexcept;
  [[nodiscard]] Status WidenDec64ToDec128(ColState& col,
                                          uint32_t existing_rows);
  [[nodiscard]] Status PromoteToBoxed(ColState& col, uint32_t existing_rows,
                                      bool mark_heterogeneous,
                                      bool mark_mixed_collation,
                                      bool mark_json);
  [[nodiscard]] Status AppendNull(ColState& col, uint32_t row_idx) noexcept;
  [[nodiscard]] Status AppendValue(ColState& col, uint32_t row_idx,
                                   const Value& value);
  [[nodiscard]] Status AppendGatherColumn(
      ColState& dst, const TileColumnView& src, const uint32_t* src_sel,
      std::span<const uint32_t> logical_rows, uint32_t base_row,
      bool copy_strings);
  [[nodiscard]] Status RecordPosition(uint32_t row_idx, const RowPosition& pos);
  [[nodiscard]] Status FailAndAbort(Status st) noexcept;

  TileArena* arena_{nullptr};
  TileArena::Watermark start_mark_{};
  std::vector<ColState> cols_;
  std::vector<BufferPin> pins_;
  RowPosition* positions_{nullptr};
  uint32_t rows_{0};
  uint32_t alloc_cap_{0};
  uint32_t max_rows_{0};
  AliasSetId alias_set_{ReprFacts::kUnknownAliasSet};
  bool keep_positions_{false};
  bool exact_capacity_{false};
  bool active_{false};
};

// Packs `slice` into a dense, L22-compliant `TileView` backed by `arena` using
// `TileBuilder` with `exact_capacity = true`. When `positions` is non-empty,
// its length must match `slice.size()`.
[[nodiscard]] Status PackRowSpanToTile(
    const Schema& output_schema, std::span<const Row> slice, TileArena& arena,
    TileView* out, std::span<const RowPosition> positions = {});

// Reusable row staging buffer for row-to-tile `PipelineSource`s.
//
// Sources pull `Row`s (and optional `RowPosition`s) into this buffer before
// invoking `Flush()`. If `TileBuilder::AppendRow` or `Finish` fails (e.g.,
// `kMemoryLimitExceeded` followed by a `kFailedPull` retry), `Flush()` rewinds
// `arena` and leaves staged rows intact so the retry drains them without
// re-reading or dropping rows from a non-rewindable upstream cursor. Callers
// should advance output counters only by the row count returned by `Flush()`.
class StagedRowTileBuffer {
 public:
  StagedRowTileBuffer() = default;
  StagedRowTileBuffer(const StagedRowTileBuffer&) = delete;
  StagedRowTileBuffer& operator=(const StagedRowTileBuffer&) = delete;
  StagedRowTileBuffer(StagedRowTileBuffer&&) noexcept = default;
  StagedRowTileBuffer& operator=(StagedRowTileBuffer&&) noexcept = default;
  ~StagedRowTileBuffer() = default;

  [[nodiscard]] bool Empty() const noexcept { return cursor_ >= rows_.size(); }
  [[nodiscard]] size_t Size() const noexcept { return rows_.size() - cursor_; }

  // Pre-reserves space for at least `cap` staged rows before pulling from a
  // non-rewindable cursor so subsequent `Push*` calls stay allocation-free.
  [[nodiscard]] Status Reserve(size_t cap, bool keep_positions = false);
  [[nodiscard]] Status Push(Row row, RowPosition pos = {});
  [[nodiscard]] Status PushCombined(const Row& left, const Row& right,
                                    RowPosition pos = {});
  [[nodiscard]] Status PushNullPadded(const Row& present, size_t null_width,
                                      bool null_on_left, RowPosition pos = {});

  // Packs up to `min(Size(), max_rows, TileBuilder::kMaxRows)` staged rows
  // into `*out` using `arena`. Uses `TileBuilder::Reset(arena, *schema, ...)`
  // when `schema != nullptr` matches the first row's width, else
  // `ResetUntyped`. Returns the number of committed rows (0 if empty or
  // `max_rows == 0`). On error, leaves staged rows and cursor untouched. When
  // drained under spill pressure (`grant->SpillRequested()`), releases vector
  // capacity immediately.
  [[nodiscard]] StatusOr<size_t> Flush(TileArena& arena, TileView* out,
                                       size_t max_rows,
                                       const Schema* schema = nullptr,
                                       bool keep_positions = false,
                                       const QueryMemoryGrant* grant = nullptr);

  void Release() noexcept;

 private:
  void CompactIfNeeded() noexcept;
  [[nodiscard]] Status AppendRowWithPos(Row row, RowPosition pos);

  std::vector<Row> rows_;
  std::vector<RowPosition> positions_;
  size_t cursor_{0};
  bool keep_positions_{false};
};

}  // namespace tinylamb

#endif  // TINYLAMB_EXECUTOR_DETAIL_OOC_TILE_BUILDER_HPP
