/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#ifndef TINYLAMB_EXPRESSION_DATA_CHUNK_HPP
#define TINYLAMB_EXPRESSION_DATA_CHUNK_HPP

#include <cassert>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <span>
#include <string>
#include <vector>

#include "common/log_message.hpp"
#include "common/value_type.hpp"
#include "expression/zone_map.hpp"
#include "page/row_position.hpp"
#include "type/collation.hpp"
#include "type/row.hpp"
#include "type/schema.hpp"
#include "type/value.hpp"

namespace tinylamb {

class ColumnVector;
class SelectionVector;

inline constexpr size_t kDefaultVectorSize = 1024;

class ColumnVector {
 public:
  explicit ColumnVector(ValueType type = ValueType::kNull,
                        size_t capacity = kDefaultVectorSize);

  void Append(const Value& value);
  void Append(Value&& value);
  // Copies one value from another column without boxing it into a Value.
  // The source must share this column's type (or be an all-null kNull column).
  void AppendFrom(const ColumnVector& source, size_t index);
  void AppendRange(const ColumnVector& source);
  // Copies a contiguous slice `[offset, offset + count)` from `source` using
  // bulk memcpy/vector insert for fixed-width types and word-level null copies.
  void AppendSlice(const ColumnVector& source, size_t offset, size_t count);
  // Gathers `count` rows at `selection[0..count-1]` from `source` column-wise
  // without per-row type dispatch.
  void AppendGatherFrom(const ColumnVector& source, const uint32_t* selection,
                        size_t count);
  void AppendNullBatch(size_t count, ZoneMap* zone_map = nullptr);
  void AppendIntBatch(ValueType type, bool is_unsigned, const int64_t* values,
                      const uint8_t* nulls, size_t count,
                      ZoneMap* zone_map = nullptr);
  void AppendDoubleBatch(const double* values, const uint8_t* nulls,
                         size_t count, ZoneMap* zone_map = nullptr);
  void AppendStringViewBatch(const std::string_view* values,
                             const uint8_t* nulls, size_t count,
                             ZoneMap* zone_map = nullptr);
  void AppendDictCodeBatch(
      const std::shared_ptr<const std::vector<std::string>>& dict,
      const uint8_t* codes, const uint8_t* nulls, size_t count,
      ZoneMap* zone_map = nullptr);
  void Reset();
  void Reserve(size_t capacity);
  void ReserveAdditional(size_t extra);

  [[nodiscard]] ValueType Type() const { return type_; }
  [[nodiscard]] size_t Size() const { return size_; }
  [[nodiscard]] bool Empty() const { return size_ == 0; }
  [[nodiscard]] bool IsNull(size_t index) const;
  [[nodiscard]] Value ValueAt(size_t index) const;
  [[nodiscard]] const std::vector<uint64_t>& NullBitmap() const {
    return null_bitmap_;
  }
  [[nodiscard]] const std::vector<int64_t>& IntegerData() const {
    return integers_;
  }
  [[nodiscard]] const std::vector<double>& DoubleData() const {
    return doubles_;
  }
  [[nodiscard]] const std::vector<std::string>& StringData() const {
    if (!dict_materialized_) {
      MaterializeDictStrings();
    }
    return strings_;
  }
  [[nodiscard]] bool HasDictCodes() const noexcept {
    return !dict_materialized_ && dict_entries_ != nullptr &&
           dict_codes_.size() >= size_;
  }
  [[nodiscard]] const uint8_t* DictCodes() const noexcept {
    return dict_codes_.data();
  }
  [[nodiscard]] const std::vector<std::string>& DictEntries() const noexcept {
    return *dict_entries_;
  }
  [[nodiscard]] const std::vector<Value>& NestedData() const noexcept {
    return nested_;
  }

  [[nodiscard]] bool IsUnsigned() const { return unsigned_; }
  void SetUnsigned(bool value) { unsigned_ = value; }
  [[nodiscard]] bool IsHeterogeneous() const { return heterogeneous_; }
  [[nodiscard]] bool AllowHeterogeneous() const noexcept {
    return allow_heterogeneous_;
  }
  void SetAllowHeterogeneous(bool allow) { allow_heterogeneous_ = allow; }
  [[nodiscard]] size_t RecycledStringCountForTest() const noexcept {
    return string_spare_.size();
  }
  // Returns false (no-op) when non-empty. Callers relying on rebind must check.
  bool RebindEmptyType(ValueType type, bool is_unsigned,
                       Collation collation = Collation::kNone) {
    if (size_ != 0) {
      return false;
    }
    type_ = type;
    unsigned_ = is_unsigned;
    heterogeneous_ = false;
    allow_heterogeneous_ = true;
    // Empty columns report ColumnCollation() == kNone; drop stale buffers so
    // RSS tracks the active binding.
    collation_ = type == ValueType::kVarChar ? collation : Collation::kNone;
    observed_collation_ = collation_ != Collation::kNone;
    mixed_collation_ = false;
    std::vector<uint64_t>().swap(null_bitmap_);
    std::vector<int64_t>().swap(integers_);
    std::vector<double>().swap(doubles_);
    std::vector<std::string>().swap(strings_);
    std::vector<std::string>().swap(string_spare_);
    std::vector<uint8_t>().swap(dict_codes_);
    dict_entries_.reset();
    dict_materialized_ = true;
    std::vector<Value>().swap(nested_);
    return true;
  }
  // VARCHAR only: shared collator across all rows (degrades to kNone on mix).
  [[nodiscard]] Collation ColumnCollation() const {
    return Empty() || mixed_collation_ ? Collation::kNone : collation_;
  }
  [[nodiscard]] bool HasMixedCollation() const noexcept {
    return mixed_collation_;
  }

  [[nodiscard]] Value AggregateLogicalAnd(
      const SelectionVector* sel = nullptr) const;
  [[nodiscard]] Value AggregateLogicalOr(
      const SelectionVector* sel = nullptr) const;
  [[nodiscard]] Value AggregateBitAnd(
      const SelectionVector* sel = nullptr) const;
  [[nodiscard]] Value AggregateBitOr(
      const SelectionVector* sel = nullptr) const;
  [[nodiscard]] Value AggregateBitXor(
      const SelectionVector* sel = nullptr) const;

 private:
  template <typename ValRef>
  void AppendImpl(ValRef&& value);
  template <typename IdxFn>
  void AppendIndexedFrom(const ColumnVector& source, size_t offset,
                         size_t count, const uint32_t* selection,
                         IdxFn&& index_at);
  void ResizeBitmapForAppend(size_t count);
  bool PrepareBatchAppend(const ColumnVector& source);
  [[nodiscard]] Value AggregateLogical(bool is_and,
                                       const SelectionVector* sel) const;
  [[nodiscard]] Value AggregateBit(uint8_t kind, uint64_t init,
                                   const SelectionVector* sel) const;
  void ObserveCollation(const Value& value);
  void ObserveCollationValue(Collation observed);
  void ObserveSourceCollation(const ColumnVector& source);
  bool PrepareAppendScalar(ValueType in_type, bool in_unsigned,
                           std::string_view mismatch_msg);
  bool PrepareTypedBatch(ValueType vt, bool want_unsigned,
                         bool check_plain_text = false);
  void PushRecycledString(std::string_view sv);
  void PushRecycledEmptyString();
  void AppendDefault();
  void EnsureNullBit(size_t index, bool is_null);
  void MaterializeInferredStorage();
  void MaterializeDictStrings() const;
  void PromoteToHeterogeneous();

  ValueType type_;
  bool unsigned_{false};
  bool allow_heterogeneous_{true};
  bool heterogeneous_{false};
  Collation collation_{Collation::kNone};
  bool observed_collation_{false};
  bool mixed_collation_{false};
  size_t size_{0};
  std::vector<uint64_t> null_bitmap_;
  std::vector<int64_t> integers_;
  std::vector<double> doubles_;
  mutable std::vector<std::string> strings_;
  mutable std::vector<std::string> string_spare_;
  std::shared_ptr<const std::vector<std::string>> dict_entries_;
  std::vector<uint8_t> dict_codes_;
  mutable bool dict_materialized_{true};
  std::vector<Value> nested_;
};

// A fixed-schema, column-oriented batch. Row positions travel with the batch
// so mutation and index operators can retain tuple identity.
class DataChunk {
 public:
  DataChunk() = default;
  explicit DataChunk(const Schema& schema,
                     size_t capacity = kDefaultVectorSize);
  explicit DataChunk(const std::vector<ValueType>& types,
                     size_t capacity = kDefaultVectorSize);

  void Initialize(const Schema& schema, size_t capacity = kDefaultVectorSize);
  void Initialize(const std::vector<ValueType>& types,
                  size_t capacity = kDefaultVectorSize);
  void Reset();
  void Reset(const Schema& schema, size_t capacity = kDefaultVectorSize);
  void Reserve(size_t capacity);

  void Append(const Row& row, RowPosition position = RowPosition());
  void Append(Row&& row, RowPosition position = RowPosition());
  // T1312: same "copy one element from a same-shape container" operation as
  // ColumnVector::AppendFrom — the old 2-arg Append overload hid that among
  // Append(Row) variants.
  void AppendFrom(const DataChunk& source, size_t row_index);
  // Appends one row assembled column-wise from `sources` without
  // materializing an intermediate Row.  On an empty chunk the layout is
  // inferred from the source column types.
  void AppendRowFromColumns(const std::vector<const ColumnVector*>& sources,
                            size_t row_index,
                            RowPosition position = RowPosition());
  // Appends the rows picked by a selection vector without materializing
  // intermediate Rows.  Every index must be < source.Size(); on an empty
  // chunk the layout is inferred from the source column types.
  void AppendGather(const DataChunk& source, const uint32_t* selection,
                    size_t count);
  // Appends joined rows gathered from `(left[left_sel[i]] ||
  // right[right_sel[i]])` column-wise without materializing intermediate Rows.
  // Both inputs must be materialized (`!HasSelection()`).
  void AppendJoinedGather(const DataChunk& left, const uint32_t* left_sel,
                          const DataChunk& right, const uint32_t* right_sel,
                          size_t count, bool position_from_left,
                          bool update_zone_maps = true);
  // Appends all rows of `source` column-wise (slice copy + zone-map merge),
  // inferring layout and column names on an empty chunk.
  void AppendChunk(const DataChunk& source);
  void AppendGatherProjected(const DataChunk& source, const uint32_t* selection,
                             size_t count,
                             std::span<const size_t> projected_cols);
  // Zero-copy adoption of pre-evaluated ColumnVectors (avoids row-wise
  // transpose). Copies RowPositions only if `pos_source` carries them, and
  // populates ZoneMaps only when requested.
  void AdoptColumns(std::vector<ColumnVector> cols, size_t row_count,
                    const DataChunk* pos_source = nullptr,
                    bool populate_zone_maps = false);
  // Zero-copy in-place column subset/reorder preserving rows and selection.
  void ProjectColumnsInPlace(std::span<const size_t> projected_cols);

  [[nodiscard]] Row RowAt(size_t row_index) const;
  [[nodiscard]] const RowPosition& PositionAt(size_t row_index) const {
    // CHECK is active in release builds; assert() vanishes under NDEBUG and
    // leaves the vector subscript unchecked.
    CHECK_MSG(row_index < Size(), "DataChunk::PositionAt out of range");
    const size_t phys = MapRowIndex(row_index);
    if (phys >= positions_.size()) {
      static const RowPosition kInvalidPos{};
      return kInvalidPos;
    }
    return positions_[phys];
  }
  void SetPositionAt(size_t row_index, RowPosition pos) {
    CHECK_MSG(row_index < Size(), "DataChunk::SetPositionAt out of range");
    const size_t phys = MapRowIndex(row_index);
    if (positions_.size() < size_) {
      positions_.resize(size_);
    }
    positions_[phys] = pos;
  }
  [[nodiscard]] size_t Size() const {
    return has_selection_ ? selection_.size() : size_;
  }
  [[nodiscard]] bool Empty() const { return Size() == 0; }
  [[nodiscard]] size_t PhysicalSize() const noexcept { return size_; }
  [[nodiscard]] bool RebindsOnFirstRow() const noexcept {
    return rebind_on_first_row_;
  }
  [[nodiscard]] bool HasSelection() const noexcept { return has_selection_; }
  [[nodiscard]] std::span<const uint32_t> Selection() const noexcept {
    return selection_;
  }
  [[nodiscard]] size_t MapRowIndex(size_t logical_index) const noexcept {
    return has_selection_ ? static_cast<size_t>(selection_[logical_index])
                          : logical_index;
  }
  // Attaches physical row indices `[0, PhysicalSize())` lazily.
  void SetSelection(std::span<const uint32_t> physical_indices);
  // Slices logical view to `[offset, offset + count)` without copying data.
  void SliceInPlace(size_t offset, size_t count);
  // Compacts chunk so HasSelection() == false; reuses `scratch` when given.
  void MaterializeSelection(DataChunk* scratch = nullptr);
  [[nodiscard]] size_t ColumnCount() const { return columns_.size(); }
  [[nodiscard]] bool HasLayout(const Schema& schema) const;
  // Verifies HasLayout(schema) and case-insensitive column-name order match
  // (all-unnamed chunks pass).
  [[nodiscard]] bool HasNamedLayout(const Schema& schema) const;
  [[nodiscard]] const ColumnVector& ColumnAt(size_t index) const {
    CHECK_MSG(index < columns_.size(), "DataChunk::ColumnAt out of range");
    return columns_[index];
  }
  [[nodiscard]] ColumnVector& ColumnAt(size_t index) {
    CHECK_MSG(index < columns_.size(), "DataChunk::ColumnAt out of range");
    return columns_[index];
  }
  [[nodiscard]] const ZoneMap& ZoneMapAt(size_t index) const {
    CHECK_MSG(index < zone_maps_.size(), "DataChunk::ZoneMapAt out of range");
    return zone_maps_[index];
  }
  // Borrows zone_maps_; valid only within the current batch-append scope.
  [[nodiscard]] ZoneMap* MutableZoneMapAt(size_t index) {
    CHECK_MSG(index < zone_maps_.size(),
              "DataChunk::MutableZoneMapAt out of range");
    return &zone_maps_[index];
  }
  void CommitBatchAppend(size_t appended_rows);

  [[nodiscard]] Value AggregateLogicalAnd(
      size_t col_idx, const SelectionVector* sel = nullptr) const;
  [[nodiscard]] Value AggregateLogicalOr(
      size_t col_idx, const SelectionVector* sel = nullptr) const;
  [[nodiscard]] Value AggregateBitAnd(
      size_t col_idx, const SelectionVector* sel = nullptr) const;
  [[nodiscard]] Value AggregateBitOr(
      size_t col_idx, const SelectionVector* sel = nullptr) const;
  [[nodiscard]] Value AggregateBitXor(
      size_t col_idx, const SelectionVector* sel = nullptr) const;

 private:
  template <typename TypeFn, typename UnsignedFn, typename NameFn>
  void InitializeImpl(size_t n, TypeFn&& type_at, UnsignedFn&& unsigned_at,
                      NameFn&& name_at, size_t capacity, bool schema_fixed,
                      bool rebind_on_first);
  template <typename TypeFn, typename UnsignedFn>
  void RebindEmptyLayout(size_t n, TypeFn&& type_at, UnsignedFn&& unsigned_at);
  template <typename TypeFn, typename UnsignedFn>
  void EnsureColumnsLayout(size_t n, TypeFn&& type_at,
                           UnsignedFn&& is_unsigned_at,
                           const char* mismatch_msg);
  void AppendPositionsSlice(const DataChunk& source, size_t start,
                            size_t count);
  void AppendPositionsGather(const DataChunk& source, const uint32_t* selection,
                             size_t count);
  template <typename ColIdxFn>
  void AppendGatherColsPhysical(const DataChunk& source,
                                const uint32_t* selection, size_t count,
                                size_t dst_cols, ColIdxFn&& src_col_at);
  template <typename Fn>
  [[nodiscard]] Value AggregateCol(size_t col_idx, const char* op_name,
                                   const SelectionVector* sel, Fn&& fn) const;
  template <typename RowRef>
  void AppendRowImpl(RowRef&& row, RowPosition position);
  void EnsureLayout(const Row& row);
  [[nodiscard]] const RowPosition& PositionAtPhysical(
      size_t phys_index) const noexcept {
    if (phys_index >= positions_.size()) {
      static const RowPosition kInvalidPos{};
      return kInvalidPos;
    }
    return positions_[phys_index];
  }
  void AppendGatherPhysical(const DataChunk& source,
                            const uint32_t* phys_selection, size_t count);
  void AppendGatherProjectedPhysical(const DataChunk& source,
                                     const uint32_t* phys_selection,
                                     size_t count,
                                     std::span<const size_t> projected_cols);

  std::vector<ColumnVector> columns_;
  std::vector<ColumnVector> spare_columns_;
  std::vector<std::string> column_names_;
  std::vector<ZoneMap> zone_maps_;
  std::vector<RowPosition> positions_;
  std::vector<uint32_t> selection_;
  size_t size_{0};
  bool has_selection_{false};
  bool schema_fixed_{false};
  bool rebind_on_first_row_{true};
};

}  // namespace tinylamb

#endif  // TINYLAMB_EXPRESSION_DATA_CHUNK_HPP
