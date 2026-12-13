/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#ifndef TINYLAMB_EXECUTOR_DATA_CHUNK_HPP
#define TINYLAMB_EXECUTOR_DATA_CHUNK_HPP

#include <cassert>
#include <cstddef>
#include <cstdint>
#include <span>
#include <string>
#include <vector>

#include "common/log_message.hpp"
#include "executor/zone_map.hpp"
#include "page/row_position.hpp"
#include "type/collation.hpp"
#include "type/row.hpp"
#include "type/schema.hpp"
#include "type/value.hpp"
#include "type/value_type.hpp"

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
  // Appends `count` non-null boolean cells from a 0/1 byte array (the JIT
  // filter's output): all rows land in the int64 payload storage with an
  // empty null bitmap region, skipping one Value construction per row.
  void AppendBoolBatch(const uint8_t* bits, size_t count);
  void AppendNullBatch(size_t count, ZoneMap* zone_map = nullptr);
  void AppendIntBatch(ValueType type, bool is_unsigned, const int64_t* values,
                      const uint8_t* nulls, size_t count,
                      ZoneMap* zone_map = nullptr);
  void AppendDoubleBatch(const double* values, const uint8_t* nulls,
                         size_t count, ZoneMap* zone_map = nullptr);
  void AppendStringViewBatch(const std::string_view* values,
                             const uint8_t* nulls, size_t count,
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
    return strings_;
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
  // Returns false (and changes nothing) when the column is not empty. Callers
  // that rely on the rebind must check the result; the old void form silently
  // left the old type in place while the caller believed it had changed.
  bool RebindEmptyType(ValueType type, bool is_unsigned,
                       Collation collation = Collation::kNone) {
    // assert() disappears under NDEBUG; leaving stale integers_/doubles_
    // data behind a changed type_ would make ValueAt() silently wrong.
    if (size_ != 0) {
      return false;
    }
    type_ = type;
    unsigned_ = is_unsigned;
    heterogeneous_ = false;
    // An empty rebind is a fresh column: do not carry the previous schema's
    // heterogeneous constraint into the new binding (DataChunk::Reset does
    // the same).
    allow_heterogeneous_ = true;
    // The column is empty, so no existing cell is observable. Still drop the
    // storage (and collation state) left by the previous binding: assert() is
    // gone under NDEBUG, and appending the new type without this would let
    // ValueAt() read the old integers_/doubles_/strings_ payload.
    // `collation` comes from the frame/schema, not from an observed cell;
    // ColumnCollation() reports kNone while Empty() so an empty column never
    // announces a COLLATE to downstream key selection.
    collation_ = type == ValueType::kVarChar ? collation : Collation::kNone;
    observed_collation_ = collation_ != Collation::kNone;
    mixed_collation_ = false;
    // clear() keeps capacity: a huge VARCHAR batch would keep its strings_
    // buffer alive after being rebound to INT64. Swap with an empty vector so
    // RSS follows the current binding rather than the previous peak.
    std::vector<uint64_t>().swap(null_bitmap_);
    std::vector<int64_t>().swap(integers_);
    std::vector<double>().swap(doubles_);
    std::vector<std::string>().swap(strings_);
    std::vector<std::string>().swap(string_spare_);
    std::vector<Value>().swap(nested_);
    return true;
  }
  // VARCHAR only: the collator shared by every value in this column, so a
  // value that arrived tagged (COLLATE) leaves the batch carrying it and the
  // sort/group stages downstream keep folding the same way they would have
  // row-at-a-time. A column that mixes collators degrades to the engine
  // default (binary) rather than folding some rows and not others.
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
  void ObserveCollation(const Value& value);
  void ObserveSourceCollation(const ColumnVector& source);
  void PushRecycledString(std::string_view sv);
  void PushRecycledEmptyString();
  void AppendDefault();
  void EnsureNullBit(size_t index, bool is_null);
  void MaterializeInferredStorage();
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
  std::vector<std::string> strings_;
  std::vector<std::string> string_spare_;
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
                          size_t count, bool position_from_left);
  // Appends all rows of `source` column-wise (slice copy + zone-map merge),
  // inferring layout and column names on an empty chunk.
  void AppendChunk(const DataChunk& source);
  void AppendGatherProjected(const DataChunk& source, const uint32_t* selection,
                             size_t count,
                             std::span<const size_t> projected_cols);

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
  // Attaches a lazy selection vector referencing physical row indices in
  // `[0, PhysicalSize())`. Downstream operators that support selection inputs
  // avoid copying columns until MaterializeSelection() is invoked.
  void SetSelection(std::span<const uint32_t> physical_indices);
  // Composes a logical selection (`[0, Size())`) onto the current chunk in
  // place without copying column data.
  void ApplySelectionInPlace(std::span<const uint32_t> logical_indices);
  // Slices the logical row view to `[offset, offset + count)` in place without
  // copying column data.
  void SliceInPlace(size_t offset, size_t count);
  // Compacts the chunk so `HasSelection() == false` and every ColumnVector has
  // dense physical storage matching `Size()`. When `scratch` is supplied, its
  // buffers are reused to avoid fresh allocations.
  void MaterializeSelection(DataChunk* scratch = nullptr);
  [[nodiscard]] size_t ColumnCount() const { return columns_.size(); }
  [[nodiscard]] bool HasLayout(const Schema& schema) const;
  // Like HasLayout, and also verifies the chunk's column names match `schema`
  // in order (case-insensitively), preventing slot aliasing when two
  // same-typed columns are swapped or renamed. A chunk initialized with an
  // all-unnamed positional schema (e.g. ConstantExecutor(rows)) has no
  // conflicting names and is accepted once HasLayout(schema) holds.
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
  // The returned pointer borrows zone_maps_: any operation that changes the
  // column count (EnsureLayout/Initialize/Reset) may reallocate and invalidate
  // it. Use it only within the current batch-append scope.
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

#endif  // TINYLAMB_EXECUTOR_DATA_CHUNK_HPP
