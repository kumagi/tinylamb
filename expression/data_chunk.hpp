/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#ifndef TINYLAMB_EXPRESSION_DATA_CHUNK_HPP
#define TINYLAMB_EXPRESSION_DATA_CHUNK_HPP

#include <algorithm>
#include <cassert>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <memory>
#include <span>
#include <string>
#include <string_view>
#include <type_traits>
#include <vector>

#include "common/log_message.hpp"
#include "common/value_type.hpp"
#include "expression/selection_vector.hpp"
#include "expression/zone_map.hpp"
#include "page/row_position.hpp"
#include "type/collation.hpp"
#include "type/row.hpp"
#include "type/schema.hpp"
#include "type/value.hpp"

namespace tinylamb {

class ColumnVector;

inline constexpr size_t kDefaultVectorSize = 1024;

// DuckDB-style 16-byte string descriptor:
//   - len <= 12: inline in `inlined[12]` (zero pointer chase, zero malloc)
//   - len > 12:  4-byte `prefix` + 8-byte `ptr` into a chunk-owned StringArena
struct StringSlice {
  static constexpr uint32_t kInlineLimit = 12;
  uint32_t length{0};
  char prefix[4]{};
  union {
    const char* ptr;
    char inlined_tail[8];
  } tail{};

  [[nodiscard]] bool IsInlined() const noexcept {
    return length <= kInlineLimit;
  }
  [[nodiscard]] const char* Data() const noexcept {
    return IsInlined() ? prefix : tail.ptr;
  }
  [[nodiscard]] std::string_view View() const noexcept {
    return {Data(), length};
  }
  [[nodiscard]] uint32_t PrefixU32() const noexcept {
    uint32_t v = 0;
    std::memcpy(&v, prefix, 4);
    return v;
  }
  [[nodiscard]] bool IsZeroPadded() const noexcept {
    if (!IsInlined()) {
      return true;
    }
    unsigned char raw[16];
    std::memcpy(raw, this, sizeof(raw));
    for (size_t i = 4U + length; i < sizeof(raw); ++i) {
      if (raw[i] != 0) {
        return false;
      }
    }
    return true;
  }
  [[nodiscard]] bool Equals(const StringSlice& o) const noexcept {
    assert(IsZeroPadded() && "StringSlice lhs must be zero-padded");
    assert(o.IsZeroPadded() && "StringSlice rhs must be zero-padded");
    uint64_t lhs_lo = 0;
    uint64_t rhs_lo = 0;
    std::memcpy(&lhs_lo, this, sizeof(lhs_lo));
    std::memcpy(&rhs_lo, &o, sizeof(rhs_lo));
    if (lhs_lo != rhs_lo) {
      return false;
    }
    if (IsInlined()) {
      uint64_t lhs_hi = 0;
      uint64_t rhs_hi = 0;
      std::memcpy(&lhs_hi, reinterpret_cast<const char*>(this) + 8,
                  sizeof(lhs_hi));
      std::memcpy(&rhs_hi, reinterpret_cast<const char*>(&o) + 8,
                  sizeof(rhs_hi));
      return lhs_hi == rhs_hi;
    }
    return std::memcmp(tail.ptr + 4, o.tail.ptr + 4, length - 4) == 0;
  }
  static StringSlice MakeInline(std::string_view sv) noexcept {
    assert(sv.size() <= kInlineLimit &&
           "StringSlice::MakeInline exceeds kInlineLimit");
    StringSlice s;
    std::memset(&s, 0, sizeof(s));
    s.length = static_cast<uint32_t>(sv.size());
    if (!sv.empty()) {
      const size_t head = std::min<size_t>(sv.size(), 4);
      std::memcpy(s.prefix, sv.data(), head);
      if (sv.size() > 4) {
        std::memcpy(s.tail.inlined_tail, sv.data() + 4, sv.size() - 4);
      }
    }
    return s;
  }
  static StringSlice MakePointer(const char* ptr, uint32_t len) noexcept {
    assert(len > kInlineLimit &&
           "StringSlice::MakePointer requires len > kInlineLimit");
    assert(ptr != nullptr && "StringSlice::MakePointer requires non-null ptr");
    StringSlice s;
    s.length = len;
    std::memcpy(s.prefix, ptr, 4);
    s.tail.ptr = ptr;
    return s;
  }
};
static_assert(sizeof(StringSlice) == 16, "StringSlice must be 16 bytes");
static_assert(alignof(StringSlice) == 8, "StringSlice must be 8-byte aligned");
static_assert(std::is_standard_layout_v<StringSlice>);
static_assert(std::is_trivially_copyable_v<StringSlice>);
static_assert(offsetof(StringSlice, length) == 0);
static_assert(offsetof(StringSlice, prefix) == 4);
static_assert(offsetof(StringSlice, tail) == 8);
static_assert(sizeof(decltype(StringSlice::tail)) == 8);
static_assert(sizeof(const char*) == 8);
static_assert(std::has_unique_object_representations_v<StringSlice>);

class StringArena {
 public:
  static constexpr size_t kDefaultSlabBytes = 4096;
  // Predict consecutive Store calls on an append-only arena without
  // allocating slabs. The same growth rule drives actual allocation.
  struct AppendCursor {
    size_t capacity{};
    size_t remaining{};
    size_t Consume(size_t n) {
      if (n <= remaining) {
        remaining -= n;
        return 0;
      }
      capacity =
          std::max(n, capacity == 0 ? kDefaultSlabBytes
                                    : std::min(capacity, size_t{131072}) * 2);
      remaining = capacity - n;
      return capacity;
    }
  };
  [[nodiscard]] AppendCursor Cursor() const noexcept {
    return slabs_.empty() ? AppendCursor{}
                          : AppendCursor{slabs_.back().size(),
                                         slabs_[active_slab_].size() - offset_};
  }
  const char* Store(std::string_view sv) {
    if (sv.empty()) return "";
    char* dst = Allocate(sv.size());
    std::memcpy(dst, sv.data(), sv.size());
    return dst;
  }
  // Reserve contiguous uninitialized output for callers that write directly.
  [[nodiscard]] char* Allocate(size_t n) {
    if (!n) return nullptr;
    if (active_slab_ < slabs_.size() &&
        slabs_[active_slab_].size() - offset_ >= n) {
      char* dst = slabs_[active_slab_].data() + offset_;
      offset_ += n;
      return dst;
    }
    if (active_slab_ + 1 < slabs_.size() &&
        slabs_[active_slab_ + 1].size() >= n) {
      ++active_slab_;
    } else {
      slabs_.emplace_back(Cursor().Consume(n));
      active_slab_ = slabs_.size() - 1;
    }
    offset_ = n;
    return slabs_[active_slab_].data();
  }
  void Reset() noexcept {
    if (slabs_.size() > 4) {
      slabs_.resize(4);
    }
    active_slab_ = 0;
    offset_ = 0;
  }
  void Clear() noexcept {
    std::vector<std::vector<char>>().swap(slabs_);
    active_slab_ = 0;
    offset_ = 0;
  }
  [[nodiscard]] size_t SlabCount() const noexcept { return slabs_.size(); }

 private:
  std::vector<std::vector<char>> slabs_;
  size_t active_slab_{0};
  size_t offset_{0};
};

class DataChunk;

enum class VectorFormat : uint8_t {
  kFlat = 0,
  kConstant = 1,
  kDict8 = 2,
};

// Unified read-only view over Flat, Constant, and Dict8 ColumnVectors
// (optionally combined with a DataChunk's SelectionVector).
struct UnifiedVectorFormat {
  VectorFormat format{VectorFormat::kFlat};
  ValueType type{ValueType::kNull};
  bool is_unsigned{false};
  bool const_is_null{false};
  RowMapping rows;
  const uint64_t* null_bitmap{nullptr};
  size_t null_words{0};
  const int64_t* ints{nullptr};
  const double* doubles{nullptr};
  const StringSlice* strings{nullptr};
  const uint8_t* dict_codes{nullptr};
  const std::vector<std::string>* dict_entries{nullptr};
  const ColumnVector* source{nullptr};
  uint64_t generation{0};

  [[nodiscard]] bool IsValid() const noexcept;

  [[nodiscard]] size_t RowIndex(size_t logical_row) const noexcept {
    if (format == VectorFormat::kConstant) {
      return 0;
    }
    return rows[logical_row];
  }

  [[nodiscard]] bool IsNull(size_t logical_row) const noexcept {
    if (rows.IsNullRow(logical_row)) {
      return true;
    }
    if (format == VectorFormat::kConstant) {
      return const_is_null;
    }
    if (null_bitmap == nullptr) {
      return false;
    }
    const size_t idx = RowIndex(logical_row);
    const size_t w = idx >> 6;
    return w < null_words && ((null_bitmap[w] >> (idx & 63U)) & 1U) != 0U;
  }

  [[nodiscard]] int64_t IntAt(size_t logical_row) const noexcept {
    return ints[RowIndex(logical_row)];
  }

  [[nodiscard]] double DoubleAt(size_t logical_row) const noexcept {
    return doubles[RowIndex(logical_row)];
  }

  [[nodiscard]] std::string_view StringViewAt(
      size_t logical_row) const noexcept {
    const size_t idx = RowIndex(logical_row);
    if (format == VectorFormat::kDict8 && dict_entries != nullptr) {
      const uint8_t c = dict_codes[idx];
      return c < dict_entries->size() ? std::string_view((*dict_entries)[c])
                                      : std::string_view{};
    }
    return strings[idx].View();
  }
};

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
  // Initializes this column as an O(1) constant vector repeating `value`
  // `count` times without allocating per-row buffers.
  void SetConstant(const Value& value, size_t count);
  // Occupied vector slots, excluding capacity, backing arenas and indirect
  // payloads. Reading this must never flatten a constant or dictionary.
  [[nodiscard]] size_t BufferBytes() const noexcept {
    return integers_.size() * sizeof(int64_t) +
           doubles_.size() * sizeof(double) +
           string_slices_.size() * sizeof(StringSlice) + dict_codes_.size() +
           nested_.size() * sizeof(Value) +
           null_bitmap_.size() * sizeof(uint64_t);
  }
  [[nodiscard]] bool IsConstant() const noexcept { return is_constant_; }
  void MaterializeConstant() const;
  [[nodiscard]] UnifiedVectorFormat ToUnifiedFormat(
      const DataChunk* chunk = nullptr) const noexcept;
  void Reset();
  void Reserve(size_t capacity);
  void ReserveAdditional(size_t extra);

  [[nodiscard]] ValueType Type() const { return type_; }
  [[nodiscard]] size_t Size() const { return size_; }
  [[nodiscard]] bool Empty() const { return size_ == 0; }
  [[nodiscard]] bool IsNull(size_t index) const;
  [[nodiscard]] Value ValueAt(size_t index) const;
  [[nodiscard]] const std::vector<uint64_t>& NullBitmap() const {
    if (is_constant_) {
      MaterializeConstant();
    }
    return null_bitmap_;
  }
  [[nodiscard]] const std::vector<int64_t>& IntegerData() const {
    if (is_constant_) {
      MaterializeConstant();
    }
    return integers_;
  }
  [[nodiscard]] const std::vector<double>& DoubleData() const {
    if (is_constant_) {
      MaterializeConstant();
    }
    return doubles_;
  }
  [[nodiscard]] const std::vector<std::string>& StringData() const {
    if (is_constant_) {
      MaterializeConstant();
    }
    if (!dict_materialized_) {
      MaterializeDictStrings();
    }
    if (!strings_materialized_) {
      MaterializeStdStrings();
    }
    return strings_;
  }
  [[nodiscard]] const std::vector<StringSlice>& StringSlices() const {
    if (is_constant_) {
      MaterializeConstant();
    }
    if (!dict_materialized_) {
      MaterializeDictStrings();
    }
    return string_slices_;
  }
  [[nodiscard]] std::string_view StringViewAt(size_t index) const noexcept {
    assert(index < size_ && "ColumnVector::StringViewAt out of range");
    if (is_constant_) {
      return string_slices_.empty() ? std::string_view{}
                                    : string_slices_[0].View();
    }
    if (!dict_materialized_ && dict_entries_ != nullptr) {
      const uint8_t c = dict_codes_[index];
      return c < dict_entries_->size() ? std::string_view((*dict_entries_)[c])
                                       : std::string_view{};
    }
    return string_slices_[index].View();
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
  [[nodiscard]] const void* DictIdentity() const noexcept {
    return dict_entries_.get();
  }
  [[nodiscard]] uint64_t Generation() const noexcept { return generation_; }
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
    return string_arena_ ? string_arena_->SlabCount() : 0;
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
    std::vector<StringSlice>().swap(string_slices_);
    string_arena_.reset();
    std::vector<std::shared_ptr<const StringArena>>().swap(retained_arenas_);
    std::vector<std::string>().swap(strings_);
    strings_materialized_ = true;
    std::vector<uint8_t>().swap(dict_codes_);
    dict_entries_.reset();
    dict_materialized_ = true;
    is_constant_ = false;
    const_is_null_ = false;
    std::vector<Value>().swap(nested_);
    ++generation_;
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
  void RetainArenasFrom(const ColumnVector& source);
  void AppendDefault();
  void EnsureNullBit(size_t index, bool is_null);
  void MaterializeInferredStorage();
  void MaterializeDictStrings() const;
  void MaterializeStdStrings() const;
  void PromoteToHeterogeneous();

  ValueType type_;
  bool unsigned_{false};
  bool allow_heterogeneous_{true};
  bool heterogeneous_{false};
  Collation collation_{Collation::kNone};
  bool observed_collation_{false};
  bool mixed_collation_{false};
  size_t size_{0};
  mutable bool is_constant_{false};
  bool const_is_null_{false};
  mutable std::vector<uint64_t> null_bitmap_;
  mutable std::vector<int64_t> integers_;
  mutable std::vector<double> doubles_;
  mutable std::vector<StringSlice> string_slices_;
  mutable std::shared_ptr<StringArena> string_arena_;
  mutable std::vector<std::shared_ptr<const StringArena>> retained_arenas_;
  mutable std::vector<std::string> strings_;
  mutable bool strings_materialized_{true};
  std::shared_ptr<const std::vector<std::string>> dict_entries_;
  std::vector<uint8_t> dict_codes_;
  mutable bool dict_materialized_{true};
  mutable std::vector<Value> nested_;
  uint64_t generation_{0};
};

inline bool UnifiedVectorFormat::IsValid() const noexcept {
  return source != nullptr && source->Generation() == generation;
}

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
  // Match indices refer to logical rows, including any source selections.
  void AppendJoinedGather(const DataChunk& left, const DataChunk& right,
                          JoinMatches matches, bool position_from_left,
                          bool update_zone_maps = true,
                          std::span<const size_t> output_columns = {});
  // Appends all rows of `source` column-wise (slice copy + zone-map merge),
  // inferring layout and column names on an empty chunk.
  void AppendChunk(const DataChunk& source);
  // Offset and count refer to logical rows, including repeated selections.
  void AppendSlice(const DataChunk& source, size_t offset, size_t count);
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
  [[nodiscard]] RowMapping Rows() const noexcept {
    return {0, has_selection_ ? selection_.data() : nullptr};
  }
  [[nodiscard]] size_t MapRowIndex(size_t logical_index) const noexcept {
    return Rows()[logical_index];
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
    const auto& zone = zone_maps_[index];
    // Appending to a batch adopted without statistics can populate only
    // the suffix. A partial envelope proves nothing about the whole column.
    if (zone.ValueCount() + zone.NullCount() != size_) {
      static const ZoneMap unknown;
      return unknown;
    }
    return zone;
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
  [[nodiscard]] size_t PayloadBytes() const noexcept;
  void RecordGrowth(size_t before, bool materialized) const noexcept;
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
