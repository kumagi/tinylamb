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
#include "type/numeric.hpp"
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
  struct Watermark {
    size_t slab_count{0};
    size_t active_slab{0};
    size_t offset{0};
    [[nodiscard]] bool operator==(const Watermark&) const noexcept = default;
  };
  [[nodiscard]] Watermark Mark() const noexcept {
    return {slabs_.size(), active_slab_, offset_};
  }
  void Rewind(Watermark mark) noexcept {
    assert(mark.slab_count <= slabs_.size());
    assert(mark.slab_count == 0
               ? (mark.active_slab == 0 && mark.offset == 0)
               : (mark.active_slab < mark.slab_count &&
                  mark.offset <= slabs_[mark.active_slab].size()));
    if (slabs_.size() > mark.slab_count) {
      slabs_.resize(mark.slab_count);
    }
    active_slab_ = mark.active_slab;
    offset_ = mark.offset;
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

// Physical storage layout for non-heterogeneous ValueType::kNumeric columns.
// Logical ValueType::kNumeric stays a single tag; mixed-scale columns and
// BIGNUMERIC values (scale > Numeric128::kMaxNumericScale) fall back to
// ColumnVector::nested_ (kNone) to preserve exact per-row Numeric128::Scale().
enum class DecimalLayout : uint8_t {
  kNone = 0,
  kDec64 = 1,   // Uniform scale <= 9, |unscaled| < 10^18 (integers_, 8B/row).
  kDec128 = 2,  // Uniform scale <= 9, |unscaled| < 10^38 (decimals128_, 16B).
};

inline constexpr uint8_t kUnspecifiedDecimalScale = 0xFFU;
inline constexpr uint8_t kDecimal64MaxPrecision = 18;
inline constexpr int64_t kDecimal64MaxUnscaled = 999'999'999'999'999'999LL;
inline constexpr int64_t kDecimal64MinUnscaled = -999'999'999'999'999'999LL;

struct alignas(16) Decimal128Bits {
  uint64_t lo{0};
  int64_t hi{0};

  [[nodiscard]] constexpr bool operator==(
      const Decimal128Bits& o) const noexcept = default;

  [[nodiscard]] static constexpr Decimal128Bits FromInt64(int64_t v) noexcept {
    return {static_cast<uint64_t>(v), v < 0 ? int64_t{-1} : int64_t{0}};
  }
  [[nodiscard]] static constexpr Decimal128Bits FromNumeric(
      const Numeric128& n) noexcept {
    return {n.RawLo(), n.RawHi()};
  }
  [[nodiscard]] constexpr Numeric128 ToNumeric(uint8_t scale) const noexcept {
    return Numeric128::FromRaw(hi, lo, scale);
  }
};
static_assert(sizeof(Decimal128Bits) == 16);
static_assert(alignof(Decimal128Bits) == 16);
static_assert(std::is_standard_layout_v<Decimal128Bits>);
static_assert(std::is_trivially_copyable_v<Decimal128Bits>);
static_assert(offsetof(Decimal128Bits, lo) == 0);
static_assert(offsetof(Decimal128Bits, hi) == 8);
static_assert(std::has_unique_object_representations_v<Decimal128Bits>);

[[nodiscard]] constexpr bool IsValidDecimal64Unscaled(int64_t v) noexcept {
  return v >= kDecimal64MinUnscaled && v <= kDecimal64MaxUnscaled;
}

[[nodiscard]] constexpr bool IsValidDecimal128Bits(Decimal128Bits b) noexcept {
  // Exact check for |((hi << 64) | lo)| < 10^38 without UB on INT128_MIN.
  constexpr uint64_t kBoundHi = 0x4b3b4ca85a86c47aULL;
  constexpr uint64_t kBoundLo = 0x098a224000000000ULL;
  auto mag_hi = static_cast<uint64_t>(b.hi);
  uint64_t mag_lo = b.lo;
  if (b.hi < 0) {
    mag_lo = ~mag_lo + 1ULL;
    mag_hi = ~mag_hi + (mag_lo == 0 ? 1ULL : 0ULL);
  }
  return mag_hi < kBoundHi || (mag_hi == kBoundHi && mag_lo < kBoundLo);
}

[[nodiscard]] constexpr bool FitsDecimal64(int64_t hi, uint64_t lo,
                                           int64_t* out = nullptr) noexcept {
  if (hi == 0 && lo <= static_cast<uint64_t>(kDecimal64MaxUnscaled)) {
    if (out != nullptr) *out = static_cast<int64_t>(lo);
    return true;
  }
  if (hi == -1 && lo >= static_cast<uint64_t>(kDecimal64MinUnscaled)) {
    if (out != nullptr) *out = static_cast<int64_t>(lo);
    return true;
  }
  return false;
}

[[nodiscard]] constexpr bool FitsDecimal64(const Numeric128& n,
                                           int64_t* out = nullptr) noexcept {
  return FitsDecimal64(n.RawHi(), n.RawLo(), out);
}

[[nodiscard]] constexpr Numeric128 Decimal64ToNumeric(int64_t v,
                                                      uint8_t scale) noexcept {
  return Numeric128::FromRaw(v < 0 ? int64_t{-1} : int64_t{0},
                             static_cast<uint64_t>(v), scale);
}

// Returns the declared uniform-scale DecimalLayout for a schema Column, or
// kNone when unspecified, non-NUMERIC, or BIGNUMERIC.
[[nodiscard]] inline DecimalLayout DeclaredDecimalLayout(
    const Column& col, uint8_t* scale_out = nullptr) noexcept {
  if (col.Type() != ValueType::kNumeric ||
      col.GetDeclaredNumericKind() != DeclaredNumericKind::kNumeric ||
      !col.HasNumericScale()) {
    return DecimalLayout::kNone;
  }
  const uint8_t p = col.NumericPrecision();
  const uint8_t s = col.NumericScale();
  if (p < 1 || p > Numeric128::kMaxPrecision ||
      s > Numeric128::kMaxNumericScale || s > p) {
    return DecimalLayout::kNone;
  }
  if (scale_out != nullptr) *scale_out = s;
  return p <= kDecimal64MaxPrecision ? DecimalLayout::kDec64
                                     : DecimalLayout::kDec128;
}

// Unified read-only view over Flat, Constant, and Dict8 ColumnVectors
// (optionally combined with a DataChunk's SelectionVector).
struct UnifiedVectorFormat {
  VectorFormat format{VectorFormat::kFlat};
  ValueType type{ValueType::kNull};
  bool is_unsigned{false};
  bool const_is_null{false};
  DecimalLayout decimal_layout{DecimalLayout::kNone};
  uint8_t decimal_scale{kUnspecifiedDecimalScale};
  RowMapping rows;
  const uint64_t* null_bitmap{nullptr};
  size_t null_words{0};
  const int64_t* ints{nullptr};
  const double* doubles{nullptr};
  const Decimal128Bits* decimals128{nullptr};
  const TimestampValue* timestamps{nullptr};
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

  [[nodiscard]] TimestampValue TimestampAt(size_t logical_row) const noexcept {
    return timestamps[RowIndex(logical_row)];
  }

  [[nodiscard]] Numeric128 NumericAt(size_t logical_row) const noexcept;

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
  void AppendDecimal64Batch(uint8_t scale, const int64_t* values,
                            const uint8_t* nulls, size_t count,
                            ZoneMap* zone_map = nullptr);
  void AppendDecimal128Batch(uint8_t scale, const Decimal128Bits* values,
                             const uint8_t* nulls, size_t count,
                             ZoneMap* zone_map = nullptr);
  void AppendTimestampBatch(ValueType type, const TimestampValue* values,
                            const uint8_t* nulls, size_t count,
                            ZoneMap* zone_map = nullptr);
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

  // Destination-passing-style (DPS) direct-write protocol (L13) for flat
  // columns. Callers reserve up to `max_rows` on an empty column (`Size()`
  // remains 0 until `CommitDirectWrite`), populate `data[0..actual_rows)` and
  // `null_bitmap` (pre-zeroed to `null_words` words), then call either
  // `CommitDirectWrite` or `AbortDirectWrite`. Do not copy, move, or append to
  // the column while a direct write is active.
  struct DirectWriteOptions {
    bool is_unsigned{false};
    DecimalLayout decimal_layout{DecimalLayout::kNone};
    uint8_t decimal_scale{kUnspecifiedDecimalScale};
    Collation collation{Collation::kNone};
  };
  struct DirectWrite {
    void* data{nullptr};
    uint64_t* null_bitmap{nullptr};
    StringArena* string_arena{nullptr};
    size_t capacity{0};
    size_t null_words{0};

    // Builds a zero-padded StringSlice, copying payloads longer than
    // kInlineLimit into the column's owned StringArena.
    [[nodiscard]] StringSlice StoreSlice(std::string_view sv) const {
      if (sv.size() <= StringSlice::kInlineLimit) {
        return StringSlice::MakeInline(sv);
      }
      CHECK_MSG(string_arena != nullptr,
                "DirectWrite::StoreSlice requires a STRING/BYTES direct write");
      CHECK_MSG(sv.size() <= UINT32_MAX,
                "DirectWrite::StoreSlice exceeds uint32_t length");
      return StringSlice::MakePointer(string_arena->Store(sv),
                                      static_cast<uint32_t>(sv.size()));
    }
  };
  // Supported types: kInt64 (signed/unsigned), kDate, kTime, kDouble,
  // kTimestamp, kDatetime, kNumeric (explicit kDec64/kDec128 and scale <= 9),
  // kVarChar, and kBytes.
  [[nodiscard]] DirectWrite BeginDirectWrite(ValueType type, size_t max_rows) {
    return BeginDirectWrite(type, max_rows, DirectWriteOptions{});
  }
  [[nodiscard]] DirectWrite BeginDirectWrite(ValueType type, size_t max_rows,
                                             const DirectWriteOptions& options);
  // Publishes `actual_rows <= capacity`, trims backing storage to
  // `actual_rows`, zeroes trailing unused bits in the final null-bitmap word
  // (clearing the bitmap when `!has_nulls` or all bits are zero), zeroes NULL
  // StringSlice lanes, bumps `generation_`, and optionally resets+populates
  // `zone_map`.
  void CommitDirectWrite(size_t actual_rows, bool has_nulls,
                         ZoneMap* zone_map = nullptr);
  // Idempotent rollback: leaves `Size() == 0`, `BufferBytes() == 0`, and
  // rewinds `string_arena_` to the `BeginDirectWrite` watermark.
  void AbortDirectWrite() noexcept;
  [[nodiscard]] bool HasActiveDirectWrite() const noexcept {
    return direct_write_active_;
  }
  // Occupied vector slots, excluding capacity, backing arenas and indirect
  // payloads. Reading this must never flatten a constant or dictionary.
  [[nodiscard]] size_t BufferBytes() const noexcept {
    return integers_.size() * sizeof(int64_t) +
           doubles_.size() * sizeof(double) +
           decimals128_.size() * sizeof(Decimal128Bits) +
           timestamps_.size() * sizeof(TimestampValue) +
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
  [[nodiscard]] const std::vector<Decimal128Bits>& Decimal128Data() const {
    if (is_constant_) {
      MaterializeConstant();
    }
    return decimals128_;
  }
  [[nodiscard]] const std::vector<TimestampValue>& TimestampData() const {
    if (is_constant_) {
      MaterializeConstant();
    }
    return timestamps_;
  }
  // Thread-safe non-mutating read of a non-NULL cell from a non-heterogeneous
  // kTimestamp/kDatetime column (never expands a constant vector).
  [[nodiscard]] TimestampValue TimestampAt(size_t index) const noexcept {
    assert(index < size_ && "ColumnVector::TimestampAt out of range");
    assert(!IsNull(index) && "ColumnVector::TimestampAt on NULL cell");
    assert(!heterogeneous_ &&
           (type_ == ValueType::kTimestamp || type_ == ValueType::kDatetime));
    return timestamps_[is_constant_ ? 0 : index];
  }
  [[nodiscard]] DecimalLayout GetDecimalLayout() const noexcept {
    return decimal_layout_;
  }
  [[nodiscard]] uint8_t DecimalScale() const noexcept { return decimal_scale_; }
  // Pre-selects a packed decimal layout on an empty kNumeric column (e.g. from
  // a declared NUMERIC(p, s) schema column) before Reserve()/Append().
  void SetDecimalHint(DecimalLayout layout, uint8_t scale) noexcept {
    if (size_ != 0 || direct_write_active_ || heterogeneous_ ||
        type_ != ValueType::kNumeric) {
      return;
    }
    if ((layout != DecimalLayout::kDec64 && layout != DecimalLayout::kDec128) ||
        scale > Numeric128::kMaxNumericScale) {
      return;
    }
    decimal_layout_ = layout;
    decimal_scale_ = scale;
    decimal_fallback_ = false;
    decimal_has_value_ = false;
  }
  // Thread-safe non-mutating read of a non-NULL cell from a non-heterogeneous
  // kNumeric column (never expands a constant vector or populates nested_).
  [[nodiscard]] Numeric128 NumericAt(size_t index) const noexcept {
    assert(index < size_ && "ColumnVector::NumericAt out of range");
    assert(!IsNull(index) && "ColumnVector::NumericAt on NULL cell");
    assert(!heterogeneous_ && type_ == ValueType::kNumeric);
    const size_t idx = is_constant_ ? 0 : index;
    if (decimal_layout_ == DecimalLayout::kDec64) {
      return Decimal64ToNumeric(integers_[idx], decimal_scale_);
    }
    if (decimal_layout_ == DecimalLayout::kDec128) {
      return decimals128_[idx].ToNumeric(decimal_scale_);
    }
    assert(idx < nested_.size() && nested_[idx].IsNumeric());
    return nested_[idx].AsNumeric();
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
  void SetUnsigned(bool value) {
    assert(!direct_write_active_ &&
           "ColumnVector::SetUnsigned during active direct write");
    unsigned_ = value;
  }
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
    if (size_ != 0 || direct_write_active_) {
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
    std::vector<Decimal128Bits>().swap(decimals128_);
    std::vector<TimestampValue>().swap(timestamps_);
    decimal_layout_ = DecimalLayout::kNone;
    decimal_scale_ = kUnspecifiedDecimalScale;
    decimal_fallback_ = false;
    decimal_has_value_ = false;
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
  void AppendNumeric(const Numeric128& n);
  void WidenDecimal64To128();
  void DemoteDecimalToNested();
  void EnsureNullBit(size_t index, bool is_null);
  void MaterializeInferredStorage();
  void MaterializeDictStrings() const;
  void MaterializeStdStrings() const;
  void PromoteToHeterogeneous();
  void RewindDirectWriteArena() noexcept;

  ValueType type_;
  bool unsigned_{false};
  bool allow_heterogeneous_{true};
  bool heterogeneous_{false};
  Collation collation_{Collation::kNone};
  bool observed_collation_{false};
  bool mixed_collation_{false};
  DecimalLayout decimal_layout_{DecimalLayout::kNone};
  uint8_t decimal_scale_{kUnspecifiedDecimalScale};
  bool decimal_fallback_{false};
  bool decimal_has_value_{false};
  size_t size_{0};
  mutable bool is_constant_{false};
  bool const_is_null_{false};
  mutable std::vector<uint64_t> null_bitmap_;
  mutable std::vector<int64_t> integers_;
  mutable std::vector<double> doubles_;
  mutable std::vector<Decimal128Bits> decimals128_;
  mutable std::vector<TimestampValue> timestamps_;
  mutable std::vector<StringSlice> string_slices_;
  mutable std::shared_ptr<StringArena> string_arena_;
  mutable std::vector<std::shared_ptr<const StringArena>> retained_arenas_;
  mutable std::vector<std::string> strings_;
  mutable bool strings_materialized_{true};
  std::shared_ptr<const std::vector<std::string>> dict_entries_;
  std::vector<uint8_t> dict_codes_;
  mutable bool dict_materialized_{true};
  mutable std::vector<Value> nested_;
  bool direct_write_active_{false};
  bool direct_write_had_arena_{false};
  size_t direct_write_capacity_{0};
  StringArena::Watermark direct_write_arena_mark_{};
  uint64_t generation_{0};
};

inline bool UnifiedVectorFormat::IsValid() const noexcept {
  return source != nullptr && source->Generation() == generation;
}

inline Numeric128 UnifiedVectorFormat::NumericAt(
    size_t logical_row) const noexcept {
  const size_t idx = RowIndex(logical_row);
  if (decimal_layout == DecimalLayout::kDec64) {
    return Decimal64ToNumeric(ints[idx], decimal_scale);
  }
  if (decimal_layout == DecimalLayout::kDec128) {
    return decimals128[idx].ToNumeric(decimal_scale);
  }
  return source->NumericAt(idx);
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
