/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#ifndef TINYLAMB_EXPRESSION_PHYS_TYPE_HPP
#define TINYLAMB_EXPRESSION_PHYS_TYPE_HPP

#include <algorithm>
#include <cassert>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <string_view>
#include <type_traits>
#include <vector>

#include "common/value_type.hpp"
#include "type/column.hpp"
#include "type/date.hpp"
#include "type/interval.hpp"
#include "type/numeric.hpp"
#include "type/value.hpp"

namespace tinylamb {

inline constexpr size_t kDefaultVectorSize = 1024;

// L22 / G5 physical buffer contract for TileView and SIMD kernels.
inline constexpr size_t kTileAlignBytes = 64;
inline constexpr size_t kTileTailPadBytes = 64;

// DuckDB-style 16-byte string descriptor:
//   - len <= 12: inline in `prefix[4]` + `tail.inlined_tail[8]` (zero-padded)
//   - len > 12:  4-byte `prefix` + 8-byte `ptr` into an arena / pinned buffer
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

// Physical storage layout for non-heterogeneous ValueType::kNumeric columns.
// Logical ValueType::kNumeric stays a single tag; mixed-scale columns and
// BIGNUMERIC values (scale > Numeric128::kMaxNumericScale) fall back to boxed
// Value storage (kNone) to preserve exact per-row Numeric128::Scale().
enum class DecimalLayout : uint8_t {
  kNone = 0,
  kDec64 = 1,   // Uniform scale <= 9, |unscaled| < 10^18 (int64_t, 8B/row).
  kDec128 = 2,  // Uniform scale <= 9, |unscaled| < 10^38 (Decimal128Bits, 16B).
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

// U4b: physical element type shared by TileView, StageProgram, Tier C0, and
// EmitRegion<W>. `kBoxedValue` is a payload representation for composite,
// mixed-scale NUMERIC/BIGNUMERIC, JSON/VECTOR, or heterogeneous columns (not
// a separate TileEncoding).
enum class PhysTypeKind : uint8_t {
  kNull = 0,         // 0B payload (all-NULL column; data == nullptr).
  kI1 = 1,           // 1-bit predicate in IR; 1B (uint8_t 0/1) if flat in tile.
  kI8 = 2,           // 1B integer (signed/unsigned via is_unsigned).
  kI16 = 3,          // 2B integer.
  kI32 = 4,          // 4B integer.
  kI64 = 5,          // 8B integer (INT64, UINT64, DATE days, TIME nanos).
  kI128 = 6,         // 16B integer (Decimal128Bits / __int128 layout).
  kDec64 = 7,        // 8B unscaled int64_t, uniform scale <= 9.
  kDec128 = 8,       // 16B Decimal128Bits, uniform scale <= 9.
  kF64 = 9,          // 8B IEEE-754 double.
  kTs128 = 10,       // 16B TimestampValue {i64 sec, i32 ns, u32 reserved}.
  kInterval24 = 11,  // 24B IntervalValue {i64 months, i64 days, i64 nanos}.
  kSlice16 = 12,     // 16B StringSlice (STRING, BYTES; zero-padded inline).
  kDictCode = 13,    // u8/u16/u32 (byte_width), col_id in aux.
  kRowRef = 14,      // u32/u64 (byte_width), owner_id in aux.
  kToken = 15,       // 0B IR-only effect/ordering token.
  kBoxedValue = 16,  // sizeof(Value) (ARRAY, STRUCT, JSON, VECTOR, mixed-scale
                     // NUMERIC/BIGNUMERIC, mixed-collation, heterogeneous).
};

static_assert(sizeof(TimestampValue) == 16);
static_assert(std::is_trivially_copyable_v<TimestampValue>);
static_assert(sizeof(IntervalValue) == 24);
static_assert(std::is_trivially_copyable_v<IntervalValue>);

struct PhysType {
  PhysTypeKind kind{PhysTypeKind::kNull};
  bool is_unsigned{false};
  uint8_t scale{kUnspecifiedDecimalScale};  // kDec64 / kDec128
  uint8_t byte_width{0};                    // 1/2/4 kDictCode; 4/8 kRowRef
  uint32_t aux{0};                          // col_id / owner_id

  [[nodiscard]] constexpr size_t ElementBytes() const noexcept {
    using enum PhysTypeKind;
    switch (kind) {
      case kNull:
      case kToken:
        return 0;
      case kI1:
      case kI8:
        return 1;
      case kI16:
        return 2;
      case kI32:
        return 4;
      case kI64:
      case kDec64:
      case kF64:
        return 8;
      case kI128:
      case kDec128:
      case kTs128:
      case kSlice16:
        return 16;
      case kInterval24:
        return 24;
      case kDictCode:
      case kRowRef:
        return byte_width;
      case kBoxedValue:
        return sizeof(Value);
    }
    return 0;
  }

  [[nodiscard]] constexpr bool IsTrivial() const noexcept {
    return kind != PhysTypeKind::kBoxedValue;
  }

  [[nodiscard]] constexpr DecimalLayout ToDecimalLayout() const noexcept {
    if (kind == PhysTypeKind::kDec64) return DecimalLayout::kDec64;
    if (kind == PhysTypeKind::kDec128) return DecimalLayout::kDec128;
    return DecimalLayout::kNone;
  }

  [[nodiscard]] static constexpr PhysType FromLogical(
      ValueType vt, bool is_unsigned = false,
      DecimalLayout dec = DecimalLayout::kNone,
      uint8_t dec_scale = kUnspecifiedDecimalScale) noexcept {
    using enum PhysTypeKind;
    switch (vt) {
      case ValueType::kNull:
        return {.kind = kNull};
      case ValueType::kInt64:
        return {.kind = kI64, .is_unsigned = is_unsigned};
      case ValueType::kDate:
      case ValueType::kTime:
        return {.kind = kI64};
      case ValueType::kDouble:
        return {.kind = kF64};
      case ValueType::kTimestamp:
      case ValueType::kDatetime:
        return {.kind = kTs128};
      case ValueType::kInterval:
        return {.kind = kInterval24};
      case ValueType::kVarChar:
      case ValueType::kBytes:
        return {.kind = kSlice16};
      case ValueType::kNumeric:
        if (dec == DecimalLayout::kDec64 &&
            dec_scale <= Numeric128::kMaxNumericScale) {
          return {.kind = kDec64, .scale = dec_scale};
        }
        if (dec == DecimalLayout::kDec128 &&
            dec_scale <= Numeric128::kMaxNumericScale) {
          return {.kind = kDec128, .scale = dec_scale};
        }
        return {.kind = kBoxedValue};
      case ValueType::kArray:
      case ValueType::kStruct:
        return {.kind = kBoxedValue};
    }
    return {.kind = kBoxedValue};
  }

  [[nodiscard]] static constexpr PhysType DictCode(uint8_t code_bytes,
                                                   uint32_t col_id) noexcept {
    return {.kind = PhysTypeKind::kDictCode,
            .is_unsigned = true,
            .byte_width = code_bytes,
            .aux = col_id};
  }

  [[nodiscard]] static constexpr PhysType RowRef(uint8_t ref_bytes,
                                                 uint32_t owner_id) noexcept {
    return {.kind = PhysTypeKind::kRowRef,
            .is_unsigned = true,
            .byte_width = ref_bytes,
            .aux = owner_id};
  }

  constexpr bool operator==(const PhysType&) const noexcept = default;
};
static_assert(sizeof(PhysType) == 8);
static_assert(std::is_trivially_copyable_v<PhysType>);

}  // namespace tinylamb

#endif  // TINYLAMB_EXPRESSION_PHYS_TYPE_HPP
