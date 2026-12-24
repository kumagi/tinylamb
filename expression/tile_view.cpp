/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "expression/tile_view.hpp"

#include <algorithm>
#include <array>
#include <bit>
#include <cassert>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <limits>
#include <memory>
#include <new>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "common/incarnation.hpp"
#include "expression/data_chunk.hpp"
#include "table/fastlanes_bitpack.hpp"
#include "type/schema.hpp"

#if defined(__has_feature)
#if __has_feature(memory_sanitizer)
#define TINYLAMB_MSAN_ACTIVE 1
#endif
#endif
#if !defined(TINYLAMB_MSAN_ACTIVE) && defined(MEMORY_SANITIZER)
#define TINYLAMB_MSAN_ACTIVE 1
#endif
#if !defined(TINYLAMB_MSAN_ACTIVE)
#define TINYLAMB_MSAN_ACTIVE 0
#endif

namespace tinylamb {
namespace {

constexpr bool kMsanActive = TINYLAMB_MSAN_ACTIVE != 0;

static_assert(std::is_trivially_copyable_v<RowPosition>);
static_assert(std::has_single_bit(kTileAlignBytes));
static_assert(kTileTailPadBytes % sizeof(uint64_t) == 0);

constexpr size_t RoundUpAlign(size_t n, size_t align) noexcept {
  const size_t mask = align - 1U;
  return (n + mask) & ~mask;
}

constexpr uint64_t TailWordMask(uint32_t rows) noexcept {
  const uint32_t rem = rows & 63U;
  return rem == 0U ? ~uint64_t{0} : ((uint64_t{1} << rem) - 1ULL);
}

constexpr bool BitAt(const uint64_t* bm, uint32_t idx) noexcept {
  return bm != nullptr && ((bm[idx >> 6U] >> (idx & 63U)) & 1ULL) != 0ULL;
}

constexpr void SetBit(uint64_t* bm, uint32_t idx) noexcept {
  bm[idx >> 6U] |= uint64_t{1} << (idx & 63U);
}

bool IsBitRangeAllOnes(const uint64_t* bm, uint32_t begin,
                       uint32_t end) noexcept {
  if (begin >= end) return true;
  if (bm == nullptr) return false;
  const size_t first_word = begin >> 6U;
  const size_t last_word = (end - 1U) >> 6U;
  const uint64_t first_mask = ~uint64_t{0} << (begin & 63U);
  const uint64_t last_mask = TailWordMask(end);
  if (first_word == last_word) {
    const uint64_t mask = first_mask & last_mask;
    return (bm[first_word] & mask) == mask;
  }
  if ((bm[first_word] & first_mask) != first_mask) return false;
  for (size_t w = first_word + 1U; w < last_word; ++w) {
    if (bm[w] != ~uint64_t{0}) return false;
  }
  return (bm[last_word] & last_mask) == last_mask;
}

uint32_t CountNullBits(const uint64_t* bm, size_t avail_words,
                       uint32_t rows) noexcept {
  if (bm == nullptr || rows == 0 || avail_words == 0) return 0;
  const size_t need_words = TileNullWords(rows);
  const size_t n = std::min(avail_words, need_words);
  uint64_t total = 0;
  for (size_t w = 0; w < n; ++w) {
    uint64_t word = bm[w];
    if (w + 1U == need_words) {
      word &= TailWordMask(rows);
    }
    total += static_cast<uint64_t>(std::popcount(word));
  }
  return static_cast<uint32_t>(total);
}

Status CopyNullBitmap(const uint64_t* src_bm, size_t src_words,
                      uint32_t phys_rows, TileArena& arena,
                      const uint64_t** out_bm, uint32_t* out_count) noexcept {
  const uint32_t count = CountNullBits(src_bm, src_words, phys_rows);
  if (count == 0) {
    *out_bm = nullptr;
    *out_count = 0;
    return Status::kSuccess;
  }
  ASSIGN_OR_RETURN(uint64_t*, dst, arena.AllocNullBitmap(phys_rows, false));
  const size_t need_words = TileNullWords(phys_rows);
  const size_t copy_words = std::min(src_words, need_words);
  if (copy_words > 0) {
    std::memcpy(dst, src_bm, copy_words * sizeof(uint64_t));
  }
  if (copy_words < need_words) {
    std::memset(dst + copy_words, 0,
                (need_words - copy_words) * sizeof(uint64_t));
  }
  dst[need_words - 1U] &= TailWordMask(phys_rows);
  *out_bm = dst;
  *out_count = count;
  return Status::kSuccess;
}

constexpr ReprFacts ArenaRepr(AliasSetId alias_set,
                              bool slice_zero_padded = true) noexcept {
  return ReprFacts{
      .alias_set = alias_set,
      .alignment = static_cast<uint32_t>(kTileAlignBytes),
      .tail_padding_bytes = static_cast<uint32_t>(kTileTailPadBytes),
      .slice_zero_padded = slice_zero_padded,
  };
}

template <typename T>
void DestroyArray(void* ptr, size_t count) noexcept {
  auto* arr = static_cast<T*>(ptr);
  for (size_t i = count; i > 0; --i) {
    std::destroy_at(arr + (i - 1U));
  }
}

class ArenaRollbackGuard {
 public:
  explicit ArenaRollbackGuard(TileArena& arena) noexcept
      : arena_(&arena), mark_(arena.Mark()) {}
  ArenaRollbackGuard(const ArenaRollbackGuard&) = delete;
  ArenaRollbackGuard& operator=(const ArenaRollbackGuard&) = delete;
  ~ArenaRollbackGuard() {
    if (arena_ != nullptr) {
      arena_->Rewind(mark_);
    }
  }
  void Commit() noexcept { arena_ = nullptr; }

 private:
  TileArena* arena_{nullptr};
  TileArena::Watermark mark_{};
};

constexpr bool IsValidPhysTypeForTile(PhysType pt) noexcept {
  using enum PhysTypeKind;
  switch (pt.kind) {
    case kToken:
      return false;
    case kDec64:
    case kDec128:
      return pt.scale <= Numeric128::kMaxNumericScale;
    case kDictCode:
      return pt.byte_width == 1 || pt.byte_width == 2 || pt.byte_width == 4;
    case kRowRef:
      return pt.byte_width == 4 || pt.byte_width == 8;
    default:
      return true;
  }
}

constexpr bool IsForBpPhysType(PhysTypeKind kind) noexcept {
  using enum PhysTypeKind;
  return kind == kI8 || kind == kI16 || kind == kI32 || kind == kI64 ||
         kind == kDec64;
}

constexpr int64_t NarrowForBpValue(uint64_t raw, PhysType pt) noexcept {
  switch (pt.kind) {
    case PhysTypeKind::kI8: {
      const auto v = static_cast<uint8_t>(raw);
      return pt.is_unsigned ? static_cast<int64_t>(v)
                            : static_cast<int64_t>(static_cast<int8_t>(v));
    }
    case PhysTypeKind::kI16: {
      const auto v = static_cast<uint16_t>(raw);
      return pt.is_unsigned ? static_cast<int64_t>(v)
                            : static_cast<int64_t>(static_cast<int16_t>(v));
    }
    case PhysTypeKind::kI32: {
      const auto v = static_cast<uint32_t>(raw);
      return pt.is_unsigned ? static_cast<int64_t>(v)
                            : static_cast<int64_t>(static_cast<int32_t>(v));
    }
    default:
      return static_cast<int64_t>(raw);
  }
}

Value MakeIntLikeValue(ValueType logical_type, bool is_unsigned, int64_t v) {
  switch (logical_type) {
    case ValueType::kDate:
      return Value::DateFromDays(v);
    case ValueType::kTime:
      return Value::TimeFromNanos(v);
    default:
      return is_unsigned ? Value(v).WithUnsigned() : Value(v);
  }
}

int64_t ReadIntFromElement(const void* base, size_t idx, PhysType pt) noexcept {
  using enum PhysTypeKind;
  switch (pt.kind) {
    case kI1:
      return static_cast<const uint8_t*>(base)[idx] != 0 ? 1 : 0;
    case kI8:
      return pt.is_unsigned
                 ? static_cast<int64_t>(static_cast<const uint8_t*>(base)[idx])
                 : static_cast<int64_t>(static_cast<const int8_t*>(base)[idx]);
    case kI16:
      return pt.is_unsigned
                 ? static_cast<int64_t>(static_cast<const uint16_t*>(base)[idx])
                 : static_cast<int64_t>(static_cast<const int16_t*>(base)[idx]);
    case kI32:
      return pt.is_unsigned
                 ? static_cast<int64_t>(static_cast<const uint32_t*>(base)[idx])
                 : static_cast<int64_t>(static_cast<const int32_t*>(base)[idx]);
    case kI64:
    case kDec64:
      return static_cast<const int64_t*>(base)[idx];
    default:
      CHECK_MSG(false, "ReadIntFromElement on non-integer PhysType");
      return 0;
  }
}

void WriteIntToElement(void* dst, size_t idx, PhysType pt, int64_t v) noexcept {
  using enum PhysTypeKind;
  switch (pt.kind) {
    case kI8:
      static_cast<uint8_t*>(dst)[idx] = static_cast<uint8_t>(v);
      return;
    case kI16:
      static_cast<uint16_t*>(dst)[idx] = static_cast<uint16_t>(v);
      return;
    case kI32:
      static_cast<uint32_t*>(dst)[idx] = static_cast<uint32_t>(v);
      return;
    case kI64:
    case kDec64:
      static_cast<int64_t*>(dst)[idx] = v;
      return;
    default:
      CHECK_MSG(false, "WriteIntToElement on non-integer PhysType");
  }
}

Value ValueFromElement(const TileColumnView& col, const void* base,
                       size_t idx) {
  using enum PhysTypeKind;
  switch (col.phys_type.kind) {
    case kNull:
      return {};
    case kI1:
    case kI8:
    case kI16:
    case kI32:
    case kI64:
      return MakeIntLikeValue(col.logical_type, col.phys_type.is_unsigned,
                              ReadIntFromElement(base, idx, col.phys_type));
    case kI128: {
      const Decimal128Bits b = static_cast<const Decimal128Bits*>(base)[idx];
      const uint8_t s = col.phys_type.scale == kUnspecifiedDecimalScale
                            ? uint8_t{0}
                            : col.phys_type.scale;
      return Value::Numeric(b.ToNumeric(s));
    }
    case kDec64:
      return Value::Numeric(Decimal64ToNumeric(
          static_cast<const int64_t*>(base)[idx], col.phys_type.scale));
    case kDec128:
      return Value::Numeric(
          static_cast<const Decimal128Bits*>(base)[idx].ToNumeric(
              col.phys_type.scale));
    case kF64:
      return Value(static_cast<const double*>(base)[idx]);
    case kTs128: {
      const TimestampValue ts = static_cast<const TimestampValue*>(base)[idx];
      return col.logical_type == ValueType::kDatetime ? Value::Datetime(ts)
                                                      : Value::Timestamp(ts);
    }
    case kInterval24:
      return Value::Interval(static_cast<const IntervalValue*>(base)[idx]);
    case kSlice16: {
      const std::string_view sv =
          static_cast<const StringSlice*>(base)[idx].View();
      if (col.logical_type == ValueType::kBytes) {
        return Value::Bytes(sv);
      }
      Value v(std::string(sv.data(), sv.size()));
      if (col.is_json) {
        v.SetJson();
      } else if (!col.has_mixed_collation &&
                 col.collation != Collation::kNone) {
        v.SetCollation(static_cast<uint8_t>(col.collation));
      }
      return v;
    }
    case kDictCode: {
      uint32_t code = 0;
      if (col.phys_type.byte_width == 1) {
        code = static_cast<const uint8_t*>(base)[idx];
      } else if (col.phys_type.byte_width == 2) {
        code = static_cast<const uint16_t*>(base)[idx];
      } else {
        code = static_cast<const uint32_t*>(base)[idx];
      }
      return Value(static_cast<int64_t>(code)).WithUnsigned();
    }
    case kBoxedValue:
      return static_cast<const Value*>(base)[idx];
    case kRowRef:
    case kToken:
      CHECK_MSG(false,
                "TileColumnView::ValueAtPhysical on unresolved kRowRef/kToken");
      return {};
  }
  return {};
}

// Resolves a non-NULL physical row of `kFlat`/`kConst`/`kDict`/`kRle` to
// `(value_array_base, element_index)`.
std::pair<const void*, size_t> ResolveValueSlot(const TileColumnView& col,
                                                uint32_t phys_row) noexcept {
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
      CHECK_MSG(false, "ResolveValueSlot unsupported encoding");
      return {nullptr, 0};
  }
  return {nullptr, 0};
}

constexpr bool CanDirectWriteColumn(const TileColumnView& col) noexcept {
  if (col.is_heterogeneous || col.has_mixed_collation || col.is_json) {
    return false;
  }
  using enum PhysTypeKind;
  const PhysTypeKind pk = col.phys_type.kind;
  switch (col.logical_type) {
    case ValueType::kInt64:
      return pk == kI1 || pk == kI8 || pk == kI16 || pk == kI32 || pk == kI64;
    case ValueType::kDate:
    case ValueType::kTime:
      return pk == kI8 || pk == kI16 || pk == kI32 || pk == kI64;
    case ValueType::kDouble:
      return pk == kF64;
    case ValueType::kTimestamp:
    case ValueType::kDatetime:
      return pk == kTs128;
    case ValueType::kNumeric:
      return (pk == kDec64 || pk == kDec128) &&
             col.phys_type.scale <= Numeric128::kMaxNumericScale;
    case ValueType::kVarChar:
    case ValueType::kBytes:
      return pk == kSlice16;
    default:
      return false;
  }
}

ColumnVector MakeEmptyTypedColumn(const TileColumnView& col) {
  ColumnVector cv(col.logical_type, 0);
  const bool is_u =
      col.logical_type == ValueType::kInt64 && col.phys_type.is_unsigned;
  const Collation coll = col.logical_type == ValueType::kVarChar
                             ? col.collation
                             : Collation::kNone;
  cv.RebindEmptyType(col.logical_type, is_u, coll);
  if (col.logical_type == ValueType::kNumeric &&
      col.GetDecimalLayout() != DecimalLayout::kNone) {
    cv.SetDecimalHint(col.GetDecimalLayout(), col.Scale());
  }
  return cv;
}

ColumnVector MakeAllNullColumn(const TileColumnView& col, uint32_t count) {
  if (col.logical_type == ValueType::kNull) {
    ColumnVector cv;
    cv.SetConstant(Value{}, count);
    return cv;
  }
  ColumnVector cv = MakeEmptyTypedColumn(col);
  cv.AppendNullBatch(count);
  return cv;
}

template <typename T>
bool CopyFixedToDirectWrite(const TileColumnView& col, const uint32_t* sel,
                            uint32_t n, const ColumnVector::DirectWrite& dw) {
  auto* dst = static_cast<T*>(dw.data);
  if (sel == nullptr && col.encoding == TileEncoding::kFlat) {
    if (n > 0) {
      std::memcpy(dst, col.data, static_cast<size_t>(n) * sizeof(T));
      if (col.null_bm != nullptr) {
        std::memcpy(dw.null_bitmap, col.null_bm,
                    TileNullWords(n) * sizeof(uint64_t));
      }
    }
    return col.null_bm != nullptr;
  }
  bool has_nulls = false;
  for (uint32_t i = 0; i < n; ++i) {
    const uint32_t pr = sel != nullptr ? sel[i] : i;
    if (pr == kNullRowIndex || col.IsNullPhysical(pr)) {
      SetBit(dw.null_bitmap, i);
      dst[i] = T{};
      has_nulls = true;
      continue;
    }
    const auto [base, idx] = ResolveValueSlot(col, pr);
    dst[i] = static_cast<const T*>(base)[idx];
  }
  return has_nulls;
}

bool CopyInt64ToDirectWrite(const TileColumnView& col, const uint32_t* sel,
                            uint32_t n, const ColumnVector::DirectWrite& dw) {
  if (col.encoding != TileEncoding::kForBp &&
      (col.phys_type.kind == PhysTypeKind::kI64 ||
       col.phys_type.kind == PhysTypeKind::kDec64)) {
    return CopyFixedToDirectWrite<int64_t>(col, sel, n, dw);
  }
  auto* dst = static_cast<int64_t*>(dw.data);
  bool has_nulls = false;
  for (uint32_t i = 0; i < n; ++i) {
    const uint32_t pr = sel != nullptr ? sel[i] : i;
    if (pr == kNullRowIndex || col.IsNullPhysical(pr)) {
      SetBit(dw.null_bitmap, i);
      dst[i] = 0;
      has_nulls = true;
      continue;
    }
    if (col.encoding == TileEncoding::kForBp) {
      dst[i] = col.ForBpValueAt(pr);
    } else {
      const auto [base, idx] = ResolveValueSlot(col, pr);
      dst[i] = ReadIntFromElement(base, idx, col.phys_type);
    }
  }
  return has_nulls;
}

StatusOr<TileColumnView> ConvertColumnFromChunk(
    const ColumnVector& cv, uint32_t phys_rows, TileArena& arena,
    const TileFromChunkOptions& opts, std::vector<BufferPin>* pins) {
  const UnifiedVectorFormat uvf = cv.ToUnifiedFormat(nullptr);
  const ValueType vt = cv.Type();
  const bool is_u = vt == ValueType::kInt64 && cv.IsUnsigned();
  const Collation coll =
      vt == ValueType::kVarChar ? cv.ColumnCollation() : Collation::kNone;

  if (uvf.format == VectorFormat::kConstant) {
    if (phys_rows == 0) {
      TileColumnView out;
      out.logical_type = vt;
      out.phys_type = PhysType::FromLogical(vt, is_u, uvf.decimal_layout,
                                            uvf.decimal_scale);
      out.encoding = TileEncoding::kConst;
      out.collation = coll;
      out.const_is_null = uvf.const_is_null || vt == ValueType::kNull;
      out.repr = ArenaRepr(opts.alias_set);
      return out;
    }
    if (uvf.const_is_null || vt == ValueType::kNull) {
      const PhysType pt = PhysType::FromLogical(vt, is_u, uvf.decimal_layout,
                                                uvf.decimal_scale);
      ASSIGN_OR_RETURN(TileColumnView, out,
                       TileColumnView::MakeConstNull(vt, pt, phys_rows, arena,
                                                     opts.alias_set));
      out.collation = coll;
      return out;
    }
    const Value v = cv.ValueAt(0);
    return TileColumnView::MakeConstValue(v, phys_rows, arena, opts.alias_set);
  }

  const bool force_boxed =
      cv.IsHeterogeneous() || cv.HasMixedCollation() ||
      vt == ValueType::kArray || vt == ValueType::kStruct ||
      (vt == ValueType::kNumeric && uvf.decimal_layout == DecimalLayout::kNone);
  if (force_boxed) {
    const uint64_t* null_bm = nullptr;
    uint32_t null_count = 0;
    const Status ns = CopyNullBitmap(uvf.null_bitmap, uvf.null_words, phys_rows,
                                     arena, &null_bm, &null_count);
    if (!ns.ok()) return ns;
    ASSIGN_OR_RETURN(Value*, dst, arena.AllocValues(phys_rows));
    for (uint32_t r = 0; r < phys_rows; ++r) {
      if (!BitAt(null_bm, r)) {
        dst[r] = cv.ValueAt(r);
      }
    }
    TileColumnView out;
    out.data = dst;
    out.null_bm = null_bm;
    out.phys_rows = phys_rows;
    out.null_count = null_count;
    out.logical_type = vt;
    out.phys_type =
        PhysType{.kind = PhysTypeKind::kBoxedValue, .is_unsigned = is_u};
    out.encoding = TileEncoding::kFlat;
    out.collation = coll;
    out.is_heterogeneous = cv.IsHeterogeneous();
    out.has_mixed_collation = cv.HasMixedCollation();
    out.repr = ArenaRepr(opts.alias_set);
    out.repr.tail_padding_bytes = 0;
    return out;
  }

  if (vt == ValueType::kNull) {
    return TileColumnView::MakeConstNull(ValueType::kNull,
                                         PhysType{.kind = PhysTypeKind::kNull},
                                         phys_rows, arena, opts.alias_set);
  }

  if (uvf.format == VectorFormat::kDict8) {
    const auto& dict_pin = cv.DictEntriesPin();
    const auto& entries = *uvf.dict_entries;
    if (entries.size() > UINT32_MAX) {
      return Status(StatusCode::kTooBigData);
    }
    const uint64_t* null_bm = nullptr;
    uint32_t null_count = 0;
    const Status ns = CopyNullBitmap(uvf.null_bitmap, uvf.null_words, phys_rows,
                                     arena, &null_bm, &null_count);
    if (!ns.ok()) return ns;
    if (entries.empty()) {
      if (null_count < phys_rows) {
        return Status(StatusCode::kCorrupt);
      }
      ASSIGN_OR_RETURN(TileColumnView, out,
                       TileColumnView::MakeConstNull(
                           vt, PhysType{.kind = PhysTypeKind::kSlice16},
                           phys_rows, arena, opts.alias_set));
      out.collation = coll;
      return out;
    }
    ASSIGN_OR_RETURN(
        StringSlice*, dict_slices,
        arena.AllocTypedPadded<StringSlice>(entries.size(), false));
    for (size_t i = 0; i < entries.size(); ++i) {
      const std::string_view sv(entries[i]);
      if (sv.size() > UINT32_MAX) {
        return Status(StatusCode::kTooBigData);
      }
      dict_slices[i] = sv.size() <= StringSlice::kInlineLimit
                           ? StringSlice::MakeInline(sv)
                           : StringSlice::MakePointer(
                                 sv.data(), static_cast<uint32_t>(sv.size()));
    }
    ASSIGN_OR_RETURN(uint8_t*, codes,
                     arena.AllocTypedPadded<uint8_t>(phys_rows, false));
    if (phys_rows > 0) {
      for (uint32_t r = 0; r < phys_rows; ++r) {
        const bool is_null = BitAt(null_bm, r);
        const uint8_t code = uvf.dict_codes[r];
        if (!is_null && code >= entries.size()) {
          return Status(StatusCode::kCorrupt);
        }
        codes[r] = is_null ? uint8_t{0} : code;
      }
    }
    if (dict_pin != nullptr) {
      pins->push_back(BufferPin::Wrap(dict_pin));
    }
    TileColumnView out;
    out.data = codes;
    out.null_bm = null_bm;
    out.phys_rows = phys_rows;
    out.null_count = null_count;
    out.logical_type = vt;
    out.phys_type = PhysType{.kind = PhysTypeKind::kSlice16};
    out.encoding = TileEncoding::kDict;
    out.collation = coll;
    out.repr = ArenaRepr(opts.alias_set, true);
    bool ascii_only = !entries.empty() &&
                      (vt == ValueType::kVarChar || vt == ValueType::kBytes);
    for (size_t i = 0; ascii_only && i < entries.size(); ++i) {
      for (char ch : dict_slices[i].View()) {
        if ((static_cast<unsigned char>(ch) & 0x80U) != 0U) {
          ascii_only = false;
          break;
        }
      }
    }
    out.meta.dict = TileDictMeta{
        .values = dict_slices,
        .dict_size = static_cast<uint32_t>(entries.size()),
        .code_bytes = 1,
        .ordered = uvf.dict_ordered && coll != Collation::kCaseInsensitive,
        .ascii_only = ascii_only,
        .dict_id = uvf.dict_id != 0
                       ? uvf.dict_id
                       : (dict_pin != nullptr ? NextTileDictId() : 0),
        .gen = uvf.dict_gen != 0 ? uvf.dict_gen : cv.Generation(),
    };
    return out;
  }

  const uint64_t* null_bm = nullptr;
  uint32_t null_count = 0;
  const Status ns = CopyNullBitmap(uvf.null_bitmap, uvf.null_words, phys_rows,
                                   arena, &null_bm, &null_count);
  if (!ns.ok()) return ns;

  const PhysType pt =
      PhysType::FromLogical(vt, is_u, uvf.decimal_layout, uvf.decimal_scale);
  void* dst_data = nullptr;

  auto copy_trivial = [&](const void* src_ptr, size_t elem_bytes) -> Status {
    if (phys_rows == 0) return Status::kSuccess;
    if (static_cast<size_t>(phys_rows) > SIZE_MAX / elem_bytes) {
      return Status(StatusCode::kTooBigData);
    }
    const size_t nbytes = static_cast<size_t>(phys_rows) * elem_bytes;
    ASSIGN_OR_RETURN(void*, buf, arena.AllocPadded(nbytes, false));
    std::memcpy(buf, src_ptr, nbytes);
    dst_data = buf;
    return Status::kSuccess;
  };

  switch (pt.kind) {
    case PhysTypeKind::kI64:
    case PhysTypeKind::kDec64: {
      const Status s = copy_trivial(uvf.ints, sizeof(int64_t));
      if (!s.ok()) return s;
      break;
    }
    case PhysTypeKind::kF64: {
      const Status s = copy_trivial(uvf.doubles, sizeof(double));
      if (!s.ok()) return s;
      break;
    }
    case PhysTypeKind::kDec128: {
      const Status s = copy_trivial(uvf.decimals128, sizeof(Decimal128Bits));
      if (!s.ok()) return s;
      break;
    }
    case PhysTypeKind::kTs128: {
      const Status s = copy_trivial(uvf.timestamps, sizeof(TimestampValue));
      if (!s.ok()) return s;
      break;
    }
    case PhysTypeKind::kInterval24: {
      if (phys_rows > 0) {
        ASSIGN_OR_RETURN(
            IntervalValue*, dst,
            arena.AllocTypedPadded<IntervalValue>(phys_rows, false));
        const auto& nested = cv.NestedData();
        for (uint32_t r = 0; r < phys_rows; ++r) {
          if (BitAt(null_bm, r)) {
            dst[r] = IntervalValue{};
          } else {
            dst[r] = nested[r].AsInterval();
          }
        }
        dst_data = dst;
      }
      break;
    }
    case PhysTypeKind::kSlice16: {
      if (phys_rows > 0) {
        ASSIGN_OR_RETURN(StringSlice*, dst,
                         arena.AllocTypedPadded<StringSlice>(phys_rows, false));
        if (opts.copy_indirect_payloads) {
          for (uint32_t r = 0; r < phys_rows; ++r) {
            if (BitAt(null_bm, r)) {
              std::memset(&dst[r], 0, sizeof(StringSlice));
              continue;
            }
            const StringSlice& s = uvf.strings[r];
            if (s.IsInlined()) {
              dst[r] = StringSlice::MakeInline(s.View());
            } else {
              ASSIGN_OR_RETURN(StringSlice, copied, arena.StoreSlice(s.View()));
              dst[r] = copied;
            }
          }
        } else {
          std::memcpy(dst, uvf.strings,
                      static_cast<size_t>(phys_rows) * sizeof(StringSlice));
          if (null_bm != nullptr) {
            for (uint32_t r = 0; r < phys_rows; ++r) {
              if (BitAt(null_bm, r)) {
                std::memset(&dst[r], 0, sizeof(StringSlice));
              }
            }
          }
        }
        dst_data = dst;
      }
      break;
    }
    default:
      return Status(StatusCode::kInvalidArgument);
  }

  TileColumnView out;
  out.data = dst_data;
  out.null_bm = null_bm;
  out.phys_rows = phys_rows;
  out.null_count = null_count;
  out.logical_type = vt;
  out.phys_type = pt;
  out.encoding = TileEncoding::kFlat;
  out.collation = coll;
  out.repr = ArenaRepr(opts.alias_set, true);
  if (!pt.IsTrivial()) {
    out.repr.tail_padding_bytes = 0;
  }
  return out;
}

}  // namespace

// ============================================================================
// TileArena
// ============================================================================

struct TileArena::FrozenOwner {
  std::vector<Slab> slabs;
  std::vector<DtorRecord> dtors;
  QueryMemoryGrant::LocalBatchCache charge;
  size_t global_reserved{0};

  ~FrozenOwner() {
    for (size_t i = dtors.size(); i > 0; --i) {
      const DtorRecord& rec = dtors[i - 1U];
      if (rec.destroy != nullptr && rec.count > 0) {
        rec.destroy(rec.ptr, rec.count);
      }
    }
    dtors.clear();
    for (const Slab& s : slabs) {
      TileArena::FreeSlabMemory(s);
    }
    slabs.clear();
    charge.ReleaseAll();
    if (global_reserved > 0) {
      ProcessMemoryBudget::Global().Release(MemoryPoolKind::kQuery,
                                            global_reserved);
      global_reserved = 0;
    }
  }
};

QueryMemoryGrant* TileArena::CurrentGrant() noexcept {
  auto* scope = OocQueryScope::CurrentScope();
  return scope != nullptr ? scope->Grant() : nullptr;
}

void TileArena::FreeSlabMemory(Slab slab) noexcept {
  if (slab.data != nullptr) {
    ::operator delete(slab.data, std::align_val_t{kTileAlignBytes});
  }
}

TileArena::TileArena() : TileArena(CurrentGrant()) {}

TileArena::TileArena(QueryMemoryGrant* grant, TileArenaBilling billing,
                     size_t initial_slab_bytes)
    : grant_(grant),
      billing_(billing),
      use_grant_(billing == TileArenaBilling::kGrantOrGlobal &&
                 grant != nullptr && !grant->Unlimited()),
      initial_slab_bytes_(
          initial_slab_bytes == 0
              ? kTileAlignBytes
              : (initial_slab_bytes > SIZE_MAX - (kTileAlignBytes - 1U)
                     ? kMaxGrowthSlabBytes
                     : RoundUpAlign(initial_slab_bytes, kTileAlignBytes))),
      charge_(use_grant_ ? grant_ : nullptr, 0) {}

TileArena::TileArena(TileArena&& other) noexcept
    : grant_(std::exchange(other.grant_, nullptr)),
      billing_(other.billing_),
      use_grant_(std::exchange(other.use_grant_, false)),
      initial_slab_bytes_(other.initial_slab_bytes_),
      charge_(std::move(other.charge_)),
      global_reserved_(std::exchange(other.global_reserved_, 0)),
      slabs_(std::move(other.slabs_)),
      dtors_(std::move(other.dtors_)),
      active_slab_(std::exchange(other.active_slab_, 0)),
      offset_(std::exchange(other.offset_, 0)),
      slab_alloc_count_(std::exchange(other.slab_alloc_count_, 0)),
      last_wire_rows_(std::exchange(other.last_wire_rows_, 0)),
      last_wire_bytes_(std::exchange(other.last_wire_bytes_, 0)) {}

TileArena& TileArena::operator=(TileArena&& other) noexcept {
  if (this != &other) {
    ReleaseAll();
    grant_ = std::exchange(other.grant_, nullptr);
    billing_ = other.billing_;
    use_grant_ = std::exchange(other.use_grant_, false);
    initial_slab_bytes_ = other.initial_slab_bytes_;
    charge_ = std::move(other.charge_);
    global_reserved_ = std::exchange(other.global_reserved_, 0);
    slabs_ = std::move(other.slabs_);
    dtors_ = std::move(other.dtors_);
    active_slab_ = std::exchange(other.active_slab_, 0);
    offset_ = std::exchange(other.offset_, 0);
    slab_alloc_count_ = std::exchange(other.slab_alloc_count_, 0);
    last_wire_rows_ = std::exchange(other.last_wire_rows_, 0);
    last_wire_bytes_ = std::exchange(other.last_wire_bytes_, 0);
  }
  return *this;
}

bool TileArena::TryCharge(size_t bytes) noexcept {
  if (bytes == 0 || billing_ == TileArenaBilling::kExternallyAccounted) {
    return true;
  }
  if (billing_ == TileArenaBilling::kWire) {
    if (bytes <= kMaxRetainedSlabBytes) {
      return true;
    }
    // Bill oversized wide-row wire slabs against kQuery (hard limit only) so
    // TotalUsed()/soft-limit pressure see bursts and extreme bursts fail with
    // kMemoryLimitExceeded rather than OOM-killing the process.
    if (!ProcessMemoryBudget::Global().TryReserveNoFault(MemoryPoolKind::kQuery,
                                                         bytes, false)) {
      return false;
    }
    global_reserved_ += bytes;
    return true;
  }
  try {
    if (use_grant_) {
      return charge_.Reserve(bytes);
    }
    if (!ProcessMemoryBudget::Global().TryReserve(MemoryPoolKind::kQuery, bytes,
                                                  true)) {
      return false;
    }
    global_reserved_ += bytes;
    return true;
  } catch (...) {
    return false;
  }
}

void TileArena::ReleaseCharge(size_t bytes) noexcept {
  if (bytes == 0 || billing_ == TileArenaBilling::kExternallyAccounted ||
      (billing_ == TileArenaBilling::kWire && bytes <= kMaxRetainedSlabBytes)) {
    return;
  }
  if (use_grant_) {
    charge_.Release(bytes);
    return;
  }
  const size_t n = std::min(bytes, global_reserved_);
  if (n > 0) {
    global_reserved_ -= n;
    ProcessMemoryBudget::Global().Release(MemoryPoolKind::kQuery, n);
  }
}

void TileArena::DestroyDtorsFrom(size_t keep) noexcept {
  while (dtors_.size() > keep) {
    const DtorRecord rec = dtors_.back();
    dtors_.pop_back();
    if (rec.destroy != nullptr && rec.count > 0) {
      rec.destroy(rec.ptr, rec.count);
    }
  }
}

void TileArena::FreeSlabsFrom(size_t keep) noexcept {
  size_t freed = 0;
  while (slabs_.size() > keep) {
    const Slab s = slabs_.back();
    slabs_.pop_back();
    if (billing_ != TileArenaBilling::kWire ||
        s.capacity > kMaxRetainedSlabBytes) {
      freed += s.capacity;
    }
    FreeSlabMemory(s);
  }
  ReleaseCharge(freed);
}

StatusOr<std::byte*> TileArena::AllocRaw(size_t bytes, size_t align) noexcept {
  assert(align >= 1 && align <= kTileAlignBytes && std::has_single_bit(align));
  if (bytes == 0) {
    return static_cast<std::byte*>(nullptr);
  }
  if (active_slab_ < slabs_.size()) {
    const size_t mask = align - 1U;
    if (offset_ <= SIZE_MAX - mask) {
      const size_t aligned = (offset_ + mask) & ~mask;
      const Slab& cur = slabs_[active_slab_];
      if (aligned <= cur.capacity && bytes <= cur.capacity - aligned) {
        std::byte* ptr = cur.data + aligned;
        offset_ = aligned + bytes;
        return ptr;
      }
    }
  }
  if (bytes > SIZE_MAX - (kTileAlignBytes - 1U)) {
    return Status(StatusCode::kTooBigData);
  }
  const size_t min_cap = RoundUpAlign(bytes, kTileAlignBytes);
  const size_t grown =
      slabs_.empty()
          ? initial_slab_bytes_
          : std::min(slabs_.back().capacity, kMaxGrowthSlabBytes / 2U) * 2U;
  size_t cap = std::max(min_cap, grown);
  // Fall back to exact `min_cap` when geometric prefetch exceeds remaining
  // grant headroom so small allocations do not spuriously fail.
  if (!TryCharge(cap)) {
    if (cap == min_cap || !TryCharge(min_cap)) {
      return Status(StatusCode::kMemoryLimitExceeded);
    }
    cap = min_cap;
  }
  auto* mem = static_cast<std::byte*>(
      ::operator new(cap, std::align_val_t{kTileAlignBytes}, std::nothrow));
  if (mem == nullptr) {
    if (billing_ != TileArenaBilling::kWire || cap > kMaxRetainedSlabBytes) {
      ReleaseCharge(cap);
    }
    return Status(StatusCode::kMemoryLimitExceeded);
  }
  try {
    slabs_.push_back(Slab{mem, cap});
  } catch (...) {
    FreeSlabMemory(Slab{mem, cap});
    if (billing_ != TileArenaBilling::kWire || cap > kMaxRetainedSlabBytes) {
      ReleaseCharge(cap);
    }
    return Status(StatusCode::kMemoryLimitExceeded);
  }
  ++slab_alloc_count_;
  active_slab_ = slabs_.size() - 1U;
  offset_ = bytes;
  return mem;
}

StatusOr<void*> TileArena::AllocPadded(size_t payload_bytes,
                                       bool zero_payload) noexcept {
  if (payload_bytes == 0) {
    return static_cast<void*>(nullptr);
  }
  if (payload_bytes > SIZE_MAX - kTileTailPadBytes) {
    return Status(StatusCode::kTooBigData);
  }
  const size_t need = payload_bytes + kTileTailPadBytes;
  ASSIGN_OR_RETURN(std::byte*, raw, AllocRaw(need, kTileAlignBytes));
  if (zero_payload || kMsanActive) {
    std::memset(raw, 0, need);
  } else {
    std::memset(raw + payload_bytes, 0, kTileTailPadBytes);
  }
  return static_cast<void*>(raw);
}

StatusOr<uint64_t*> TileArena::AllocNullBitmap(uint32_t rows,
                                               bool zero_init) noexcept {
  if (rows == 0) {
    return static_cast<uint64_t*>(nullptr);
  }
  return AllocTypedPadded<uint64_t>(TileNullWords(rows), zero_init);
}

StatusOr<const uint64_t*> TileArena::AllocAllOnesBitmap(
    uint32_t rows) noexcept {
  if (rows == 0) {
    return static_cast<const uint64_t*>(nullptr);
  }
  if (rows == kDefaultVectorSize) {
    static constexpr size_t kWords = TileNullWords(kDefaultVectorSize);
    static constexpr size_t kPadWords = kTileTailPadBytes / sizeof(uint64_t);
    alignas(kTileAlignBytes) static constexpr std::array<uint64_t,
                                                         kWords + kPadWords>
        kAllOnesDefault = [] {
          std::array<uint64_t, kWords + kPadWords> arr{};
          for (size_t i = 0; i < kWords; ++i) {
            arr[i] = ~uint64_t{0};
          }
          arr[kWords - 1U] = TailWordMask(kDefaultVectorSize);
          return arr;
        }();
    return kAllOnesDefault.data();
  }
  ASSIGN_OR_RETURN(uint64_t*, bm, AllocNullBitmap(rows, false));
  const size_t words = TileNullWords(rows);
  std::fill_n(bm, words, ~uint64_t{0});
  bm[words - 1U] = TailWordMask(rows);
  return bm;
}

StatusOr<const char*> TileArena::StoreBytes(std::string_view sv) noexcept {
  if (sv.empty()) {
    return "";
  }
  ASSIGN_OR_RETURN(std::byte*, raw, AllocRaw(sv.size(), 1));
  std::memcpy(raw, sv.data(), sv.size());
  return reinterpret_cast<const char*>(raw);
}

StatusOr<StringSlice> TileArena::StoreSlice(std::string_view sv) noexcept {
  if (sv.size() > UINT32_MAX) {
    return Status(StatusCode::kTooBigData);
  }
  if (sv.size() <= StringSlice::kInlineLimit) {
    return StringSlice::MakeInline(sv);
  }
  ASSIGN_OR_RETURN(const char*, ptr, StoreBytes(sv));
  return StringSlice::MakePointer(ptr, static_cast<uint32_t>(sv.size()));
}

template <typename T>
StatusOr<T*> TileArena::AllocNonTrivial(uint32_t count) noexcept {
  static_assert(alignof(T) <= kTileAlignBytes);
  if (count == 0) {
    return static_cast<T*>(nullptr);
  }
  if (static_cast<size_t>(count) > SIZE_MAX / sizeof(T)) {
    return Status(StatusCode::kTooBigData);
  }
  const Watermark wm = Mark();
  ASSIGN_OR_RETURN(void*, raw,
                   AllocPadded(static_cast<size_t>(count) * sizeof(T), false));
  auto* arr = static_cast<T*>(raw);
  try {
    dtors_.push_back(DtorRecord{arr, 0, &DestroyArray<T>});
  } catch (...) {
    Rewind(wm);
    return Status(StatusCode::kMemoryLimitExceeded);
  }
  size_t built = 0;
  try {
    for (; built < count; ++built) {
      std::construct_at(arr + built);
    }
  } catch (...) {
    dtors_.back().count = built;
    Rewind(wm);
    return Status(StatusCode::kMemoryLimitExceeded);
  }
  dtors_.back().count = count;
  return arr;
}

StatusOr<Value*> TileArena::AllocValues(uint32_t count) noexcept {
  return AllocNonTrivial<Value>(count);
}

StatusOr<ZoneMap*> TileArena::AllocZoneMaps(uint32_t count) noexcept {
  return AllocNonTrivial<ZoneMap>(count);
}

void TileArena::Rewind(Watermark mark) noexcept {
  assert(mark.slab_count <= slabs_.size());
  assert(mark.dtor_count <= dtors_.size());
  assert(mark.slab_count == 0
             ? (mark.active_slab == 0 && mark.offset == 0)
             : (mark.active_slab < mark.slab_count &&
                mark.offset <= slabs_[mark.active_slab].capacity));
  DestroyDtorsFrom(mark.dtor_count);
  FreeSlabsFrom(mark.slab_count);
  active_slab_ = mark.active_slab;
  offset_ = mark.offset;
}

void TileArena::Reset() noexcept {
  DestroyDtorsFrom(0);
  if (slabs_.empty()) {
    active_slab_ = 0;
    offset_ = 0;
    return;
  }
  if (slabs_.size() == 1U) {
    if (slabs_[0].capacity > kMaxRetainedSlabBytes) {
      FreeSlabsFrom(0);
    }
    active_slab_ = 0;
    offset_ = 0;
    return;
  }
  // MB-6: retain a single slab covering the batch high-water mark (up to
  // kMaxRetainedSlabBytes) instead of keeping the smallest slabs_[0].
  size_t total_cap = 0;
  size_t best = slabs_.size();
  for (size_t i = 0; i < slabs_.size(); ++i) {
    const size_t cap = slabs_[i].capacity;
    total_cap = cap > SIZE_MAX - total_cap ? SIZE_MAX : total_cap + cap;
    if (cap <= kMaxRetainedSlabBytes &&
        (best == slabs_.size() || cap > slabs_[best].capacity)) {
      best = i;
    }
  }
  const size_t target_raw = std::min(total_cap, kMaxRetainedSlabBytes);
  if (best < slabs_.size() && slabs_[best].capacity >= target_raw) {
    if (best != 0) {
      std::swap(slabs_[0], slabs_[best]);
    }
    FreeSlabsFrom(1U);
  } else {
    FreeSlabsFrom(0);
    const size_t rounded = RoundUpAlign(target_raw, kTileAlignBytes);
    const size_t target = rounded <= kMaxRetainedSlabBytes / 2U
                              ? std::bit_ceil(rounded)
                              : kMaxRetainedSlabBytes;
    if (target > 0 && TryCharge(target)) {
      auto* mem = static_cast<std::byte*>(::operator new(
          target, std::align_val_t{kTileAlignBytes}, std::nothrow));
      if (mem != nullptr) {
        try {
          slabs_.push_back(Slab{mem, target});
          ++slab_alloc_count_;
        } catch (...) {
          FreeSlabMemory(Slab{mem, target});
          ReleaseCharge(target);
        }
      } else {
        ReleaseCharge(target);
      }
    }
  }
  active_slab_ = 0;
  offset_ = 0;
}

void TileArena::ReleaseAll() noexcept {
  DestroyDtorsFrom(0);
  for (const Slab& s : slabs_) {
    FreeSlabMemory(s);
  }
  slabs_.clear();
  active_slab_ = 0;
  offset_ = 0;
  charge_.ReleaseAll();
  if (global_reserved_ > 0) {
    ProcessMemoryBudget::Global().Release(MemoryPoolKind::kQuery,
                                          global_reserved_);
    global_reserved_ = 0;
  }
}

StatusOr<BufferPin> TileArena::FreezeToPin() noexcept {
  if (slabs_.empty() && dtors_.empty() && ChargedBytes() == 0) {
    return BufferPin{};
  }
  std::shared_ptr<FrozenOwner> owner;
  try {
    owner = std::make_shared<FrozenOwner>();
  } catch (...) {
    return Status(StatusCode::kMemoryLimitExceeded);
  }
  owner->slabs = std::move(slabs_);
  owner->dtors = std::move(dtors_);
  owner->charge = std::move(charge_);
  owner->global_reserved = std::exchange(global_reserved_, 0);
  slabs_.clear();
  dtors_.clear();
  active_slab_ = 0;
  offset_ = 0;
  charge_ = QueryMemoryGrant::LocalBatchCache(use_grant_ ? grant_ : nullptr, 0);
  return BufferPin::Wrap(std::move(owner));
}

size_t TileArena::CapacityBytes() const noexcept {
  size_t total = 0;
  for (const Slab& s : slabs_) {
    total += s.capacity;
  }
  return total;
}

size_t TileArena::UsedBytes() const noexcept {
  if (slabs_.empty()) return 0;
  size_t total = 0;
  for (size_t i = 0; i < active_slab_ && i < slabs_.size(); ++i) {
    total += slabs_[i].capacity;
  }
  return total + offset_;
}

// ============================================================================
// TileColumnView
// ============================================================================

uint32_t TileColumnView::DictCodeAt(uint32_t phys_row) const noexcept {
  assert(encoding == TileEncoding::kDict && phys_row < phys_rows);
  switch (meta.dict.code_bytes) {
    case 1:
      return static_cast<const uint8_t*>(data)[phys_row];
    case 2:
      return static_cast<const uint16_t*>(data)[phys_row];
    case 4:
      return static_cast<const uint32_t*>(data)[phys_row];
    default:
      CHECK_MSG(false, "TileColumnView::DictCodeAt invalid code_bytes");
      return 0;
  }
}

uint32_t TileColumnView::RleRunIndex(uint32_t phys_row) const noexcept {
  assert(encoding == TileEncoding::kRle && phys_row < phys_rows);
  const uint32_t* begin = meta.rle.run_ends;
  const uint32_t* end = begin + meta.rle.run_count;
  const uint32_t* it = std::upper_bound(begin, end, phys_row);
  assert(it != end);
  return static_cast<uint32_t>(it - begin);
}

int64_t TileColumnView::ForBpValueAt(uint32_t phys_row) const noexcept {
  assert(encoding == TileEncoding::kForBp && phys_row < phys_rows);
  const uint8_t bw = meta.for_bp.bit_width;
  if (bw == 0) {
    return NarrowForBpValue(static_cast<uint64_t>(meta.for_bp.base), phys_type);
  }
  const auto* bytes = static_cast<const uint8_t*>(data);
  uint64_t delta = 0;
  if (meta.for_bp.fastlanes) {
    const uint32_t local_idx = meta.for_bp.first_row + phys_row;
    assert(local_idx < fastlanes::kTileSize);
    delta = fastlanes::UnpackOneFromTile1024(bytes, bw, local_idx);
  } else {
    const uint64_t bit_pos =
        (static_cast<uint64_t>(meta.for_bp.first_row) + phys_row) * bw;
    size_t bi = static_cast<size_t>(bit_pos >> 3U);
    auto bo = static_cast<uint32_t>(bit_pos & 7U);
    uint32_t remaining = bw;
    if (meta.for_bp.msb_first) {
      while (remaining > 0) {
        const uint32_t take = std::min<uint32_t>(remaining, 8U - bo);
        const uint32_t shift = 8U - bo - take;
        const auto mask = static_cast<uint8_t>((uint32_t{1} << take) - 1U);
        const uint64_t chunk = (bytes[bi] >> shift) & mask;
        delta = (delta << take) | chunk;
        remaining -= take;
        ++bi;
        bo = 0;
      }
    } else {
      uint32_t dst_shift = 0;
      while (remaining > 0) {
        const uint32_t take = std::min<uint32_t>(remaining, 8U - bo);
        const auto mask = static_cast<uint8_t>((uint32_t{1} << take) - 1U);
        const uint64_t chunk = (bytes[bi] >> bo) & mask;
        delta |= chunk << dst_shift;
        dst_shift += take;
        remaining -= take;
        ++bi;
        bo = 0;
      }
    }
  }
  const uint64_t stride = meta.for_bp.stride;
  const uint64_t scaled = (stride == 1ULL) ? delta : (delta * stride);
  return NarrowForBpValue(static_cast<uint64_t>(meta.for_bp.base) + scaled,
                          phys_type);
}

Value TileColumnView::ValueAtPhysical(uint32_t phys_row) const {
  CHECK_MSG(phys_row < phys_rows,
            "TileColumnView::ValueAtPhysical out of range");
  CHECK_MSG(encoding != TileEncoding::kRowRef &&
                phys_type.kind != PhysTypeKind::kRowRef,
            "TileColumnView::ValueAtPhysical called on unresolved kRowRef");
  if (IsNullPhysical(phys_row)) {
    return {};
  }
  if (encoding == TileEncoding::kForBp) {
    const int64_t v = ForBpValueAt(phys_row);
    if (phys_type.kind == PhysTypeKind::kDec64) {
      return Value::Numeric(Decimal64ToNumeric(v, phys_type.scale));
    }
    return MakeIntLikeValue(logical_type, phys_type.is_unsigned, v);
  }
  const auto [base, idx] = ResolveValueSlot(*this, phys_row);
  return ValueFromElement(*this, base, idx);
}

bool TileColumnView::Valid() const noexcept {
  if (!IsValidPhysTypeForTile(phys_type)) {
    return false;
  }
  if (null_count > phys_rows) {
    return false;
  }
  // Core C9/L22 invariant across all 6 encodings:
  //   null_bm == nullptr <=> null_count == 0.
  if ((null_bm == nullptr) != (null_count == 0)) {
    return false;
  }
  if (repr.alignment == 0 || !std::has_single_bit(repr.alignment)) {
    return false;
  }
  if (encoding == TileEncoding::kFlat && !phys_type.IsTrivial() &&
      repr.tail_padding_bytes != 0U) {
    return false;
  }
  const uintptr_t align_mask = static_cast<uintptr_t>(repr.alignment) - 1U;
  if (data != nullptr &&
      (reinterpret_cast<uintptr_t>(data) & align_mask) != 0U) {
    return false;
  }
  if (null_bm != nullptr) {
    const uintptr_t bm_mask =
        std::max<uintptr_t>(align_mask, alignof(uint64_t) - 1U);
    if ((reinterpret_cast<uintptr_t>(null_bm) & bm_mask) != 0U) {
      return false;
    }
    const size_t words = TileNullWords(phys_rows);
    const uint64_t tail_mask = TailWordMask(phys_rows);
    if ((null_bm[words - 1U] & ~tail_mask) != 0ULL) {
      return false;
    }
    if (CountNullBits(null_bm, words, phys_rows) != null_count) {
      return false;
    }
  }

  switch (encoding) {
    case TileEncoding::kFlat:
      if (phys_type.kind == PhysTypeKind::kNull) {
        return data == nullptr && null_count == phys_rows;
      }
      return phys_rows == 0 || data != nullptr;

    case TileEncoding::kConst:
      if (const_is_null) {
        return data == nullptr && null_count == phys_rows;
      }
      if (phys_type.kind == PhysTypeKind::kNull) {
        return false;
      }
      return null_count == 0 && (phys_rows == 0 || data != nullptr);

    case TileEncoding::kDict: {
      if (phys_type.kind == PhysTypeKind::kNull ||
          phys_type.kind == PhysTypeKind::kRowRef) {
        return false;
      }
      const uint8_t cb = meta.dict.code_bytes;
      if (cb != 1 && cb != 2 && cb != 4) {
        return false;
      }
      if (meta.dict.dict_size > 0 && meta.dict.values == nullptr) {
        return false;
      }
      if (meta.dict.dict_size == 0 && null_count != phys_rows) {
        return false;
      }
      if (phys_rows > 0 && data == nullptr) {
        return false;
      }
      for (uint32_t r = 0; r < phys_rows; ++r) {
        if (!IsNullPhysical(r) && DictCodeAt(r) >= meta.dict.dict_size) {
          return false;
        }
      }
      return true;
    }

    case TileEncoding::kRle: {
      if (phys_rows == 0) {
        return meta.rle.run_count == 0 && meta.rle.run_null_bm == nullptr;
      }
      if (meta.rle.run_count == 0 || meta.rle.run_ends == nullptr) {
        return false;
      }
      if ((meta.rle.run_null_bm == nullptr) != (null_count == 0)) {
        return false;
      }
      if (phys_type.kind == PhysTypeKind::kNull && null_count != phys_rows) {
        return false;
      }
      if (null_count < phys_rows && phys_type.kind != PhysTypeKind::kNull &&
          data == nullptr) {
        return false;
      }
      uint32_t prev = 0;
      uint64_t rle_nulls = 0;
      for (uint32_t i = 0; i < meta.rle.run_count; ++i) {
        const uint32_t end = meta.rle.run_ends[i];
        if (end <= prev || end > phys_rows) {
          return false;
        }
        if (BitAt(meta.rle.run_null_bm, i)) {
          // Combined with `rle_nulls == null_count` and the total popcount
          // check above, verifying every null run is all-ones in `null_bm`
          // proves exact bit-for-bit agreement in O(run_count + phys_rows/64).
          if (!IsBitRangeAllOnes(null_bm, prev, end)) {
            return false;
          }
          rle_nulls += end - prev;
        }
        prev = end;
      }
      return prev == phys_rows && rle_nulls == null_count;
    }

    case TileEncoding::kForBp: {
      if (!IsForBpPhysType(phys_type.kind) ||
          meta.for_bp.bit_width > phys_type.ElementBytes() * 8U ||
          meta.for_bp.stride == 0ULL) {
        return false;
      }
      if (meta.for_bp.fastlanes &&
          (meta.for_bp.msb_first || meta.for_bp.bit_width == 0 ||
           meta.for_bp.first_row > fastlanes::kTileSize)) {
        return false;
      }
      if (meta.for_bp.bit_width == 0 || phys_rows == 0) {
        return true;
      }
      if (data == nullptr) {
        return false;
      }
      if (meta.for_bp.fastlanes) {
        const uint64_t end_row =
            static_cast<uint64_t>(meta.for_bp.first_row) + phys_rows;
        if (end_row > fastlanes::kTileSize) {
          return false;
        }
        return fastlanes::TileByteSize(meta.for_bp.bit_width) <=
               meta.for_bp.packed_bytes;
      }
      // `end_row < 2^33`, `bit_width <= 64`, so `end_row * bit_width < 2^39`.
      const uint64_t end_row =
          static_cast<uint64_t>(meta.for_bp.first_row) + phys_rows;
      const uint64_t total_bits = end_row * meta.for_bp.bit_width;
      const uint64_t need_bytes = (total_bits + 7ULL) >> 3U;
      return need_bytes <= meta.for_bp.packed_bytes;
    }

    case TileEncoding::kRowRef:
      if (meta.row_ref.ref_bytes != 4 && meta.row_ref.ref_bytes != 8) {
        return false;
      }
      if (phys_type.kind == PhysTypeKind::kRowRef &&
          (phys_type.byte_width != meta.row_ref.ref_bytes ||
           phys_type.aux != meta.row_ref.owner_id)) {
        return false;
      }
      return phys_rows == 0 || data != nullptr;
  }
  return false;
}

size_t TileColumnView::EstimateBytes() const noexcept {
  size_t total =
      null_bm != nullptr ? TileNullWords(phys_rows) * sizeof(uint64_t) : 0;
  const size_t elem = phys_type.ElementBytes();
  switch (encoding) {
    case TileEncoding::kFlat:
      total += static_cast<size_t>(phys_rows) * elem;
      break;
    case TileEncoding::kConst:
      if (!const_is_null && data != nullptr) total += elem;
      break;
    case TileEncoding::kDict:
      total += static_cast<size_t>(phys_rows) * meta.dict.code_bytes;
      total += static_cast<size_t>(meta.dict.dict_size) * elem;
      break;
    case TileEncoding::kRle:
      total +=
          static_cast<size_t>(meta.rle.run_count) * (elem + sizeof(uint32_t));
      if (meta.rle.run_null_bm != nullptr) {
        total += TileNullWords(meta.rle.run_count) * sizeof(uint64_t);
      }
      break;
    case TileEncoding::kForBp:
      total += meta.for_bp.packed_bytes;
      break;
    case TileEncoding::kRowRef:
      total += static_cast<size_t>(phys_rows) * meta.row_ref.ref_bytes;
      break;
  }
  return total;
}

StatusOr<TileColumnView> TileColumnView::MakeConstNull(ValueType logical_type,
                                                       PhysType phys_type,
                                                       uint32_t phys_rows,
                                                       TileArena& arena,
                                                       AliasSetId alias_set) {
  if (!IsValidPhysTypeForTile(phys_type)) {
    return Status(StatusCode::kInvalidArgument);
  }
  ASSIGN_OR_RETURN(const uint64_t*, bm, arena.AllocAllOnesBitmap(phys_rows));
  TileColumnView col;
  col.data = nullptr;
  col.null_bm = bm;
  col.phys_rows = phys_rows;
  col.null_count = phys_rows;
  col.logical_type = logical_type;
  col.phys_type = phys_type;
  col.encoding = TileEncoding::kConst;
  col.const_is_null = true;
  col.repr = ArenaRepr(alias_set, true);
  return col;
}

StatusOr<TileColumnView> TileColumnView::MakeConstValue(const Value& value,
                                                        uint32_t phys_rows,
                                                        TileArena& arena,
                                                        AliasSetId alias_set) {
  if (value.IsNull()) {
    return MakeConstNull(ValueType::kNull,
                         PhysType{.kind = PhysTypeKind::kNull}, phys_rows,
                         arena, alias_set);
  }
  ArenaRollbackGuard guard(arena);
  TileColumnView col;
  col.phys_rows = phys_rows;
  col.null_count = 0;
  col.null_bm = nullptr;
  col.logical_type = value.type;
  col.encoding = TileEncoding::kConst;
  col.const_is_null = false;
  col.repr = ArenaRepr(alias_set, true);

  const auto store_boxed = [&]() -> Status {
    col.phys_type = PhysType{.kind = PhysTypeKind::kBoxedValue,
                             .is_unsigned = value.IsUnsigned()};
    col.is_json = value.IsJson();
    if (phys_rows > 0) {
      ASSIGN_OR_RETURN(Value*, slot, arena.AllocValues(1));
      try {
        *slot = value;
      } catch (const std::bad_alloc&) {
        return Status(StatusCode::kMemoryLimitExceeded);
      }
      col.data = slot;
    }
    return Status::kSuccess;
  };

  if (value.IsJson() || value.IsVector() || value.type == ValueType::kArray ||
      value.type == ValueType::kStruct ||
      (value.type == ValueType::kInt64 && value.Collation() == 4)) {
    const Status s = store_boxed();
    if (!s.ok()) return s;
    guard.Commit();
    return col;
  }

  switch (value.type) {
    case ValueType::kInt64:
    case ValueType::kDate:
    case ValueType::kTime: {
      col.phys_type = PhysType::FromLogical(value.type, value.IsUnsigned());
      if (phys_rows > 0) {
        ASSIGN_OR_RETURN(int64_t*, slot,
                         arena.AllocTypedPadded<int64_t>(1, false));
        if (value.type == ValueType::kDate) {
          *slot = value.DateDays();
        } else if (value.type == ValueType::kTime) {
          *slot = value.AsTimeNanos();
        } else {
          *slot = value.AsInt64();
        }
        col.data = slot;
      }
      break;
    }
    case ValueType::kDouble: {
      col.phys_type = PhysType{.kind = PhysTypeKind::kF64};
      if (phys_rows > 0) {
        ASSIGN_OR_RETURN(double*, slot,
                         arena.AllocTypedPadded<double>(1, false));
        *slot = value.AsDouble();
        col.data = slot;
      }
      break;
    }
    case ValueType::kTimestamp:
    case ValueType::kDatetime: {
      col.phys_type = PhysType{.kind = PhysTypeKind::kTs128};
      if (phys_rows > 0) {
        ASSIGN_OR_RETURN(TimestampValue*, slot,
                         arena.AllocTypedPadded<TimestampValue>(1, false));
        *slot = value.type == ValueType::kDatetime ? value.AsDatetime()
                                                   : value.AsTimestamp();
        col.data = slot;
      }
      break;
    }
    case ValueType::kInterval: {
      col.phys_type = PhysType{.kind = PhysTypeKind::kInterval24};
      if (phys_rows > 0) {
        ASSIGN_OR_RETURN(IntervalValue*, slot,
                         arena.AllocTypedPadded<IntervalValue>(1, false));
        *slot = value.AsInterval();
        col.data = slot;
      }
      break;
    }
    case ValueType::kNumeric: {
      const Numeric128 n = value.AsNumeric();
      int64_t v64 = 0;
      const Decimal128Bits b128 = Decimal128Bits::FromNumeric(n);
      if (n.Scale() <= Numeric128::kMaxNumericScale && FitsDecimal64(n, &v64)) {
        col.phys_type =
            PhysType{.kind = PhysTypeKind::kDec64, .scale = n.Scale()};
        if (phys_rows > 0) {
          ASSIGN_OR_RETURN(int64_t*, slot,
                           arena.AllocTypedPadded<int64_t>(1, false));
          *slot = v64;
          col.data = slot;
        }
      } else if (n.Scale() <= Numeric128::kMaxNumericScale &&
                 IsValidDecimal128Bits(b128)) {
        col.phys_type =
            PhysType{.kind = PhysTypeKind::kDec128, .scale = n.Scale()};
        if (phys_rows > 0) {
          ASSIGN_OR_RETURN(Decimal128Bits*, slot,
                           arena.AllocTypedPadded<Decimal128Bits>(1, false));
          *slot = b128;
          col.data = slot;
        }
      } else {
        const Status s = store_boxed();
        if (!s.ok()) return s;
      }
      break;
    }
    case ValueType::kVarChar:
    case ValueType::kBytes: {
      col.phys_type = PhysType{.kind = PhysTypeKind::kSlice16};
      if (value.type == ValueType::kVarChar) {
        col.collation = CollationOf(value);
      }
      if (phys_rows > 0) {
        const std::string_view sv = value.RawBytesView();
        ASSIGN_OR_RETURN(StringSlice, slice, arena.StoreSlice(sv));
        ASSIGN_OR_RETURN(StringSlice*, slot,
                         arena.AllocTypedPadded<StringSlice>(1, false));
        *slot = slice;
        col.data = slot;
      }
      break;
    }
    default: {
      const Status s = store_boxed();
      if (!s.ok()) return s;
      break;
    }
  }
  guard.Commit();
  return col;
}

// ============================================================================
// TileColumnWriter
// ============================================================================

TileColumnWriter::TileColumnWriter(TileColumnWriter&& other) noexcept
    : arena_(std::exchange(other.arena_, nullptr)),
      mark_(other.mark_),
      data_(std::exchange(other.data_, nullptr)),
      null_bm_(std::exchange(other.null_bm_, nullptr)),
      max_rows_(std::exchange(other.max_rows_, 0)),
      logical_type_(other.logical_type_),
      phys_type_(other.phys_type_),
      opts_(other.opts_),
      active_(std::exchange(other.active_, false)) {}

TileColumnWriter& TileColumnWriter::operator=(
    TileColumnWriter&& other) noexcept {
  if (this != &other) {
    arena_ = std::exchange(other.arena_, nullptr);
    mark_ = other.mark_;
    data_ = std::exchange(other.data_, nullptr);
    null_bm_ = std::exchange(other.null_bm_, nullptr);
    max_rows_ = std::exchange(other.max_rows_, 0);
    logical_type_ = other.logical_type_;
    phys_type_ = other.phys_type_;
    opts_ = other.opts_;
    active_ = std::exchange(other.active_, false);
  }
  return *this;
}

StatusOr<TileColumnWriter> TileColumnWriter::BeginFlat(
    TileArena& arena, ValueType logical_type, PhysType phys_type,
    uint32_t max_rows, bool may_have_nulls, const Options& opts) noexcept {
  if (!IsValidPhysTypeForTile(phys_type)) {
    return Status(StatusCode::kInvalidArgument);
  }
  const TileArena::Watermark mark = arena.Mark();
  ArenaRollbackGuard guard(arena);
  void* data = nullptr;
  if (max_rows > 0 && phys_type.kind != PhysTypeKind::kNull) {
    if (phys_type.kind == PhysTypeKind::kBoxedValue) {
      ASSIGN_OR_RETURN(Value*, vals, arena.AllocValues(max_rows));
      data = vals;
    } else {
      const size_t elem = phys_type.ElementBytes();
      if (static_cast<size_t>(max_rows) > SIZE_MAX / elem) {
        return Status(StatusCode::kTooBigData);
      }
      ASSIGN_OR_RETURN(
          void*, raw,
          arena.AllocPadded(static_cast<size_t>(max_rows) * elem, false));
      data = raw;
    }
  }
  uint64_t* null_bm = nullptr;
  if (max_rows > 0 &&
      (may_have_nulls || phys_type.kind == PhysTypeKind::kNull)) {
    ASSIGN_OR_RETURN(uint64_t*, bm,
                     arena.AllocNullBitmap(max_rows, opts.zero_null_bitmap));
    if (phys_type.kind == PhysTypeKind::kNull) {
      const size_t words = TileNullWords(max_rows);
      std::fill_n(bm, words, ~uint64_t{0});
      bm[words - 1U] = TailWordMask(max_rows);
    }
    null_bm = bm;
  }
  guard.Commit();

  TileColumnWriter w;
  w.arena_ = &arena;
  w.mark_ = mark;
  w.data_ = data;
  w.null_bm_ = null_bm;
  w.max_rows_ = max_rows;
  w.logical_type_ = logical_type;
  w.phys_type_ = phys_type;
  w.opts_ = opts;
  w.active_ = true;
  return w;
}

TileColumnView TileColumnWriter::Commit(
    uint32_t actual_rows, std::optional<uint32_t> known_null_count) noexcept {
  CHECK_MSG(active_, "TileColumnWriter::Commit on inactive writer");
  CHECK_MSG(actual_rows <= max_rows_,
            "TileColumnWriter::Commit exceeds reserved capacity");
  active_ = false;

  uint32_t null_count = 0;
  const uint64_t* published_bm = nullptr;
  if (actual_rows > 0 && phys_type_.kind == PhysTypeKind::kNull) {
    const size_t words = TileNullWords(actual_rows);
    std::fill_n(null_bm_, words, ~uint64_t{0});
    null_bm_[words - 1U] = TailWordMask(actual_rows);
    null_count = actual_rows;
    published_bm = null_bm_;
  } else if (actual_rows > 0 && null_bm_ != nullptr) {
    const size_t words = TileNullWords(actual_rows);
    null_bm_[words - 1U] &= TailWordMask(actual_rows);
    if (known_null_count.has_value()) {
      null_count = *known_null_count;
      assert(null_count == CountNullBits(null_bm_, words, actual_rows));
    } else {
      null_count = CountNullBits(null_bm_, words, actual_rows);
    }
    if (null_count > 0) {
      published_bm = null_bm_;
      if (phys_type_.kind == PhysTypeKind::kSlice16 && data_ != nullptr) {
        auto* slices = static_cast<StringSlice*>(data_);
        for (size_t w = 0; w < words; ++w) {
          uint64_t bits = null_bm_[w];
          while (bits != 0ULL) {
            const auto bit = static_cast<uint32_t>(std::countr_zero(bits));
            const size_t idx = (w << 6U) + bit;
            std::memset(&slices[idx], 0, sizeof(StringSlice));
            bits &= bits - 1ULL;
          }
        }
      }
    }
  } else {
    assert(!known_null_count.has_value() || *known_null_count == 0);
  }

  // Preserve L22's 64B zeroed tail-padding contract on short commits.
  // `[max_rows_ * elem, max_rows_ * elem + 64)` was already zeroed by
  // `AllocPadded`, so zeroing `min(64, gap)` covers the full 64B tail.
  if (actual_rows > 0 && actual_rows < max_rows_) {
    if (data_ != nullptr && phys_type_.IsTrivial() &&
        phys_type_.kind != PhysTypeKind::kNull) {
      const size_t elem = phys_type_.ElementBytes();
      const size_t used = static_cast<size_t>(actual_rows) * elem;
      const size_t gap = static_cast<size_t>(max_rows_ - actual_rows) * elem;
      std::memset(static_cast<std::byte*>(data_) + used, 0,
                  std::min(kTileTailPadBytes, gap));
    }
    if (published_bm != nullptr) {
      const size_t used_words = TileNullWords(actual_rows);
      const size_t max_words = TileNullWords(max_rows_);
      if (used_words < max_words) {
        const size_t gap = (max_words - used_words) * sizeof(uint64_t);
        std::memset(null_bm_ + used_words, 0, std::min(kTileTailPadBytes, gap));
      }
    }
  }

  TileColumnView col;
  col.data = (actual_rows == 0 || phys_type_.kind == PhysTypeKind::kNull)
                 ? nullptr
                 : data_;
  col.null_bm = published_bm;
  col.phys_rows = actual_rows;
  col.null_count = null_count;
  col.logical_type = logical_type_;
  col.phys_type = phys_type_;
  col.encoding = TileEncoding::kFlat;
  col.collation = opts_.collation;
  col.precision = opts_.precision;
  col.is_bool = opts_.is_bool;
  col.is_json = opts_.is_json;
  col.is_heterogeneous = opts_.is_heterogeneous;
  col.has_mixed_collation = opts_.has_mixed_collation;
  col.repr = ArenaRepr(opts_.alias_set, true);
  if (!phys_type_.IsTrivial()) {
    col.repr.tail_padding_bytes = 0;
  }
  return col;
}

void TileColumnWriter::Abort() noexcept {
  if (!active_) return;
  active_ = false;
  if (arena_ != nullptr) {
    arena_->Rewind(mark_);
  }
  data_ = nullptr;
  null_bm_ = nullptr;
  max_rows_ = 0;
}

// ============================================================================
// TileView
// ============================================================================

void TileView::Reset() noexcept {
  cols_.clear();
  zone_maps_.clear();
  pins_.clear();
  selection_ = nullptr;
  positions_ = nullptr;
  phys_rows_ = 0;
  sel_count_ = 0;
}

void TileView::SetColumns(uint32_t phys_rows,
                          std::vector<TileColumnView> cols) {
  for (const TileColumnView& c : cols) {
    CHECK_MSG(c.phys_rows == phys_rows,
              "TileView::SetColumns column phys_rows mismatch");
  }
  cols_ = std::move(cols);
  phys_rows_ = phys_rows;
  zone_maps_.clear();
  selection_ = nullptr;
  positions_ = nullptr;
  sel_count_ = 0;
}

void TileView::SetColumn(size_t slot, TileColumnView col) {
  CHECK_MSG(slot < cols_.size(), "TileView::SetColumn out of range");
  CHECK_MSG(col.phys_rows == phys_rows_,
            "TileView::SetColumn phys_rows mismatch");
  cols_[slot] = col;
  if (slot < zone_maps_.size()) {
    zone_maps_[slot] = nullptr;
  }
}

void TileView::ProjectSlotsInPlace(std::span<const size_t> slots) {
  const size_t src_n = cols_.size();
  std::vector<TileColumnView> next_cols;
  next_cols.reserve(slots.size());
  for (size_t s : slots) {
    CHECK_MSG(s < src_n, "TileView::ProjectSlotsInPlace slot out of range");
    next_cols.push_back(cols_[s]);
  }
  cols_ = std::move(next_cols);
  if (!zone_maps_.empty()) {
    std::vector<const ZoneMap*> next_zm;
    next_zm.reserve(slots.size());
    for (size_t s : slots) {
      next_zm.push_back(s < zone_maps_.size() ? zone_maps_[s] : nullptr);
    }
    zone_maps_ = std::move(next_zm);
  }
}

TileView TileView::Project(std::span<const size_t> slots) const {
  TileView copy = *this;
  copy.ProjectSlotsInPlace(slots);
  return copy;
}

void TileView::SetSelection(const uint32_t* phys_indices,
                            uint32_t count) noexcept {
  selection_ = phys_indices;
  sel_count_ = phys_indices != nullptr ? count : 0;
}

Status TileView::SliceInPlace(uint32_t offset, uint32_t count,
                              TileArena& arena) {
  const uint32_t cur = Size();
  if (offset > cur || count > cur - offset) {
    return Status(StatusCode::kInvalidArgument);
  }
  if (offset == 0 && count == cur) {
    return Status::kSuccess;
  }
  if (count == 0) {
    SetEmptySelection();
    return Status::kSuccess;
  }
  if (selection_ != nullptr) {
    selection_ += offset;
    sel_count_ = count;
    return Status::kSuccess;
  }
  ASSIGN_OR_RETURN(uint32_t*, sel,
                   arena.AllocTypedPadded<uint32_t>(count, false));
  for (uint32_t i = 0; i < count; ++i) {
    sel[i] = offset + i;
  }
  SetSelection(sel, count);
  return Status::kSuccess;
}

const RowPosition& TileView::PositionAt(uint32_t logical_row) const noexcept {
  static const RowPosition kInvalidPos{};
  CHECK_MSG(logical_row < Size(), "TileView::PositionAt out of range");
  if (positions_ == nullptr) {
    return kInvalidPos;
  }
  const uint32_t pr = MapRow(logical_row);
  if (pr == kNullRowIndex) {
    return kInvalidPos;
  }
  return positions_[pr];
}

const ZoneMap* TileView::ZoneMapAt(size_t slot) const noexcept {
  if (slot >= zone_maps_.size()) {
    return nullptr;
  }
  const ZoneMap* zm = zone_maps_[slot];
  if (zm == nullptr || !zm->Initialized() ||
      zm->ValueCount() + zm->NullCount() != phys_rows_) {
    return nullptr;
  }
  if (selection_ != nullptr && zm->NullCount() == 0) {
    for (uint32_t i = 0; i < sel_count_; ++i) {
      if (selection_[i] == kNullRowIndex) {
        return nullptr;
      }
    }
  }
  return zm;
}

void TileView::SetZoneMaps(std::vector<const ZoneMap*> maps) {
  CHECK_MSG(maps.empty() || maps.size() == cols_.size(),
            "TileView::SetZoneMaps size mismatch");
  zone_maps_ = std::move(maps);
}

void TileView::AddPin(BufferPin pin) {
  if (!pin) return;
  const void* id = pin.Identity();
  for (const BufferPin& existing : pins_) {
    if (existing.Identity() == id) {
      return;
    }
  }
  pins_.push_back(std::move(pin));
}

bool TileView::IsNull(size_t slot, uint32_t logical_row) const noexcept {
  CHECK_MSG(slot < cols_.size(), "TileView::IsNull slot out of range");
  CHECK_MSG(logical_row < Size(), "TileView::IsNull row out of range");
  const uint32_t pr = MapRow(logical_row);
  if (pr == kNullRowIndex) {
    return true;
  }
  return cols_[slot].IsNullPhysical(pr);
}

Value TileView::ValueAt(size_t slot, uint32_t logical_row) const {
  CHECK_MSG(slot < cols_.size(), "TileView::ValueAt slot out of range");
  CHECK_MSG(logical_row < Size(), "TileView::ValueAt row out of range");
  const uint32_t pr = MapRow(logical_row);
  if (pr == kNullRowIndex) {
    return {};
  }
  return cols_[slot].ValueAtPhysical(pr);
}

Row TileView::RowAt(uint32_t logical_row) const {
  CHECK_MSG(logical_row < Size(), "TileView::RowAt out of range");
  OocQueryScope::RecordRowConversion(1);
  std::vector<Value> vals;
  vals.reserve(cols_.size());
  for (size_t c = 0; c < cols_.size(); ++c) {
    vals.push_back(ValueAt(c, logical_row));
  }
  return Row(std::move(vals));
}

StatusOr<TileColumnView> TileView::FlattenColumn(
    const TileColumnView& col, const uint32_t* phys_selection, uint32_t count,
    TileArena& arena, bool copy_strings, AliasSetId alias_set) {
  if (col.encoding == TileEncoding::kRowRef ||
      col.phys_type.kind == PhysTypeKind::kRowRef ||
      !IsValidPhysTypeForTile(col.phys_type)) {
    return Status(StatusCode::kInvalidArgument);
  }
  bool has_null_idx = false;
  if (phys_selection == nullptr) {
    if (count > col.phys_rows) {
      return Status(StatusCode::kInvalidArgument);
    }
  } else {
    for (uint32_t i = 0; i < count; ++i) {
      const uint32_t pr = phys_selection[i];
      if (pr == kNullRowIndex) {
        has_null_idx = true;
      } else if (pr >= col.phys_rows) {
        return Status(StatusCode::kInvalidArgument);
      }
    }
  }

  const bool may_have_nulls = col.HasNulls() || has_null_idx ||
                              col.phys_type.kind == PhysTypeKind::kNull;
  const TileColumnWriter::Options wopts{
      .collation = col.collation,
      .precision = col.precision,
      .is_bool = col.is_bool,
      .is_json = col.is_json,
      .is_heterogeneous = col.is_heterogeneous,
      .has_mixed_collation = col.has_mixed_collation,
      .zero_null_bitmap = true,
      .alias_set = alias_set,
  };
  ASSIGN_OR_RETURN(
      TileColumnWriter, writer,
      TileColumnWriter::BeginFlat(arena, col.logical_type, col.phys_type, count,
                                  may_have_nulls, wopts));
  if (count == 0 || col.phys_type.kind == PhysTypeKind::kNull) {
    return writer.Commit(count,
                         col.phys_type.kind == PhysTypeKind::kNull ? count : 0);
  }

  uint64_t* dst_bm = writer.NullBitmap();
  uint32_t null_count = 0;

  if (col.phys_type.kind == PhysTypeKind::kBoxedValue) {
    auto* dst = writer.DataAs<Value>();
    try {
      for (uint32_t i = 0; i < count; ++i) {
        const uint32_t pr = phys_selection != nullptr ? phys_selection[i] : i;
        if (pr == kNullRowIndex || col.IsNullPhysical(pr)) {
          SetBit(dst_bm, i);
          ++null_count;
          continue;
        }
        const auto [base, idx] = ResolveValueSlot(col, pr);
        dst[i] = static_cast<const Value*>(base)[idx];
      }
    } catch (const std::bad_alloc&) {
      writer.Abort();
      return Status(StatusCode::kMemoryLimitExceeded);
    }
    return writer.Commit(count, null_count);
  }

  if (col.phys_type.kind == PhysTypeKind::kSlice16) {
    auto* dst = writer.DataAs<StringSlice>();
    const bool src_zero_padded = col.repr.slice_zero_padded;
    for (uint32_t i = 0; i < count; ++i) {
      const uint32_t pr = phys_selection != nullptr ? phys_selection[i] : i;
      if (pr == kNullRowIndex || col.IsNullPhysical(pr)) {
        SetBit(dst_bm, i);
        ++null_count;
        continue;
      }
      const auto [base, idx] = ResolveValueSlot(col, pr);
      const StringSlice& s = static_cast<const StringSlice*>(base)[idx];
      if (s.IsInlined()) {
        dst[i] = src_zero_padded ? s : StringSlice::MakeInline(s.View());
      } else if (copy_strings) {
        StatusOr<StringSlice> copied = arena.StoreSlice(s.View());
        if (!copied.HasValue()) {
          writer.Abort();
          return copied.GetStatus();
        }
        dst[i] = copied.MoveValue();
      } else {
        dst[i] = s;
      }
    }
    return writer.Commit(count, null_count);
  }

  if (col.encoding == TileEncoding::kForBp) {
    void* dst = writer.Data();
    for (uint32_t i = 0; i < count; ++i) {
      const uint32_t pr = phys_selection != nullptr ? phys_selection[i] : i;
      if (pr == kNullRowIndex || col.IsNullPhysical(pr)) {
        SetBit(dst_bm, i);
        WriteIntToElement(dst, i, col.phys_type, 0);
        ++null_count;
        continue;
      }
      WriteIntToElement(dst, i, col.phys_type, col.ForBpValueAt(pr));
    }
    return writer.Commit(count, null_count);
  }

  const size_t elem = col.phys_type.ElementBytes();
  auto* dst = static_cast<std::byte*>(writer.Data());
  if (phys_selection == nullptr && col.encoding == TileEncoding::kFlat) {
    std::memcpy(dst, col.data, static_cast<size_t>(count) * elem);
    if (col.null_bm != nullptr) {
      const size_t words = TileNullWords(count);
      std::memcpy(dst_bm, col.null_bm, words * sizeof(uint64_t));
      dst_bm[words - 1U] &= TailWordMask(count);
      null_count = (count == col.phys_rows)
                       ? col.null_count
                       : CountNullBits(dst_bm, words, count);
    }
    return writer.Commit(count, null_count);
  }

  for (uint32_t i = 0; i < count; ++i) {
    const uint32_t pr = phys_selection != nullptr ? phys_selection[i] : i;
    if (pr == kNullRowIndex || col.IsNullPhysical(pr)) {
      SetBit(dst_bm, i);
      std::memset(dst + static_cast<size_t>(i) * elem, 0, elem);
      ++null_count;
      continue;
    }
    const auto [base, idx] = ResolveValueSlot(col, pr);
    std::memcpy(dst + static_cast<size_t>(i) * elem,
                static_cast<const std::byte*>(base) + idx * elem, elem);
  }
  return writer.Commit(count, null_count);
}

StatusOr<TileColumnView> TileView::GatherColumnPreservingDict(
    const TileColumnView& col, const uint32_t* phys_selection, uint32_t count,
    TileArena& arena, bool copy_strings) {
  if (col.encoding == TileEncoding::kDict &&
      col.phys_type.kind == PhysTypeKind::kSlice16 &&
      col.meta.dict.dict_size > 0 && col.meta.dict.values != nullptr &&
      (col.meta.dict.code_bytes == 1 || col.meta.dict.code_bytes == 2 ||
       col.meta.dict.code_bytes == 4) &&
      count > 0) {
    const uint8_t cb = col.meta.dict.code_bytes;
    ArenaRollbackGuard guard(arena);
    const void* dict_slices = col.meta.dict.values;
    if (copy_strings) {
      const auto* src_slices =
          static_cast<const StringSlice*>(col.meta.dict.values);
      ASSIGN_OR_RETURN(
          StringSlice*, copied_dict,
          arena.AllocTypedPadded<StringSlice>(col.meta.dict.dict_size, false));
      for (uint32_t i = 0; i < col.meta.dict.dict_size; ++i) {
        ASSIGN_OR_RETURN(StringSlice, stored,
                         arena.StoreSlice(src_slices[i].View()));
        copied_dict[i] = stored;
      }
      dict_slices = copied_dict;
    }
    ASSIGN_OR_RETURN(void*, raw_codes,
                     arena.AllocPadded(static_cast<size_t>(count) * cb, false));
    uint64_t* null_bm = nullptr;
    uint32_t null_count = 0;
    const bool src_nulls = col.HasNulls();
    auto mark_null = [&](uint32_t i) -> Status {
      if (null_bm == nullptr) {
        ASSIGN_OR_RETURN(uint64_t*, bm,
                         arena.AllocNullBitmap(count, /*zero_init=*/true));
        null_bm = bm;
      }
      null_bm[i >> 6U] |= (uint64_t{1} << (i & 63U));
      ++null_count;
      return Status::kSuccess;
    };
    auto copy_codes = [&]<typename Code>() -> Status {
      const auto* in = static_cast<const uint8_t*>(col.data);
      auto* out = static_cast<Code*>(raw_codes);
      for (uint32_t i = 0; i < count; ++i) {
        const uint32_t pr = phys_selection != nullptr ? phys_selection[i] : i;
        if (pr == kNullRowIndex || (src_nulls && col.IsNullPhysical(pr))) {
          RETURN_IF_FAIL(mark_null(i));
          out[i] = 0;
        } else {
          Code v{};
          std::memcpy(&v, in + (static_cast<size_t>(pr) * sizeof(Code)),
                      sizeof(Code));
          out[i] = v;
        }
      }
      return Status::kSuccess;
    };
    if (cb == 1) {
      RETURN_IF_FAIL(copy_codes.template operator()<uint8_t>());
    } else if (cb == 2) {
      RETURN_IF_FAIL(copy_codes.template operator()<uint16_t>());
    } else {
      RETURN_IF_FAIL(copy_codes.template operator()<uint32_t>());
    }
    TileColumnView out = col;
    out.data = raw_codes;
    out.null_bm = null_count > 0 ? null_bm : nullptr;
    out.phys_rows = count;
    out.null_count = null_count;
    out.meta.dict.values = dict_slices;
    out.repr.alignment = static_cast<uint32_t>(kTileAlignBytes);
    out.repr.tail_padding_bytes = static_cast<uint32_t>(kTileTailPadBytes);
    if (copy_strings) {
      out.repr.slice_zero_padded = true;
    }
    guard.Commit();
    return out;
  }
  return FlattenColumn(col, phys_selection, count, arena, copy_strings,
                       col.repr.alias_set);
}

Status TileView::GatherInto(const TileView& src,
                            std::span<const uint32_t> logical_rows,
                            TileArena& arena, TileView* out,
                            std::span<const size_t> slots, bool copy_strings,
                            bool preserve_dict) {
  if (out == nullptr) {
    return Status(StatusCode::kInvalidArgument);
  }
  if (logical_rows.size() > UINT32_MAX) {
    return Status(StatusCode::kTooBigData);
  }
  const uint32_t src_size = src.Size();
  for (uint32_t lr : logical_rows) {
    if (lr != kNullRowIndex && lr >= src_size) {
      return Status(StatusCode::kInvalidArgument);
    }
  }
  for (size_t s : slots) {
    if (s >= src.ColumnCount()) {
      return Status(StatusCode::kInvalidArgument);
    }
  }

  const auto count = static_cast<uint32_t>(logical_rows.size());
  ArenaRollbackGuard guard(arena);
  try {
    std::vector<uint32_t> composed;
    const uint32_t* phys_sel = logical_rows.data();
    if (src.HasSelection() && count > 0) {
      ComposeRowMapping(src.Rows(), logical_rows, &composed);
      phys_sel = composed.data();
    }

    const size_t ncols = slots.empty() ? src.ColumnCount() : slots.size();
    std::vector<TileColumnView> cols;
    cols.reserve(ncols);
    for (size_t i = 0; i < ncols; ++i) {
      const size_t slot = slots.empty() ? i : slots[i];
      const TileColumnView& sc = src.Col(slot);
      const uint32_t* sel_ptr = count > 0 ? phys_sel : nullptr;
      ASSIGN_OR_RETURN(TileColumnView, gathered,
                       preserve_dict
                           ? GatherColumnPreservingDict(sc, sel_ptr, count,
                                                        arena, copy_strings)
                           : FlattenColumn(sc, sel_ptr, count, arena,
                                           copy_strings, sc.repr.alias_set));
      cols.push_back(gathered);
    }

    RowPosition* dst_pos = nullptr;
    if (src.HasPositions() && count > 0) {
      ASSIGN_OR_RETURN(RowPosition*, pos,
                       arena.AllocTypedPadded<RowPosition>(count, false));
      for (uint32_t i = 0; i < count; ++i) {
        const uint32_t pr = phys_sel[i];
        pos[i] = pr == kNullRowIndex ? RowPosition{} : src.Positions()[pr];
      }
      dst_pos = pos;
    }

    TileView result;
    result.SetColumns(count, std::move(cols));
    result.SetPositions(dst_pos);
    if (!copy_strings) {
      for (const BufferPin& pin : src.Pins()) {
        result.AddPin(pin);
      }
    }
    guard.Commit();
    *out = std::move(result);
    return Status::kSuccess;
  } catch (const std::bad_alloc&) {
    return Status(StatusCode::kMemoryLimitExceeded);
  }
}

Status TileView::CompactInto(TileArena& arena, TileView* out, bool copy_strings,
                             bool preserve_dict) const {
  if (out == nullptr) {
    return Status(StatusCode::kInvalidArgument);
  }
  const uint32_t count = Size();
  ArenaRollbackGuard guard(arena);
  try {
    std::vector<TileColumnView> cols;
    cols.reserve(cols_.size());
    const uint32_t* phys_sel = selection_;
    for (const TileColumnView& sc : cols_) {
      ASSIGN_OR_RETURN(TileColumnView, gathered,
                       preserve_dict
                           ? GatherColumnPreservingDict(sc, phys_sel, count,
                                                        arena, copy_strings)
                           : FlattenColumn(sc, phys_sel, count, arena,
                                           copy_strings, sc.repr.alias_set));
      cols.push_back(gathered);
    }

    RowPosition* dst_pos = nullptr;
    if (positions_ != nullptr && count > 0) {
      ASSIGN_OR_RETURN(RowPosition*, pos,
                       arena.AllocTypedPadded<RowPosition>(count, false));
      if (phys_sel == nullptr) {
        std::memcpy(pos, positions_,
                    static_cast<size_t>(count) * sizeof(RowPosition));
      } else {
        for (uint32_t i = 0; i < count; ++i) {
          const uint32_t pr = phys_sel[i];
          pos[i] = pr == kNullRowIndex ? RowPosition{} : positions_[pr];
        }
      }
      dst_pos = pos;
    }

    TileView result;
    result.SetColumns(count, std::move(cols));
    result.SetPositions(dst_pos);
    if (!copy_strings) {
      for (const BufferPin& pin : pins_) {
        result.AddPin(pin);
      }
    }
    guard.Commit();
    *out = std::move(result);
    return Status::kSuccess;
  } catch (const std::bad_alloc&) {
    return Status(StatusCode::kMemoryLimitExceeded);
  }
}

bool TileView::Valid() const noexcept {
  if (!zone_maps_.empty() && zone_maps_.size() != cols_.size()) {
    return false;
  }
  if (selection_ == nullptr && sel_count_ != 0) {
    return false;
  }
  if (selection_ != nullptr) {
    for (uint32_t i = 0; i < sel_count_; ++i) {
      const uint32_t pr = selection_[i];
      if (pr != kNullRowIndex && pr >= phys_rows_) {
        return false;
      }
    }
  }
  for (const TileColumnView& c : cols_) {
    if (c.phys_rows != phys_rows_ || !c.Valid()) {
      return false;
    }
  }
  return true;
}

size_t TileView::EstimateBytes() const noexcept {
  size_t total = 0;
  for (const TileColumnView& c : cols_) {
    total += c.EstimateBytes();
  }
  if (selection_ != nullptr) {
    total += static_cast<size_t>(sel_count_) * sizeof(uint32_t);
  }
  if (positions_ != nullptr) {
    total += static_cast<size_t>(phys_rows_) * sizeof(RowPosition);
  }
  return total;
}

// ============================================================================
// DataChunk boundary adapters (Q10=B)
// ============================================================================

Status TileViewFromDataChunk(const DataChunk& src, TileArena& arena,
                             TileView* out, const TileFromChunkOptions& opts) {
  if (out == nullptr) {
    return Status(StatusCode::kInvalidArgument);
  }
  if (src.PhysicalSize() > UINT32_MAX || src.Size() > UINT32_MAX) {
    return Status(StatusCode::kTooBigData);
  }

  ArenaRollbackGuard guard(arena);
  if (!opts.preserve_selection && src.HasSelection()) {
    TileFromChunkOptions inner = opts;
    inner.preserve_selection = true;
    inner.preserve_zone_maps = false;
    // Avoid copying unselected >12B strings before compaction; `src` stays
    // alive through `CompactInto` below.
    inner.copy_indirect_payloads = false;
    TileView tmp;
    const Status s = TileViewFromDataChunk(src, arena, &tmp, inner);
    if (!s.ok()) return s;
    const Status cs = tmp.CompactInto(arena, out, opts.copy_indirect_payloads);
    if (!cs.ok()) return cs;
    guard.Commit();
    return Status::kSuccess;
  }

  try {
    const auto phys_rows = static_cast<uint32_t>(src.PhysicalSize());
    const size_t ncols = src.ColumnCount();
    std::vector<TileColumnView> cols;
    cols.reserve(ncols);
    std::vector<BufferPin> pins;
    for (size_t c = 0; c < ncols; ++c) {
      ASSIGN_OR_RETURN(TileColumnView, tv_col,
                       ConvertColumnFromChunk(src.ColumnAt(c), phys_rows, arena,
                                              opts, &pins));
      cols.push_back(tv_col);
    }

    TileView result;
    result.SetColumns(phys_rows, std::move(cols));
    for (BufferPin& pin : pins) {
      result.AddPin(std::move(pin));
    }

    if (src.HasSelection()) {
      const std::span<const uint32_t> sel = src.Selection();
      if (sel.empty()) {
        result.SetEmptySelection();
      } else {
        ASSIGN_OR_RETURN(uint32_t*, dst_sel,
                         arena.AllocTypedPadded<uint32_t>(sel.size(), false));
        std::memcpy(dst_sel, sel.data(), sel.size() * sizeof(uint32_t));
        result.SetSelection(dst_sel, static_cast<uint32_t>(sel.size()));
      }
    }

    if (opts.preserve_positions && src.HasPositions() && phys_rows > 0) {
      const std::span<const RowPosition> src_pos = src.PhysicalPositions();
      ASSIGN_OR_RETURN(RowPosition*, dst_pos,
                       arena.AllocTypedPadded<RowPosition>(phys_rows, false));
      const size_t copy_n = std::min<size_t>(src_pos.size(), phys_rows);
      if (copy_n > 0) {
        std::memcpy(dst_pos, src_pos.data(), copy_n * sizeof(RowPosition));
      }
      for (size_t i = copy_n; i < phys_rows; ++i) {
        dst_pos[i] = RowPosition{};
      }
      result.SetPositions(dst_pos);
    }

    if (opts.preserve_zone_maps && ncols > 0 && phys_rows > 0) {
      uint32_t init_count = 0;
      for (size_t c = 0; c < ncols; ++c) {
        if (src.ZoneMapAt(c).Initialized()) {
          ++init_count;
        }
      }
      if (init_count > 0) {
        std::vector<const ZoneMap*> maps(ncols, nullptr);
        if (opts.copy_indirect_payloads) {
          ASSIGN_OR_RETURN(ZoneMap*, copied, arena.AllocZoneMaps(init_count));
          uint32_t k = 0;
          for (size_t c = 0; c < ncols; ++c) {
            const ZoneMap& zm = src.ZoneMapAt(c);
            if (zm.Initialized()) {
              copied[k] = zm;
              maps[c] = &copied[k];
              ++k;
            }
          }
        } else {
          for (size_t c = 0; c < ncols; ++c) {
            const ZoneMap& zm = src.ZoneMapAt(c);
            if (zm.Initialized()) {
              maps[c] = &zm;
            }
          }
        }
        result.SetZoneMaps(std::move(maps));
      }
    }

    guard.Commit();
    *out = std::move(result);
    return Status::kSuccess;
  } catch (const std::bad_alloc&) {
    return Status(StatusCode::kMemoryLimitExceeded);
  }
}

Status MaterializeTileToDataChunk(const TileView& tile, DataChunk* out,
                                  const Schema* schema,
                                  bool populate_zone_maps) {
  if (out == nullptr || !tile.Valid()) {
    return Status(StatusCode::kInvalidArgument);
  }
  if (schema != nullptr && schema->ColumnCount() != tile.ColumnCount()) {
    return Status(StatusCode::kInvalidArgument);
  }
  for (const TileColumnView& col : tile.Columns()) {
    if (col.encoding == TileEncoding::kRowRef ||
        col.phys_type.kind == PhysTypeKind::kRowRef) {
      return Status(StatusCode::kInvalidArgument);
    }
  }

  const uint32_t n = tile.Size();
  const uint32_t* sel = tile.SelectionData();
  bool has_null_row_in_sel = false;
  if (sel != nullptr) {
    for (uint32_t i = 0; i < n; ++i) {
      if (sel[i] == kNullRowIndex) {
        has_null_row_in_sel = true;
        break;
      }
    }
  }

  try {
    std::vector<ColumnVector> cols;
    cols.reserve(tile.ColumnCount());
    for (size_t c = 0; c < tile.ColumnCount(); ++c) {
      const TileColumnView& col = tile.Col(c);
      if (n == 0) {
        cols.push_back(MakeEmptyTypedColumn(col));
        continue;
      }
      if (col.phys_type.kind == PhysTypeKind::kNull ||
          (col.encoding == TileEncoding::kConst && col.const_is_null)) {
        cols.push_back(MakeAllNullColumn(col, n));
        continue;
      }
      if (col.encoding == TileEncoding::kConst && !has_null_row_in_sel) {
        ColumnVector cv;
        cv.SetConstant(col.ValueAtPhysical(0), n);
        cols.push_back(std::move(cv));
        continue;
      }
      if (CanDirectWriteColumn(col)) {
        ColumnVector::DirectWriteOptions dw_opts;
        if (col.logical_type == ValueType::kInt64) {
          dw_opts.is_unsigned = col.phys_type.is_unsigned;
        } else if (col.logical_type == ValueType::kVarChar) {
          dw_opts.collation = col.collation;
        } else if (col.logical_type == ValueType::kNumeric) {
          dw_opts.decimal_layout = col.GetDecimalLayout();
          dw_opts.decimal_scale = col.Scale();
        }
        ColumnVector cv(col.logical_type, 0);
        const ColumnVector::DirectWrite dw =
            cv.BeginDirectWrite(col.logical_type, n, dw_opts);
        bool has_nulls = false;
        switch (col.logical_type) {
          case ValueType::kInt64:
          case ValueType::kDate:
          case ValueType::kTime:
            has_nulls = CopyInt64ToDirectWrite(col, sel, n, dw);
            break;
          case ValueType::kDouble:
            has_nulls = CopyFixedToDirectWrite<double>(col, sel, n, dw);
            break;
          case ValueType::kTimestamp:
          case ValueType::kDatetime:
            has_nulls = CopyFixedToDirectWrite<TimestampValue>(col, sel, n, dw);
            break;
          case ValueType::kNumeric:
            if (col.phys_type.kind == PhysTypeKind::kDec64) {
              has_nulls = CopyInt64ToDirectWrite(col, sel, n, dw);
            } else {
              has_nulls =
                  CopyFixedToDirectWrite<Decimal128Bits>(col, sel, n, dw);
            }
            break;
          case ValueType::kVarChar:
          case ValueType::kBytes: {
            auto* dst = static_cast<StringSlice*>(dw.data);
            for (uint32_t i = 0; i < n; ++i) {
              const uint32_t pr = sel != nullptr ? sel[i] : i;
              if (pr == kNullRowIndex || col.IsNullPhysical(pr)) {
                SetBit(dw.null_bitmap, i);
                has_nulls = true;
                continue;
              }
              const auto [base, idx] = ResolveValueSlot(col, pr);
              const StringSlice& s = static_cast<const StringSlice*>(base)[idx];
              dst[i] = dw.StoreSlice(s.View());
            }
            break;
          }
          default:
            cv.AbortDirectWrite();
            return Status(StatusCode::kInvalidArgument);
        }
        cv.CommitDirectWrite(n, has_nulls);
        cols.push_back(std::move(cv));
        continue;
      }

      ColumnVector cv(col.logical_type, n);
      if (col.logical_type == ValueType::kInt64 && col.phys_type.is_unsigned) {
        cv.SetUnsigned(true);
      }
      for (uint32_t i = 0; i < n; ++i) {
        cv.Append(tile.ValueAt(c, i));
      }
      cols.push_back(std::move(cv));
    }

    if (schema != nullptr) {
      out->Reset(*schema, 0);
    } else {
      out->Reset();
    }
    out->AdoptColumns(std::move(cols), n, nullptr, populate_zone_maps);
    if (tile.HasPositions() && n > 0) {
      for (uint32_t i = 0; i < n; ++i) {
        out->SetPositionAt(i, tile.PositionAt(i));
      }
    }
    return Status::kSuccess;
  } catch (const std::bad_alloc&) {
    return Status(StatusCode::kMemoryLimitExceeded);
  }
}

uint64_t NextTileDictId() noexcept { return NextDictionaryId(); }

}  // namespace tinylamb
