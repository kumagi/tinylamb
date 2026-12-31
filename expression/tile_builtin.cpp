/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "expression/tile_builtin.hpp"

#include <algorithm>
#include <array>
#include <bit>
#include <cmath>
#include <cstdint>
#include <cstring>
#include <exception>
#include <limits>
#include <memory>
#include <new>
#include <numbers>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "common/constants.hpp"
#include "common/math_utils.hpp"
#include "common/status_or.hpp"
#include "common/string_util.hpp"
#include "common/value_type.hpp"
#include "expression/constant_value.hpp"
#include "expression/data_chunk.hpp"
#include "expression/evaluation_context.hpp"
#include "expression/expression.hpp"
#include "expression/function_call_expression.hpp"
#include "expression/function_registry.hpp"
#include "expression/interval_expression.hpp"
#include "expression/lamb_stage_arena.hpp"
#include "expression/partial_sum_avg_header.hpp"
#include "transaction/transaction.hpp"
#include "type/date.hpp"
#include "type/interval.hpp"
#include "type/numeric.hpp"
#include "type/row.hpp"
#include "type/schema.hpp"
#include "type/value.hpp"

namespace tinylamb {
namespace {

constexpr uint32_t kWordsShift = 6U;

[[nodiscard]] constexpr size_t BitmapWords(uint32_t count) noexcept {
  return (static_cast<size_t>(count) + 63U) >> kWordsShift;
}

[[nodiscard]] constexpr bool BitIsSet(const uint64_t* bitmap,
                                      uint32_t row) noexcept {
  return ((bitmap[row >> kWordsShift] >> (row & 63U)) & 1U) != 0U;
}

inline void SetBit(uint64_t* bitmap, uint32_t row) noexcept {
  bitmap[row >> kWordsShift] |= (uint64_t{1} << (row & 63U));
}

[[nodiscard]] std::string AsciiLowerCopy(std::string_view text) {
  std::string out(text);
  std::ranges::transform(out, out.begin(), [](char c) {
    return (c >= 'A' && c <= 'Z') ? static_cast<char>(c + ('a' - 'A')) : c;
  });
  return out;
}

[[nodiscard]] bool IsValidInputEncoding(const TileColView& col) noexcept {
  switch (col.encoding) {
    case TileColEncoding::kNull:
      return true;
    case TileColEncoding::kInt64:
      return col.type == ValueType::kInt64 || col.type == ValueType::kDate ||
             col.type == ValueType::kTime;
    case TileColEncoding::kDouble:
      return col.type == ValueType::kDouble;
    case TileColEncoding::kStringSlice:
      return col.type == ValueType::kVarChar || col.type == ValueType::kBytes;
    case TileColEncoding::kDecimal64:
    case TileColEncoding::kDecimal128:
      return col.type == ValueType::kNumeric &&
             col.decimal_scale <= Numeric128::kMaxNumericScale;
    case TileColEncoding::kNumeric128:
      return col.type == ValueType::kNumeric;
    case TileColEncoding::kTimestamp:
      return col.type == ValueType::kTimestamp ||
             col.type == ValueType::kDatetime;
    case TileColEncoding::kInterval:
      return col.type == ValueType::kInterval;
    case TileColEncoding::kValue:
      return true;
  }
  return false;
}

[[nodiscard]] bool IsValidOutputEncoding(const TileColOut& col,
                                         uint32_t count) noexcept {
  if (col.encoding == TileColEncoding::kNull) {
    return true;
  }
  if (count > 0 && (col.data == nullptr || col.null_bitmap == nullptr)) {
    return false;
  }
  TileColView as_view{.data = col.data,
                      .null_bitmap = col.null_bitmap,
                      .type = col.type,
                      .encoding = col.encoding,
                      .decimal_scale = col.decimal_scale,
                      .collation = col.collation,
                      .flags = col.flags};
  return IsValidInputEncoding(as_view);
}

// Reads lane `row` (or lane 0 when kTileColFlagConstant is set) without ever
// dereferencing `col.data` on NULL lanes or kNull columns.
[[nodiscard]] StatusOr<Value> ReadTileCell(const TileColView& col,
                                           uint32_t row) {
  if (col.encoding == TileColEncoding::kNull) {
    return Value{};
  }
  const uint32_t idx = (col.flags & kTileColFlagConstant) != 0U ? 0U : row;
  if (col.null_bitmap != nullptr && BitIsSet(col.null_bitmap, idx)) {
    return Value{};
  }
  if (col.data == nullptr) {
    return StatusError(StatusCode::kInvalidArgument,
                       "tile input column data is null on a non-NULL lane");
  }
  switch (col.encoding) {
    case TileColEncoding::kNull:
      return Value{};
    case TileColEncoding::kInt64: {
      const int64_t v = static_cast<const int64_t*>(col.data)[idx];
      if (col.type == ValueType::kDate) {
        return Value::DateFromDays(v);
      }
      if (col.type == ValueType::kTime) {
        if (!IsValidTimeNanos(v)) {
          return StatusError(StatusCode::kCorrupt,
                             "tile input TIME nanoseconds out of range");
        }
        return Value::TimeFromNanos(v);
      }
      Value val(v);
      if ((col.flags & kTileColFlagUnsigned) != 0U || col.collation == 3U) {
        val.SetUnsigned();
      } else if ((col.flags & kTileColFlagBoolTag) != 0U ||
                 col.collation == 4U) {
        val.SetCollation(4U);
      }
      return val;
    }
    case TileColEncoding::kDouble:
      return Value(static_cast<const double*>(col.data)[idx]);
    case TileColEncoding::kStringSlice: {
      const StringSlice& slice = static_cast<const StringSlice*>(col.data)[idx];
      const std::string_view sv = slice.View();
      if (col.type == ValueType::kBytes) {
        return Value::Bytes(sv);
      }
      Value val{std::string(sv)};
      if ((col.flags & kTileColFlagJson) != 0U || col.collation == 5U) {
        val.SetJson();
      } else if (col.collation != 0U) {
        val.SetCollation(col.collation);
      }
      return val;
    }
    case TileColEncoding::kDecimal64: {
      const int64_t raw = static_cast<const int64_t*>(col.data)[idx];
      if (!IsValidDecimal64Unscaled(raw)) {
        return StatusError(StatusCode::kCorrupt,
                           "tile input Decimal64 unscaled value out of range");
      }
      return Value::Numeric(Decimal64ToNumeric(raw, col.decimal_scale));
    }
    case TileColEncoding::kDecimal128: {
      const Decimal128Bits bits =
          static_cast<const Decimal128Bits*>(col.data)[idx];
      if (!IsValidDecimal128Bits(bits)) {
        return StatusError(StatusCode::kCorrupt,
                           "tile input Decimal128 unscaled value out of range");
      }
      return Value::Numeric(bits.ToNumeric(col.decimal_scale));
    }
    case TileColEncoding::kNumeric128:
      return Value::Numeric(static_cast<const Numeric128*>(col.data)[idx]);
    case TileColEncoding::kTimestamp: {
      const TimestampValue ts =
          static_cast<const TimestampValue*>(col.data)[idx];
      if (!ts.IsValid()) {
        return StatusError(StatusCode::kCorrupt,
                           "tile input timestamp value is invalid");
      }
      return col.type == ValueType::kDatetime ? Value::Datetime(ts)
                                              : Value::Timestamp(ts);
    }
    case TileColEncoding::kInterval:
      return Value::Interval(static_cast<const IntervalValue*>(col.data)[idx]);
    case TileColEncoding::kValue:
      return static_cast<const Value*>(col.data)[idx];
  }
  return StatusError(StatusCode::kInvalidArgument,
                     "unknown tile input encoding");
}

void ScrubOutLane(TileColOut& out, uint32_t row) noexcept {
  switch (out.encoding) {
    case TileColEncoding::kNull:
      return;
    case TileColEncoding::kInt64:
    case TileColEncoding::kDecimal64:
      static_cast<int64_t*>(out.data)[row] = 0;
      return;
    case TileColEncoding::kDouble:
      static_cast<double*>(out.data)[row] = 0.0;
      return;
    case TileColEncoding::kStringSlice:
      static_cast<StringSlice*>(out.data)[row] = StringSlice{};
      return;
    case TileColEncoding::kDecimal128:
      static_cast<Decimal128Bits*>(out.data)[row] = Decimal128Bits{};
      return;
    case TileColEncoding::kNumeric128:
      static_cast<Numeric128*>(out.data)[row] = Numeric128{};
      return;
    case TileColEncoding::kTimestamp:
      static_cast<TimestampValue*>(out.data)[row] = TimestampValue{};
      return;
    case TileColEncoding::kInterval:
      static_cast<IntervalValue*>(out.data)[row] = IntervalValue{};
      return;
    case TileColEncoding::kValue:
      static_cast<Value*>(out.data)[row] = Value{};
      return;
  }
}

void WriteNullLane(TileColOut& out, uint32_t row) noexcept {
  ScrubOutLane(out, row);
  if (out.null_bitmap != nullptr) {
    SetBit(out.null_bitmap, row);
  }
}

[[nodiscard]] Status WriteTileCell(TileColOut& out, uint32_t row, Value val,
                                   LambStageArena* arena) {
  if (val.IsNull()) {
    WriteNullLane(out, row);
    return Status::kSuccess;
  }
  switch (out.encoding) {
    case TileColEncoding::kNull:
      return StatusError(
          StatusCode::kInvalidArgument,
          "non-NULL builtin result cannot be written to a kNull tile output");
    case TileColEncoding::kInt64: {
      auto* dst = static_cast<int64_t*>(out.data);
      if (out.type == ValueType::kDate) {
        if (val.type != ValueType::kDate) {
          return StatusError(StatusCode::kInvalidArgument,
                             "tile output expected DATE result");
        }
        dst[row] = val.AsDateDays();
        return Status::kSuccess;
      }
      if (out.type == ValueType::kTime) {
        if (val.type != ValueType::kTime) {
          return StatusError(StatusCode::kInvalidArgument,
                             "tile output expected TIME result");
        }
        dst[row] = val.AsTimeNanos();
        return Status::kSuccess;
      }
      const bool expect_unsigned =
          (out.flags & kTileColFlagUnsigned) != 0U || out.collation == 3U;
      const bool expect_bool_tag =
          (out.flags & kTileColFlagBoolTag) != 0U || out.collation == 4U;
      if (val.type != ValueType::kInt64 ||
          val.IsUnsigned() != expect_unsigned ||
          (val.Collation() == 4U) != expect_bool_tag) {
        return StatusError(StatusCode::kInvalidArgument,
                           "tile output INT64/UINT64/BOOL tag mismatch");
      }
      dst[row] = val.value.int_value;
      return Status::kSuccess;
    }
    case TileColEncoding::kDouble:
      if (val.type != ValueType::kDouble) {
        return StatusError(StatusCode::kInvalidArgument,
                           "tile output expected DOUBLE result");
      }
      static_cast<double*>(out.data)[row] = val.value.double_value;
      return Status::kSuccess;
    case TileColEncoding::kStringSlice: {
      if (out.type == ValueType::kBytes) {
        if (val.type != ValueType::kBytes) {
          return StatusError(StatusCode::kInvalidArgument,
                             "tile output expected BYTES result");
        }
      } else {
        const bool expect_json =
            (out.flags & kTileColFlagJson) != 0U || out.collation == 5U;
        if (val.type != ValueType::kVarChar || val.IsJson() != expect_json ||
            (!expect_json && val.Collation() != out.collation)) {
          return StatusError(
              StatusCode::kInvalidArgument,
              "tile output expected matching STRING/JSON/collation result");
        }
      }
      const std::string_view sv(val.value.varchar_value);
      auto* dst = static_cast<StringSlice*>(out.data);
      if (sv.size() <= StringSlice::kInlineLimit) {
        dst[row] = StringSlice::MakeInline(sv);
        return Status::kSuccess;
      }
      if (arena == nullptr) {
        return StatusError(
            StatusCode::kInvalidArgument,
            "non-inline string tile output requires a LambStageArena");
      }
      const StringSlice* stored = arena->Concat(sv, {});
      if (stored == nullptr) {
        const Status st = arena->GetStatus();
        return st.ok() ? Status(StatusCode::kMemoryLimitExceeded) : st;
      }
      dst[row] = *stored;
      return Status::kSuccess;
    }
    case TileColEncoding::kDecimal64: {
      if (val.type != ValueType::kNumeric) {
        return StatusError(StatusCode::kInvalidArgument,
                           "tile output expected NUMERIC result");
      }
      const Numeric128 num = val.AsNumeric();
      int64_t unscaled = 0;
      if (num.Scale() != out.decimal_scale || !FitsDecimal64(num, &unscaled)) {
        return StatusError(
            StatusCode::kInvalidArgument,
            "tile output NUMERIC result does not fit target Decimal64 scale");
      }
      static_cast<int64_t*>(out.data)[row] = unscaled;
      return Status::kSuccess;
    }
    case TileColEncoding::kDecimal128: {
      if (val.type != ValueType::kNumeric) {
        return StatusError(StatusCode::kInvalidArgument,
                           "tile output expected NUMERIC result");
      }
      const Numeric128 num = val.AsNumeric();
      const Decimal128Bits bits = Decimal128Bits::FromNumeric(num);
      if (num.Scale() != out.decimal_scale || !IsValidDecimal128Bits(bits)) {
        return StatusError(
            StatusCode::kInvalidArgument,
            "tile output NUMERIC result does not fit target Decimal128 scale");
      }
      static_cast<Decimal128Bits*>(out.data)[row] = bits;
      return Status::kSuccess;
    }
    case TileColEncoding::kNumeric128:
      if (val.type != ValueType::kNumeric) {
        return StatusError(StatusCode::kInvalidArgument,
                           "tile output expected NUMERIC result");
      }
      static_cast<Numeric128*>(out.data)[row] = val.AsNumeric();
      return Status::kSuccess;
    case TileColEncoding::kTimestamp: {
      if (out.type == ValueType::kDatetime) {
        if (val.type != ValueType::kDatetime) {
          return StatusError(StatusCode::kInvalidArgument,
                             "tile output expected DATETIME result");
        }
        static_cast<TimestampValue*>(out.data)[row] = val.AsDatetime();
        return Status::kSuccess;
      }
      if (val.type != ValueType::kTimestamp) {
        return StatusError(StatusCode::kInvalidArgument,
                           "tile output expected TIMESTAMP result");
      }
      static_cast<TimestampValue*>(out.data)[row] = val.AsTimestamp();
      return Status::kSuccess;
    }
    case TileColEncoding::kInterval:
      if (val.type != ValueType::kInterval) {
        return StatusError(StatusCode::kInvalidArgument,
                           "tile output expected INTERVAL result");
      }
      static_cast<IntervalValue*>(out.data)[row] = val.AsInterval();
      return Status::kSuccess;
    case TileColEncoding::kValue:
      static_cast<Value*>(out.data)[row] = std::move(val);
      return Status::kSuccess;
  }
  return StatusError(StatusCode::kInvalidArgument,
                     "unknown tile output encoding");
}

uint32_t FailFatal(const Status& status, LambStageArena* arena,
                   Status* first_error) noexcept {
  const StatusCode code =
      status.ok() ? StatusCode::kRuntimeError : status.GetCode();
  if (arena != nullptr && IsFatalTileStatus(code)) {
    arena->RecordFailure(code);
  }
  if (first_error != nullptr) {
    try {
      *first_error = status;
    } catch (...) {
      *first_error = Status(code);
    }
  }
  return StatusCodeToTileResult(code);
}

void RecordRowError(uint32_t row, const Status& status, TileColOut& out,
                    uint64_t* err_mask, Status* first_error,
                    bool* recorded_first_error) noexcept {
  WriteNullLane(out, row);
  SetBit(err_mask, row);
  if (first_error != nullptr && !*recorded_first_error) {
    *recorded_first_error = true;
    try {
      *first_error = status;
    } catch (...) {
      *first_error = Status(status.GetCode());
    }
  }
}

[[nodiscard]] bool IsTemporalBucket(ScalarFunctionId id) noexcept {
  return id == ScalarFunctionId::kDateBucket ||
         id == ScalarFunctionId::kDatetimeBucket ||
         id == ScalarFunctionId::kTimestampBucket;
}

class MutableConstantValue final : public ConstantValue {
 public:
  MutableConstantValue() : ConstantValue(Value{}) {}
  void Set(Value v) { ResetValue(std::move(v)); }
};

[[nodiscard]] constexpr bool IsPlainInt64(const TileColView& col) noexcept {
  return col.encoding == TileColEncoding::kInt64 &&
         col.type == ValueType::kInt64 &&
         (col.flags & (kTileColFlagUnsigned | kTileColFlagBoolTag)) == 0U &&
         col.collation == 0U;
}

[[nodiscard]] constexpr bool IsUnsignedInt64(const TileColView& col) noexcept {
  return col.encoding == TileColEncoding::kInt64 &&
         col.type == ValueType::kInt64 &&
         ((col.flags & kTileColFlagUnsigned) != 0U || col.collation == 3U) &&
         (col.flags & kTileColFlagBoolTag) == 0U && col.collation != 4U;
}

[[nodiscard]] constexpr bool IsPlainDate(const TileColView& col) noexcept {
  return col.encoding == TileColEncoding::kInt64 &&
         col.type == ValueType::kDate;
}

[[nodiscard]] constexpr bool IsPlainDouble(const TileColView& col) noexcept {
  return col.encoding == TileColEncoding::kDouble &&
         col.type == ValueType::kDouble;
}

[[nodiscard]] constexpr bool IsPlainInt64Out(const TileColOut& out) noexcept {
  return out.encoding == TileColEncoding::kInt64 &&
         out.type == ValueType::kInt64 &&
         (out.flags & (kTileColFlagUnsigned | kTileColFlagBoolTag)) == 0U &&
         out.collation == 0U;
}

[[nodiscard]] constexpr bool IsUnsignedInt64Out(
    const TileColOut& out) noexcept {
  return out.encoding == TileColEncoding::kInt64 &&
         out.type == ValueType::kInt64 &&
         ((out.flags & kTileColFlagUnsigned) != 0U || out.collation == 3U) &&
         (out.flags & kTileColFlagBoolTag) == 0U && out.collation != 4U;
}

[[nodiscard]] constexpr bool IsPlainDateOut(const TileColOut& out) noexcept {
  return out.encoding == TileColEncoding::kInt64 &&
         out.type == ValueType::kDate;
}

[[nodiscard]] constexpr bool IsPlainDoubleOut(const TileColOut& out) noexcept {
  return out.encoding == TileColEncoding::kDouble &&
         out.type == ValueType::kDouble;
}

[[nodiscard]] constexpr bool IsPlainStringOut(const TileColOut& out) noexcept {
  return out.encoding == TileColEncoding::kStringSlice &&
         out.type == ValueType::kVarChar &&
         (out.flags & kTileColFlagJson) == 0U && out.collation == 0U;
}

[[nodiscard]] constexpr bool IsPlainBytesOut(const TileColOut& out) noexcept {
  return out.encoding == TileColEncoding::kStringSlice &&
         out.type == ValueType::kBytes;
}

[[nodiscard]] constexpr bool OutputMatchesTextKind(const TileColOut& out,
                                                   bool is_bytes) noexcept {
  return is_bytes ? IsPlainBytesOut(out) : IsPlainStringOut(out);
}

[[nodiscard]] inline bool IsPureAscii(std::string_view sv) noexcept {
  const char* p = sv.data();
  size_t n = sv.size();
  while (n >= 8U) {
    uint64_t w = 0;
    std::memcpy(&w, p, sizeof(w));
    if ((w & 0x8080808080808080ULL) != 0ULL) return false;
    p += 8U;
    n -= 8U;
  }
  while (n-- > 0U) {
    if ((static_cast<unsigned char>(*p++) & 0x80U) != 0U) return false;
  }
  return true;
}

[[nodiscard]] inline uint64_t InputNullWord(const TileColView& col, size_t w,
                                            uint64_t active_word) noexcept {
  if (col.encoding == TileColEncoding::kNull) return active_word;
  if ((col.flags & kTileColFlagConstant) != 0U) {
    return (col.null_bitmap != nullptr && BitIsSet(col.null_bitmap, 0U))
               ? active_word
               : 0ULL;
  }
  return col.null_bitmap != nullptr ? (col.null_bitmap[w] & active_word) : 0ULL;
}

inline void ScrubMaskedLanes(TileColOut& out, uint32_t base,
                             uint64_t mask) noexcept {
  if (mask == 0ULL) return;
  if (out.null_bitmap != nullptr) {
    out.null_bitmap[base >> kWordsShift] |= mask;
  }
  while (mask != 0ULL) {
    const uint32_t bit = static_cast<uint32_t>(std::countr_zero(mask));
    ScrubOutLane(out, base + bit);
    mask &= mask - 1ULL;
  }
}

[[nodiscard]] Status StoreStringSliceOut(TileColOut& out, uint32_t row,
                                         std::string_view sv,
                                         LambStageArena* arena) {
  auto* dst = static_cast<StringSlice*>(out.data);
  if (sv.size() <= StringSlice::kInlineLimit) {
    dst[row] = StringSlice::MakeInline(sv);
    return Status::kSuccess;
  }
  if (arena == nullptr) {
    return StatusError(
        StatusCode::kInvalidArgument,
        "non-inline string tile output requires a LambStageArena");
  }
  const StringSlice* stored = arena->Concat(sv, {});
  if (stored == nullptr) {
    const Status st = arena->GetStatus();
    return st.ok() ? Status(StatusCode::kMemoryLimitExceeded) : st;
  }
  dst[row] = *stored;
  return Status::kSuccess;
}

template <typename InT, typename OutT, typename Fn>
uint32_t RunUnaryInfallible(const TileColView& col0,
                            const uint64_t* active_mask, uint32_t count,
                            TileColOut& out, LambStageArena* arena,
                            Status* first_error, Fn&& fn) {
  const bool c0_const = (col0.flags & kTileColFlagConstant) != 0U;
  const auto* src0 = static_cast<const InT*>(col0.data);
  auto* dst = static_cast<OutT*>(out.data);
  const size_t words = BitmapWords(count);

  for (size_t w = 0; w < words; ++w) {
    const uint32_t base = static_cast<uint32_t>(w << kWordsShift);
    const uint32_t len = std::min<uint32_t>(64U, count - base);
    const uint64_t word_mask =
        len == 64U ? ~uint64_t{0} : ((uint64_t{1} << len) - 1U);
    const uint64_t active_word =
        active_mask != nullptr ? (active_mask[w] & word_mask) : word_mask;

    ScrubMaskedLanes(out, base, (~active_word) & word_mask);
    if (active_word == 0ULL) continue;

    if (const Status timeout = Transaction::CheckThreadStatementTimeout();
        !timeout.ok()) {
      return FailFatal(timeout, arena, first_error);
    }

    const uint64_t null0 = InputNullWord(col0, w, active_word);
    ScrubMaskedLanes(out, base, null0);
    const uint64_t live = active_word & ~null0;
    if (live == 0ULL) continue;
    if (src0 == nullptr) {
      return FailFatal(
          StatusError(StatusCode::kInvalidArgument,
                      "tile input column data is null on a non-NULL lane"),
          arena, first_error);
    }

    if (live == ~uint64_t{0} && !c0_const) {
      for (uint32_t i = 0; i < 64U; ++i) {
        dst[base + i] = fn(src0[base + i]);
      }
    } else if (c0_const) {
      const OutT val = fn(src0[0]);
      uint64_t pending = live;
      while (pending != 0ULL) {
        const uint32_t bit = static_cast<uint32_t>(std::countr_zero(pending));
        dst[base + bit] = val;
        pending &= pending - 1ULL;
      }
    } else {
      uint64_t pending = live;
      while (pending != 0ULL) {
        const uint32_t bit = static_cast<uint32_t>(std::countr_zero(pending));
        const uint32_t row = base + bit;
        dst[row] = fn(src0[row]);
        pending &= pending - 1ULL;
      }
    }
  }
  return kTileBuiltinOk;
}

template <typename InT, typename OutT, typename Fn>
uint32_t RunUnaryFallible(const TileColView& col0, const uint64_t* active_mask,
                          uint32_t count, TileColOut& out,
                          LambStageArena* arena, Status* first_error, Fn&& fn) {
  const bool c0_const = (col0.flags & kTileColFlagConstant) != 0U;
  const auto* src0 = static_cast<const InT*>(col0.data);
  auto* dst = static_cast<OutT*>(out.data);
  const size_t words = BitmapWords(count);
  bool recorded_first_error = false;

  for (size_t w = 0; w < words; ++w) {
    const uint32_t base = static_cast<uint32_t>(w << kWordsShift);
    const uint32_t len = std::min<uint32_t>(64U, count - base);
    const uint64_t word_mask =
        len == 64U ? ~uint64_t{0} : ((uint64_t{1} << len) - 1U);
    const uint64_t active_word =
        active_mask != nullptr ? (active_mask[w] & word_mask) : word_mask;

    ScrubMaskedLanes(out, base, (~active_word) & word_mask);
    if (active_word == 0ULL) continue;

    if (const Status timeout = Transaction::CheckThreadStatementTimeout();
        !timeout.ok()) {
      return FailFatal(timeout, arena, first_error);
    }

    const uint64_t null0 = InputNullWord(col0, w, active_word);
    ScrubMaskedLanes(out, base, null0);
    uint64_t pending = active_word & ~null0;
    if (pending == 0ULL) continue;
    if (src0 == nullptr) {
      return FailFatal(
          StatusError(StatusCode::kInvalidArgument,
                      "tile input column data is null on a non-NULL lane"),
          arena, first_error);
    }

    while (pending != 0ULL) {
      const uint32_t bit = static_cast<uint32_t>(std::countr_zero(pending));
      const uint32_t row = base + bit;
      pending &= pending - 1ULL;
      const uint32_t rc =
          fn(row, src0[c0_const ? 0U : row], dst, recorded_first_error);
      if (rc != kTileBuiltinOk) return rc;
    }
  }
  return kTileBuiltinOk;
}

template <typename In0, typename In1, typename OutT, typename Fn>
uint32_t RunBinaryInfallible(const TileColView& col0, const TileColView& col1,
                             const uint64_t* active_mask, uint32_t count,
                             TileColOut& out, LambStageArena* arena,
                             Status* first_error, Fn&& fn) {
  const bool c0_const = (col0.flags & kTileColFlagConstant) != 0U;
  const bool c1_const = (col1.flags & kTileColFlagConstant) != 0U;
  const auto* src0 = static_cast<const In0*>(col0.data);
  const auto* src1 = static_cast<const In1*>(col1.data);
  auto* dst = static_cast<OutT*>(out.data);
  const size_t words = BitmapWords(count);

  for (size_t w = 0; w < words; ++w) {
    const uint32_t base = static_cast<uint32_t>(w << kWordsShift);
    const uint32_t len = std::min<uint32_t>(64U, count - base);
    const uint64_t word_mask =
        len == 64U ? ~uint64_t{0} : ((uint64_t{1} << len) - 1U);
    const uint64_t active_word =
        active_mask != nullptr ? (active_mask[w] & word_mask) : word_mask;

    ScrubMaskedLanes(out, base, (~active_word) & word_mask);
    if (active_word == 0ULL) continue;

    if (const Status timeout = Transaction::CheckThreadStatementTimeout();
        !timeout.ok()) {
      return FailFatal(timeout, arena, first_error);
    }

    const uint64_t null0 = InputNullWord(col0, w, active_word);
    const uint64_t null1 = InputNullWord(col1, w, active_word);
    if (((active_word & ~null0) != 0ULL && src0 == nullptr) ||
        ((active_word & ~null1) != 0ULL && src1 == nullptr)) {
      return FailFatal(
          StatusError(StatusCode::kInvalidArgument,
                      "tile input column data is null on a non-NULL lane"),
          arena, first_error);
    }
    const uint64_t null_any = null0 | null1;
    ScrubMaskedLanes(out, base, null_any);
    const uint64_t live = active_word & ~null_any;
    if (live == 0ULL) continue;

    if (live == ~uint64_t{0} && !c0_const && !c1_const) {
      for (uint32_t i = 0; i < 64U; ++i) {
        dst[base + i] = fn(src0[base + i], src1[base + i]);
      }
    } else if (live == ~uint64_t{0} && !c0_const && c1_const) {
      const In1& v1 = src1[0];
      for (uint32_t i = 0; i < 64U; ++i) {
        dst[base + i] = fn(src0[base + i], v1);
      }
    } else {
      uint64_t pending = live;
      while (pending != 0ULL) {
        const uint32_t bit = static_cast<uint32_t>(std::countr_zero(pending));
        const uint32_t row = base + bit;
        dst[row] = fn(src0[c0_const ? 0U : row], src1[c1_const ? 0U : row]);
        pending &= pending - 1ULL;
      }
    }
  }
  return kTileBuiltinOk;
}

template <typename In0, typename In1, typename OutT, typename Fn>
uint32_t RunBinaryFallible(const TileColView& col0, const TileColView& col1,
                           const uint64_t* active_mask, uint32_t count,
                           TileColOut& out, LambStageArena* arena,
                           Status* first_error, Fn&& fn) {
  const bool c0_const = (col0.flags & kTileColFlagConstant) != 0U;
  const bool c1_const = (col1.flags & kTileColFlagConstant) != 0U;
  const auto* src0 = static_cast<const In0*>(col0.data);
  const auto* src1 = static_cast<const In1*>(col1.data);
  auto* dst = static_cast<OutT*>(out.data);
  const size_t words = BitmapWords(count);
  bool recorded_first_error = false;

  for (size_t w = 0; w < words; ++w) {
    const uint32_t base = static_cast<uint32_t>(w << kWordsShift);
    const uint32_t len = std::min<uint32_t>(64U, count - base);
    const uint64_t word_mask =
        len == 64U ? ~uint64_t{0} : ((uint64_t{1} << len) - 1U);
    const uint64_t active_word =
        active_mask != nullptr ? (active_mask[w] & word_mask) : word_mask;

    ScrubMaskedLanes(out, base, (~active_word) & word_mask);
    if (active_word == 0ULL) continue;

    if (const Status timeout = Transaction::CheckThreadStatementTimeout();
        !timeout.ok()) {
      return FailFatal(timeout, arena, first_error);
    }

    const uint64_t null0 = InputNullWord(col0, w, active_word);
    const uint64_t null1 = InputNullWord(col1, w, active_word);
    if (((active_word & ~null0) != 0ULL && src0 == nullptr) ||
        ((active_word & ~null1) != 0ULL && src1 == nullptr)) {
      return FailFatal(
          StatusError(StatusCode::kInvalidArgument,
                      "tile input column data is null on a non-NULL lane"),
          arena, first_error);
    }
    const uint64_t null_any = null0 | null1;
    ScrubMaskedLanes(out, base, null_any);
    uint64_t pending = active_word & ~null_any;
    if (pending == 0ULL) continue;

    while (pending != 0ULL) {
      const uint32_t bit = static_cast<uint32_t>(std::countr_zero(pending));
      const uint32_t row = base + bit;
      pending &= pending - 1ULL;
      const uint32_t rc =
          fn(row, src0[c0_const ? 0U : row], src1[c1_const ? 0U : row], dst,
             recorded_first_error);
      if (rc != kTileBuiltinOk) return rc;
    }
  }
  return kTileBuiltinOk;
}

template <typename In0, typename In1, typename In2, typename OutT, typename Fn>
uint32_t RunTernaryFallible(const TileColView& col0, const TileColView& col1,
                            const TileColView& col2,
                            const uint64_t* active_mask, uint32_t count,
                            TileColOut& out, LambStageArena* arena,
                            Status* first_error, Fn&& fn) {
  const bool c0_const = (col0.flags & kTileColFlagConstant) != 0U;
  const bool c1_const = (col1.flags & kTileColFlagConstant) != 0U;
  const bool c2_const = (col2.flags & kTileColFlagConstant) != 0U;
  const auto* src0 = static_cast<const In0*>(col0.data);
  const auto* src1 = static_cast<const In1*>(col1.data);
  const auto* src2 = static_cast<const In2*>(col2.data);
  auto* dst = static_cast<OutT*>(out.data);
  const size_t words = BitmapWords(count);
  bool recorded_first_error = false;

  for (size_t w = 0; w < words; ++w) {
    const uint32_t base = static_cast<uint32_t>(w << kWordsShift);
    const uint32_t len = std::min<uint32_t>(64U, count - base);
    const uint64_t word_mask =
        len == 64U ? ~uint64_t{0} : ((uint64_t{1} << len) - 1U);
    const uint64_t active_word =
        active_mask != nullptr ? (active_mask[w] & word_mask) : word_mask;

    ScrubMaskedLanes(out, base, (~active_word) & word_mask);
    if (active_word == 0ULL) continue;

    if (const Status timeout = Transaction::CheckThreadStatementTimeout();
        !timeout.ok()) {
      return FailFatal(timeout, arena, first_error);
    }

    const uint64_t null0 = InputNullWord(col0, w, active_word);
    const uint64_t null1 = InputNullWord(col1, w, active_word);
    const uint64_t null2 = InputNullWord(col2, w, active_word);
    if (((active_word & ~null0) != 0ULL && src0 == nullptr) ||
        ((active_word & ~null1) != 0ULL && src1 == nullptr) ||
        ((active_word & ~null2) != 0ULL && src2 == nullptr)) {
      return FailFatal(
          StatusError(StatusCode::kInvalidArgument,
                      "tile input column data is null on a non-NULL lane"),
          arena, first_error);
    }
    const uint64_t null_any = null0 | null1 | null2;
    ScrubMaskedLanes(out, base, null_any);
    uint64_t pending = active_word & ~null_any;
    if (pending == 0ULL) continue;

    while (pending != 0ULL) {
      const uint32_t bit = static_cast<uint32_t>(std::countr_zero(pending));
      const uint32_t row = base + bit;
      pending &= pending - 1ULL;
      const uint32_t rc =
          fn(row, src0[c0_const ? 0U : row], src1[c1_const ? 0U : row],
             src2[c2_const ? 0U : row], dst, recorded_first_error);
      if (rc != kTileBuiltinOk) return rc;
    }
  }
  return kTileBuiltinOk;
}

uint32_t RunConcatStringTile(const TileColView* args, uint32_t arity,
                             const uint64_t* active_mask, uint32_t count,
                             TileColOut& out, LambStageArena* arena,
                             Status* first_error) {
  auto* dst = static_cast<StringSlice*>(out.data);
  const size_t words = BitmapWords(count);
  std::array<std::string_view, 16> stack_parts{};
  std::vector<std::string_view> heap_parts;
  std::string_view* parts = stack_parts.data();
  if (arity > stack_parts.size()) {
    heap_parts.resize(arity);
    parts = heap_parts.data();
  }

  for (size_t w = 0; w < words; ++w) {
    const uint32_t base = static_cast<uint32_t>(w << kWordsShift);
    const uint32_t len = std::min<uint32_t>(64U, count - base);
    const uint64_t word_mask =
        len == 64U ? ~uint64_t{0} : ((uint64_t{1} << len) - 1U);
    const uint64_t active_word =
        active_mask != nullptr ? (active_mask[w] & word_mask) : word_mask;

    ScrubMaskedLanes(out, base, (~active_word) & word_mask);
    if (active_word == 0ULL) continue;

    if (const Status timeout = Transaction::CheckThreadStatementTimeout();
        !timeout.ok()) {
      return FailFatal(timeout, arena, first_error);
    }

    uint64_t null_any = 0ULL;
    for (uint32_t a = 0; a < arity; ++a) {
      const uint64_t na = InputNullWord(args[a], w, active_word);
      if ((active_word & ~na) != 0ULL && args[a].data == nullptr) {
        return FailFatal(
            StatusError(StatusCode::kInvalidArgument,
                        "tile input column data is null on a non-NULL lane"),
            arena, first_error);
      }
      null_any |= na;
    }
    ScrubMaskedLanes(out, base, null_any);
    uint64_t pending = active_word & ~null_any;
    while (pending != 0ULL) {
      const uint32_t bit = static_cast<uint32_t>(std::countr_zero(pending));
      const uint32_t row = base + bit;
      pending &= pending - 1ULL;

      size_t total = 0;
      for (uint32_t a = 0; a < arity; ++a) {
        const uint32_t idx =
            (args[a].flags & kTileColFlagConstant) != 0U ? 0U : row;
        const std::string_view sv =
            static_cast<const StringSlice*>(args[a].data)[idx].View();
        if (sv.size() > UINT32_MAX || total > UINT32_MAX - sv.size()) {
          WriteNullLane(out, row);
          return FailFatal(
              StatusError(StatusCode::kTooBigData, "CONCAT result too large"),
              arena, first_error);
        }
        parts[a] = sv;
        total += sv.size();
      }
      if (total <= StringSlice::kInlineLimit) {
        char buf[StringSlice::kInlineLimit];
        size_t off = 0;
        for (uint32_t a = 0; a < arity; ++a) {
          if (!parts[a].empty()) {
            std::memcpy(buf + off, parts[a].data(), parts[a].size());
            off += parts[a].size();
          }
        }
        dst[row] = StringSlice::MakeInline({buf, total});
        continue;
      }
      if (arena == nullptr) {
        WriteNullLane(out, row);
        return FailFatal(
            StatusError(
                StatusCode::kInvalidArgument,
                "non-inline string tile output requires a LambStageArena"),
            arena, first_error);
      }
      const StringSlice* stored =
          arena->ConcatMany(std::span<const std::string_view>(parts, arity));
      if (stored == nullptr) {
        WriteNullLane(out, row);
        const Status st = arena->GetStatus();
        return FailFatal(
            st.ok() ? Status(StatusCode::kMemoryLimitExceeded) : st, arena,
            first_error);
      }
      dst[row] = *stored;
    }
  }
  return kTileBuiltinOk;
}

uint32_t TryExecuteTypedBuiltinTile(ScalarFunctionId id,
                                    const TileColView* args, uint32_t arity,
                                    const uint64_t* active_mask, uint32_t count,
                                    TileColOut& out, uint64_t* err_mask,
                                    LambStageArena* arena, Status* first_error,
                                    bool* handled) {
  using enum ScalarFunctionId;
  *handled = false;

  auto handle_slice_view_result = [&](uint32_t row,
                                      StatusOr<std::string_view> part,
                                      bool& recorded_first_error) -> uint32_t {
    if (!part.HasValue()) {
      const Status& st = part.GetStatus();
      if (IsFatalTileStatus(st.GetCode()) || MustAbortEvaluation(st)) {
        WriteNullLane(out, row);
        return FailFatal(st, arena, first_error);
      }
      RecordRowError(row, st, out, err_mask, first_error,
                     &recorded_first_error);
      return kTileBuiltinOk;
    }
    const Status write_st = StoreStringSliceOut(out, row, part.Value(), arena);
    if (!write_st.ok()) {
      WriteNullLane(out, row);
      return FailFatal(write_st, arena, first_error);
    }
    return kTileBuiltinOk;
  };

  // --- Unary typed kernels ---
  if (arity == 1U) {
    const TileColView& a0 = args[0];

    if (IsPlainInt64(a0) && IsPlainInt64Out(out)) {
      switch (id) {
        case kAbs:
          *handled = true;
          return RunUnaryFallible<int64_t, int64_t>(
              a0, active_mask, count, out, arena, first_error,
              [&](uint32_t row, int64_t v, int64_t* dst,
                  bool& recorded) -> uint32_t {
                if (v == std::numeric_limits<int64_t>::min()) {
                  RecordRowError(row,
                                 StatusError(StatusCode::kIsInfinity,
                                             "integer overflow in ABS"),
                                 out, err_mask, first_error, &recorded);
                  return kTileBuiltinOk;
                }
                dst[row] = v < 0 ? -v : v;
                return kTileBuiltinOk;
              });
        case kSign:
          *handled = true;
          return RunUnaryInfallible<int64_t, int64_t>(
              a0, active_mask, count, out, arena, first_error,
              [](int64_t v) noexcept {
                return static_cast<int64_t>((v > 0 ? 1 : 0) - (v < 0 ? 1 : 0));
              });
        case kBitCount:
          *handled = true;
          return RunUnaryInfallible<int64_t, int64_t>(
              a0, active_mask, count, out, arena, first_error,
              [](int64_t v) noexcept {
                return static_cast<int64_t>(
                    std::popcount(static_cast<uint64_t>(v)));
              });
        case kCeil:
        case kCeiling:
        case kFloor:
        case kRound:
        case kTrunc:
        case kTruncate:
          *handled = true;
          return RunUnaryInfallible<int64_t, int64_t>(
              a0, active_mask, count, out, arena, first_error,
              [](int64_t v) noexcept { return v; });
        case kSafeNegate:
          *handled = true;
          return RunUnaryFallible<int64_t, int64_t>(
              a0, active_mask, count, out, arena, first_error,
              [&](uint32_t row, int64_t v, int64_t* dst,
                  bool& /*recorded*/) -> uint32_t {
                if (v == std::numeric_limits<int64_t>::min()) {
                  WriteNullLane(out, row);
                } else {
                  dst[row] = -v;
                }
                return kTileBuiltinOk;
              });
        default:
          break;
      }
    }

    if (IsUnsignedInt64(a0)) {
      if (id == kAbs && IsUnsignedInt64Out(out)) {
        *handled = true;
        return RunUnaryInfallible<int64_t, int64_t>(
            a0, active_mask, count, out, arena, first_error,
            [](int64_t v) noexcept { return v; });
      }
      if (id == kSign && IsPlainInt64Out(out)) {
        *handled = true;
        return RunUnaryInfallible<int64_t, int64_t>(
            a0, active_mask, count, out, arena, first_error,
            [](int64_t v) noexcept { return int64_t{v != 0 ? 1 : 0}; });
      }
      if (id == kBitCount && IsPlainInt64Out(out)) {
        *handled = true;
        return RunUnaryInfallible<int64_t, int64_t>(
            a0, active_mask, count, out, arena, first_error,
            [](int64_t v) noexcept {
              return static_cast<int64_t>(
                  std::popcount(static_cast<uint64_t>(v)));
            });
      }
      if (id == kSafeNegate && IsUnsignedInt64Out(out)) {
        *handled = true;
        return RunUnaryFallible<int64_t, int64_t>(
            a0, active_mask, count, out, arena, first_error,
            [&](uint32_t row, int64_t v, int64_t* dst,
                bool& /*recorded*/) -> uint32_t {
              if (v != 0) {
                WriteNullLane(out, row);
              } else {
                dst[row] = 0;
              }
              return kTileBuiltinOk;
            });
      }
    }

    if (a0.encoding == TileColEncoding::kDecimal64 &&
        out.encoding == TileColEncoding::kDecimal64 &&
        a0.decimal_scale == out.decimal_scale &&
        (id == kAbs || id == kSafeNegate)) {
      *handled = true;
      const bool is_abs = id == kAbs;
      return RunUnaryFallible<int64_t, int64_t>(
          a0, active_mask, count, out, arena, first_error,
          [&](uint32_t row, int64_t v, int64_t* dst,
              bool& /*recorded*/) -> uint32_t {
            if (!IsValidDecimal64Unscaled(v)) {
              WriteNullLane(out, row);
              return FailFatal(
                  StatusError(
                      StatusCode::kCorrupt,
                      "tile input Decimal64 unscaled value out of range"),
                  arena, first_error);
            }
            dst[row] = is_abs ? (v < 0 ? -v : v) : -v;
            return kTileBuiltinOk;
          });
    }

    if (IsPlainDate(a0) && IsPlainInt64Out(out) && id == kUnixDate) {
      *handled = true;
      return RunUnaryInfallible<int64_t, int64_t>(
          a0, active_mask, count, out, arena, first_error,
          [](int64_t days) noexcept { return days; });
    }

    if (IsPlainInt64(a0) && IsPlainDateOut(out) && id == kDateFromUnixDate) {
      *handled = true;
      return RunUnaryFallible<int64_t, int64_t>(
          a0, active_mask, count, out, arena, first_error,
          [&](uint32_t row, int64_t days, int64_t* dst,
              bool& recorded) -> uint32_t {
            if (days < kDateMinDays || days > kDateMaxDays) {
              RecordRowError(
                  row,
                  StatusError(StatusCode::kInvalidArgument,
                              "DATE_FROM_UNIX_DATE: day count out of range"),
                  out, err_mask, first_error, &recorded);
              return kTileBuiltinOk;
            }
            dst[row] = days;
            return kTileBuiltinOk;
          });
    }

    if (a0.encoding == TileColEncoding::kTimestamp &&
        a0.type == ValueType::kTimestamp && IsPlainInt64Out(out) &&
        (id == kUnixSeconds || id == kUnixMillis || id == kUnixMicros)) {
      *handled = true;
      return RunUnaryFallible<TimestampValue, int64_t>(
          a0, active_mask, count, out, arena, first_error,
          [&](uint32_t row, const TimestampValue& tv, int64_t* dst,
              bool& /*recorded*/) -> uint32_t {
            if (!tv.IsValid()) {
              WriteNullLane(out, row);
              return FailFatal(
                  StatusError(StatusCode::kCorrupt,
                              "tile input timestamp value is invalid"),
                  arena, first_error);
            }
            if (id == kUnixSeconds) {
              dst[row] = tv.seconds;
            } else if (id == kUnixMillis) {
              dst[row] = tv.seconds * 1'000LL + (tv.nanos / 1'000'000);
            } else {
              dst[row] = tv.seconds * 1'000'000LL + (tv.nanos / 1'000);
            }
            return kTileBuiltinOk;
          });
    }

    // E17: zero-boxing UTC/civil TIMESTAMP & DATETIME EXTRACT (all 16 integer
    // parts + DATE + TIME) using division-free Neri-Schneider mulhi.
    if (a0.encoding == TileColEncoding::kTimestamp &&
        (a0.type == ValueType::kTimestamp || a0.type == ValueType::kDatetime)) {
      const auto extract_ts_date_part =
          [](int64_t days, ScalarFunctionId part) noexcept -> int64_t {
        auto civil = [](int64_t d) noexcept {
          const uint32_t r0 = static_cast<uint32_t>(d + 11238452LL);
          const uint32_t n1 = 4U * r0 + 3U;
          const uint32_t q1 = static_cast<uint32_t>(
              (static_cast<uint64_t>(n1) * 963315389ULL) >> 47U);
          const uint32_t r1 = n1 - q1 * 146097U;
          const uint32_t n2 = r1 | 3U;
          const uint32_t q2 = static_cast<uint32_t>(
              (static_cast<uint64_t>(n2) * 2939745ULL) >> 32U);
          const uint32_t r2 = n2 - q2 * 1461U;
          const uint32_t doy_mar = r2 >> 2U;
          const uint32_t n3 = doy_mar * 2141U + 197913U;
          const uint32_t m_mar = n3 >> 16U;
          const uint32_t day = (((n3 & 0xFFFFU) * 31345U) >> 26U) + 1U;
          const uint32_t jf = doy_mar >= 306U ? 1U : 0U;
          const int64_t y = static_cast<int64_t>(q1 * 100U + q2 + jf) - 28800LL;
          const uint32_t m = m_mar - (jf != 0U ? 12U : 0U);
          const uint32_t leap =
              ((q2 & 3U) == 0U && (q2 != 0U || (q1 & 3U) == 0U)) ? 1U : 0U;
          const uint32_t ord =
              jf != 0U ? (doy_mar - 306U) : (doy_mar + 59U + leap);
          struct Parts {
            int64_t y;
            uint32_t m, d, ord;
          };
          return Parts{y, m, day, ord};
        };
        auto wd = [](int64_t d, uint32_t epoch) noexcept -> uint32_t {
          constexpr uint32_t kWeekShift =
              static_cast<uint32_t>(((-kDateMinDays + 6) / 7) * 7);
          const uint32_t x = static_cast<uint32_t>(d) + kWeekShift + epoch;
          const uint32_t q = static_cast<uint32_t>(
              (static_cast<uint64_t>(x) * 613566757ULL) >> 32U);
          return x - q * 7U;
        };
        if (part == kExtractIsoyear || part == kExtractIsoweek) {
          const int64_t iso_d = days + 3LL - static_cast<int64_t>(wd(days, 3U));
          const auto p = civil(iso_d);
          return part == kExtractIsoyear
                     ? p.y
                     : static_cast<int64_t>(((p.ord * 9363U) >> 16U) + 1U);
        }
        const auto p = civil(days);
        switch (part) {
          case kExtractYear:
            return p.y;
          case kExtractMonth:
            return static_cast<int64_t>(p.m);
          case kExtractDay:
            return static_cast<int64_t>(p.d);
          case kExtractQuarter:
            return static_cast<int64_t>(((p.m + 2U) * 11U) >> 5U);
          case kExtractDayofyear:
            return static_cast<int64_t>(p.ord + 1U);
          case kExtractDayofweek:
            return static_cast<int64_t>(wd(days, 4U) + 1U);
          case kExtractWeekday:
            return static_cast<int64_t>(wd(days, 3U) + 1U);
          default:
            return static_cast<int64_t>(((p.ord + 7U - wd(days, 4U)) * 9363U) >>
                                        16U);
        }
      };
      const bool is_int_extract =
          IsPlainInt64Out(out) &&
          (id == kExtractYear || id == kExtractMonth || id == kExtractDay ||
           id == kExtractQuarter || id == kExtractDayofyear ||
           id == kExtractDayofweek || id == kExtractWeekday ||
           id == kExtractWeek || id == kExtractIsoyear ||
           id == kExtractIsoweek || id == kExtractHour ||
           id == kExtractMinute || id == kExtractSecond ||
           id == kExtractMillisecond || id == kExtractMicrosecond ||
           id == kExtractNanosecond);
      if (is_int_extract || (id == kExtractDate && IsPlainDateOut(out)) ||
          (id == kExtractTime && out.encoding == TileColEncoding::kInt64 &&
           out.type == ValueType::kTime)) {
        *handled = true;
        return RunUnaryFallible<TimestampValue, int64_t>(
            a0, active_mask, count, out, arena, first_error,
            [&](uint32_t row, const TimestampValue& tv, int64_t* dst,
                bool& /*recorded*/) -> uint32_t {
              if (!tv.IsValid()) {
                WriteNullLane(out, row);
                return FailFatal(
                    StatusError(StatusCode::kCorrupt,
                                "tile input timestamp value is invalid"),
                    arena, first_error);
              }
              const uint64_t shifted =
                  static_cast<uint64_t>(tv.seconds - kTimestampMinSeconds);
              const uint64_t day_off = shifted / 86400ULL;
              const uint32_t sec =
                  static_cast<uint32_t>(shifted - day_off * 86400ULL);
              const int64_t days = static_cast<int64_t>(day_off) + kDateMinDays;
              if (id == kExtractDate) {
                dst[row] = days;
              } else if (id == kExtractTime) {
                dst[row] = static_cast<int64_t>(sec) * kNanosPerSecond +
                           static_cast<int64_t>(tv.nanos);
              } else if (id == kExtractNanosecond) {
                dst[row] = static_cast<int64_t>(tv.nanos);
              } else if (id == kExtractMicrosecond) {
                dst[row] = static_cast<int64_t>(tv.nanos / 1'000);
              } else if (id == kExtractMillisecond) {
                dst[row] = static_cast<int64_t>(tv.nanos / 1'000'000);
              } else if (id == kExtractHour) {
                dst[row] = static_cast<int64_t>(sec / 3600U);
              } else if (id == kExtractMinute) {
                dst[row] = static_cast<int64_t>((sec % 3600U) / 60U);
              } else if (id == kExtractSecond) {
                dst[row] = static_cast<int64_t>(sec % 60U);
              } else {
                dst[row] = extract_ts_date_part(days, id);
              }
              return kTileBuiltinOk;
            });
      }
    }

    // E17: zero-boxing INTERVAL EXTRACT (all 9 integer parts).
    if (a0.encoding == TileColEncoding::kInterval &&
        a0.type == ValueType::kInterval && IsPlainInt64Out(out) &&
        (id == kExtractYear || id == kExtractMonth || id == kExtractDay ||
         id == kExtractHour || id == kExtractMinute || id == kExtractSecond ||
         id == kExtractMillisecond || id == kExtractMicrosecond ||
         id == kExtractNanosecond)) {
      *handled = true;
      return RunUnaryInfallible<IntervalValue, int64_t>(
          a0, active_mask, count, out, arena, first_error,
          [id](const IntervalValue& iv) noexcept -> int64_t {
            const int64_t secs = iv.nanos / int64_t{kNanosPerSecond};
            const int64_t frac = iv.nanos % int64_t{kNanosPerSecond};
            switch (id) {
              case kExtractYear:
                return iv.months / 12;
              case kExtractMonth:
                return iv.months % 12;
              case kExtractDay:
                return iv.days;
              case kExtractHour:
                return secs / 3600;
              case kExtractMinute:
                return (secs % 3600) / 60;
              case kExtractSecond:
                return secs % 60;
              case kExtractMillisecond:
                return frac / 1'000'000LL;
              case kExtractMicrosecond:
                return frac / 1'000LL;
              default:
                return frac;
            }
          });
    }

    if (IsPlainDouble(a0) && IsPlainInt64Out(out)) {
      if (id == kIsNan) {
        *handled = true;
        return RunUnaryInfallible<double, int64_t>(
            a0, active_mask, count, out, arena, first_error,
            [](double v) noexcept { return int64_t{std::isnan(v) ? 1 : 0}; });
      }
      if (id == kIsInf) {
        *handled = true;
        return RunUnaryInfallible<double, int64_t>(
            a0, active_mask, count, out, arena, first_error,
            [](double v) noexcept { return int64_t{std::isinf(v) ? 1 : 0}; });
      }
    }

    if (IsPlainDouble(a0) && IsPlainDoubleOut(out)) {
      static constexpr double kDegPerRad = 180.0 / std::numbers::pi;
      static constexpr double kRadPerDeg = std::numbers::pi / 180.0;
      switch (id) {
        case kAbs:
          *handled = true;
          return RunUnaryInfallible<double, double>(
              a0, active_mask, count, out, arena, first_error,
              [](double v) noexcept { return std::fabs(v); });
        case kSign:
          *handled = true;
          return RunUnaryInfallible<double, double>(
              a0, active_mask, count, out, arena, first_error,
              [](double v) noexcept {
                return std::isnan(v) ? v
                                     : static_cast<double>((v > 0.0 ? 1 : 0) -
                                                           (v < 0.0 ? 1 : 0));
              });
        case kCeil:
        case kCeiling:
          *handled = true;
          return RunUnaryInfallible<double, double>(
              a0, active_mask, count, out, arena, first_error,
              [](double v) noexcept { return std::ceil(v); });
        case kFloor:
          *handled = true;
          return RunUnaryInfallible<double, double>(
              a0, active_mask, count, out, arena, first_error,
              [](double v) noexcept { return std::floor(v); });
        case kSafeNegate:
          *handled = true;
          return RunUnaryInfallible<double, double>(
              a0, active_mask, count, out, arena, first_error,
              [](double v) noexcept { return -v; });
        case kCbrt:
        case kSin:
        case kCos:
        case kTan:
        case kAtan:
        case kTanh:
        case kRadians:
        case kDegrees: {
          double (*op)(double) = nullptr;
          if (id == kCbrt) {
            op = AccurateCbrt;
          } else if (id == kSin) {
            op = [](double v) { return std::sin(v); };
          } else if (id == kCos) {
            op = [](double v) { return std::cos(v); };
          } else if (id == kTan) {
            op = [](double v) { return std::tan(v); };
          } else if (id == kAtan) {
            op = [](double v) { return std::atan(v); };
          } else if (id == kTanh) {
            op = [](double v) { return std::tanh(v); };
          } else if (id == kRadians) {
            op = [](double v) { return v * kRadPerDeg; };
          } else {
            op = [](double v) { return v * kDegPerRad; };
          }
          *handled = true;
          return RunUnaryInfallible<double, double>(a0, active_mask, count, out,
                                                    arena, first_error, op);
        }
        case kRound:
        case kTrunc:
        case kTruncate: {
          *handled = true;
          const bool trunc = id != kRound;
          return RunUnaryFallible<double, double>(
              a0, active_mask, count, out, arena, first_error,
              [&](uint32_t row, double v, double* dst,
                  bool& recorded) -> uint32_t {
                if (std::isnan(v)) {
                  dst[row] = v;
                  return kTileBuiltinOk;
                }
                const auto r = ScaleRoundDouble(v, 0, trunc);
                if (!r.has_value()) {
                  RecordRowError(
                      row,
                      StatusError(
                          StatusCode::kIsInfinity,
                          trunc ? "Floating point overflow in function: TRUNC"
                                : "Floating point overflow in function: ROUND"),
                      out, err_mask, first_error, &recorded);
                  return kTileBuiltinOk;
                }
                dst[row] = *r;
                return kTileBuiltinOk;
              });
        }
        case kSqrt:
          *handled = true;
          return RunUnaryFallible<double, double>(
              a0, active_mask, count, out, arena, first_error,
              [&](uint32_t row, double v, double* dst,
                  bool& recorded) -> uint32_t {
                if (v < 0.0) {
                  RecordRowError(row,
                                 StatusError(StatusCode::kInvalidArgument,
                                             "SQRT of negative number"),
                                 out, err_mask, first_error, &recorded);
                  return kTileBuiltinOk;
                }
                dst[row] = std::sqrt(v);
                return kTileBuiltinOk;
              });
        case kLn:
        case kLog:
        case kLog10: {
          *handled = true;
          const bool base10 = id == kLog10;
          const char* err_msg = base10      ? "LOG10 of non-positive number"
                                : id == kLn ? "LN of non-positive number"
                                            : "LOG of non-positive number";
          return RunUnaryFallible<double, double>(
              a0, active_mask, count, out, arena, first_error,
              [&](uint32_t row, double v, double* dst,
                  bool& recorded) -> uint32_t {
                if (v <= 0.0) {
                  RecordRowError(
                      row, StatusError(StatusCode::kInvalidArgument, err_msg),
                      out, err_mask, first_error, &recorded);
                  return kTileBuiltinOk;
                }
                dst[row] = base10 ? std::log10(v) : std::log(v);
                return kTileBuiltinOk;
              });
        }
        case kExp:
        case kCosh:
        case kSinh:
          *handled = true;
          return RunUnaryFallible<double, double>(
              a0, active_mask, count, out, arena, first_error,
              [&](uint32_t row, double v, double* dst,
                  bool& recorded) -> uint32_t {
                const double r = id == kExp    ? std::exp(v)
                                 : id == kCosh ? std::cosh(v)
                                               : std::sinh(v);
                if (std::isinf(r) && !std::isinf(v)) {
                  const char* lbl = id == kExp    ? "EXP"
                                    : id == kCosh ? "COSH"
                                                  : "SINH";
                  RecordRowError(
                      row,
                      StatusError(StatusCode::kIsInfinity,
                                  std::string("Floating point overflow in "
                                              "function: ") +
                                      lbl),
                      out, err_mask, first_error, &recorded);
                  return kTileBuiltinOk;
                }
                dst[row] = r;
                return kTileBuiltinOk;
              });
        case kAsin:
        case kAcos: {
          *handled = true;
          const bool is_acos = id == kAcos;
          return RunUnaryFallible<double, double>(
              a0, active_mask, count, out, arena, first_error,
              [&](uint32_t row, double v, double* dst,
                  bool& recorded) -> uint32_t {
                if (v < -1.0 || v > 1.0) {
                  RecordRowError(
                      row,
                      StatusError(StatusCode::kInvalidArgument,
                                  is_acos
                                      ? "ACOS argument out of domain [-1, 1]"
                                      : "ASIN argument out of domain [-1, 1]"),
                      out, err_mask, first_error, &recorded);
                  return kTileBuiltinOk;
                }
                dst[row] = is_acos ? std::acos(v) : std::asin(v);
                return kTileBuiltinOk;
              });
        }
        default:
          break;
      }
    }

    if (a0.encoding == TileColEncoding::kStringSlice) {
      const bool is_bytes = a0.type == ValueType::kBytes;
      if (IsPlainInt64Out(out)) {
        switch (id) {
          case kByteLength:
          case kOctetLength:
            *handled = true;
            return RunUnaryInfallible<StringSlice, int64_t>(
                a0, active_mask, count, out, arena, first_error,
                [](const StringSlice& s) noexcept {
                  return static_cast<int64_t>(s.length);
                });
          case kLength:
          case kCharLength:
          case kCharacterLength:
            *handled = true;
            if (is_bytes) {
              return RunUnaryInfallible<StringSlice, int64_t>(
                  a0, active_mask, count, out, arena, first_error,
                  [](const StringSlice& s) noexcept {
                    return static_cast<int64_t>(s.length);
                  });
            }
            return RunUnaryInfallible<StringSlice, int64_t>(
                a0, active_mask, count, out, arena, first_error,
                [](const StringSlice& s) noexcept {
                  return Utf8CodePointCountSwar(s.View());
                });
          case kAscii:
            *handled = true;
            return RunUnaryFallible<StringSlice, int64_t>(
                a0, active_mask, count, out, arena, first_error,
                [&](uint32_t row, const StringSlice& s, int64_t* dst,
                    bool& recorded) -> uint32_t {
                  const std::string_view sv = s.View();
                  if (sv.empty()) {
                    dst[row] = 0;
                    return kTileBuiltinOk;
                  }
                  const unsigned char c = static_cast<unsigned char>(sv[0]);
                  if (!is_bytes && c > 0x7FU) {
                    RecordRowError(
                        row,
                        StatusError(StatusCode::kInvalidArgument,
                                    "Argument to ASCII is not a structurally "
                                    "valid ASCII string"),
                        out, err_mask, first_error, &recorded);
                    return kTileBuiltinOk;
                  }
                  dst[row] = static_cast<int64_t>(c);
                  return kTileBuiltinOk;
                });
          default:
            break;
        }
      }

      if (OutputMatchesTextKind(out, is_bytes)) {
        if (id == kUpper || id == kLower) {
          *handled = true;
          const bool upper = id == kUpper;
          return RunUnaryFallible<StringSlice, StringSlice>(
              a0, active_mask, count, out, arena, first_error,
              [&](uint32_t row, const StringSlice& s, StringSlice* dst,
                  bool& /*recorded*/) -> uint32_t {
                const std::string_view sv = s.View();
                if (is_bytes || IsPureAscii(sv)) {
                  if (sv.size() <= StringSlice::kInlineLimit) {
                    char buf[StringSlice::kInlineLimit];
                    for (size_t i = 0; i < sv.size(); ++i) {
                      buf[i] =
                          upper ? AsciiToUpper(sv[i]) : AsciiToLower(sv[i]);
                    }
                    dst[row] = StringSlice::MakeInline({buf, sv.size()});
                    return kTileBuiltinOk;
                  }
                  if (arena == nullptr) {
                    WriteNullLane(out, row);
                    return FailFatal(
                        StatusError(StatusCode::kInvalidArgument,
                                    "non-inline string tile output requires a "
                                    "LambStageArena"),
                        arena, first_error);
                  }
                  auto res =
                      arena->TextResult(id, /*bytes=*/true, sv, std::nullopt, 0,
                                        std::nullopt, std::nullopt);
                  if (!res.HasValue()) {
                    WriteNullLane(out, row);
                    return FailFatal(res.GetStatus(), arena, first_error);
                  }
                  dst[row] = *res.Value();
                  return kTileBuiltinOk;
                }
                const size_t mapped_len = WriteUnicodeCase(sv, upper, {});
                if (mapped_len <= StringSlice::kInlineLimit) {
                  char buf[StringSlice::kInlineLimit];
                  if (WriteUnicodeCase(sv, upper, {buf, mapped_len}) !=
                      mapped_len) {
                    WriteNullLane(out, row);
                    return FailFatal(Status(StatusCode::kCorrupt), arena,
                                     first_error);
                  }
                  dst[row] = StringSlice::MakeInline({buf, mapped_len});
                  return kTileBuiltinOk;
                }
                if (arena == nullptr) {
                  WriteNullLane(out, row);
                  return FailFatal(
                      StatusError(StatusCode::kInvalidArgument,
                                  "non-inline string tile output requires a "
                                  "LambStageArena"),
                      arena, first_error);
                }
                auto res =
                    arena->TextResult(id, /*bytes=*/false, sv, std::nullopt, 0,
                                      std::nullopt, std::nullopt);
                if (!res.HasValue()) {
                  WriteNullLane(out, row);
                  return FailFatal(res.GetStatus(), arena, first_error);
                }
                dst[row] = *res.Value();
                return kTileBuiltinOk;
              });
        }
        if (id == kTrim || id == kLtrim || id == kRtrim) {
          *handled = true;
          return RunUnaryFallible<StringSlice, StringSlice>(
              a0, active_mask, count, out, arena, first_error,
              [&](uint32_t row, const StringSlice& s, StringSlice* /*dst*/,
                  bool& recorded) -> uint32_t {
                return handle_slice_view_result(
                    row, TrimView(s.View(), is_bytes, id, std::nullopt),
                    recorded);
              });
        }
      }
    }
  }

  // --- Binary typed kernels ---
  if (arity == 2U) {
    const TileColView& a0 = args[0];
    const TileColView& a1 = args[1];

    if (IsPlainInt64(a0) && IsPlainInt64(a1) && IsPlainInt64Out(out)) {
      switch (id) {
        case kDiv:
        case kMod: {
          *handled = true;
          const bool is_div = id == kDiv;
          return RunBinaryFallible<int64_t, int64_t, int64_t>(
              a0, a1, active_mask, count, out, arena, first_error,
              [&](uint32_t row, int64_t l, int64_t r, int64_t* dst,
                  bool& recorded) -> uint32_t {
                if (r == 0) {
                  RecordRowError(
                      row,
                      StatusError(StatusCode::kIsInfinity,
                                  is_div ? "division by zero in DIV"
                                         : "division by zero in MOD"),
                      out, err_mask, first_error, &recorded);
                  return kTileBuiltinOk;
                }
                if (l == std::numeric_limits<int64_t>::min() && r == -1) {
                  RecordRowError(
                      row,
                      StatusError(StatusCode::kIsInfinity,
                                  is_div ? "integer overflow in DIV"
                                         : "integer overflow on '%'"),
                      out, err_mask, first_error, &recorded);
                  return kTileBuiltinOk;
                }
                dst[row] = is_div ? (l / r) : (l % r);
                return kTileBuiltinOk;
              });
        }
        case kInternalBitAnd:
          *handled = true;
          return RunBinaryInfallible<int64_t, int64_t, int64_t>(
              a0, a1, active_mask, count, out, arena, first_error,
              [](int64_t l, int64_t r) noexcept { return l & r; });
        case kInternalBitOr:
          *handled = true;
          return RunBinaryInfallible<int64_t, int64_t, int64_t>(
              a0, a1, active_mask, count, out, arena, first_error,
              [](int64_t l, int64_t r) noexcept { return l | r; });
        case kInternalBitXor:
          *handled = true;
          return RunBinaryInfallible<int64_t, int64_t, int64_t>(
              a0, a1, active_mask, count, out, arena, first_error,
              [](int64_t l, int64_t r) noexcept { return l ^ r; });
        case kInternalShiftLeft:
        case kInternalShiftRight: {
          *handled = true;
          const bool left = id == kInternalShiftLeft;
          return RunBinaryFallible<int64_t, int64_t, int64_t>(
              a0, a1, active_mask, count, out, arena, first_error,
              [&](uint32_t row, int64_t l, int64_t r, int64_t* dst,
                  bool& recorded) -> uint32_t {
                if (r < 0) {
                  RecordRowError(
                      row,
                      StatusError(StatusCode::kInvalidArgument,
                                  "Bitwise shift by negative offset."),
                      out, err_mask, first_error, &recorded);
                  return kTileBuiltinOk;
                }
                const auto sh = static_cast<uint64_t>(r);
                const auto ul = static_cast<uint64_t>(l);
                dst[row] = sh >= 64U ? 0
                                     : static_cast<int64_t>(left ? (ul << sh)
                                                                 : (ul >> sh));
                return kTileBuiltinOk;
              });
        }
        case kSafeAdd:
        case kSafeSubtract:
        case kSafeMultiply:
          *handled = true;
          return RunBinaryFallible<int64_t, int64_t, int64_t>(
              a0, a1, active_mask, count, out, arena, first_error,
              [&](uint32_t row, int64_t l, int64_t r, int64_t* dst,
                  bool& /*recorded*/) -> uint32_t {
                int64_t res = 0;
                const bool ovf =
                    id == kSafeAdd ? __builtin_add_overflow(l, r, &res)
                                   : (id == kSafeSubtract
                                          ? __builtin_sub_overflow(l, r, &res)
                                          : __builtin_mul_overflow(l, r, &res));
                if (ovf) {
                  WriteNullLane(out, row);
                } else {
                  dst[row] = res;
                }
                return kTileBuiltinOk;
              });
        case kRound:
        case kTrunc:
        case kTruncate: {
          *handled = true;
          const bool trunc = id != kRound;
          return RunBinaryFallible<int64_t, int64_t, int64_t>(
              a0, a1, active_mask, count, out, arena, first_error,
              [&](uint32_t row, int64_t l, int64_t r, int64_t* dst,
                  bool& recorded) -> uint32_t {
                int64_t res = 0;
                if (!TryRoundSignedInt64(l, r, trunc, &res)) {
                  RecordRowError(
                      row,
                      StatusError(StatusCode::kIsInfinity,
                                  trunc ? "integer overflow in TRUNC"
                                        : "integer overflow in ROUND"),
                      out, err_mask, first_error, &recorded);
                  return kTileBuiltinOk;
                }
                dst[row] = res;
                return kTileBuiltinOk;
              });
        }
        default:
          break;
      }
    }

    // UINT64 zero-boxing binary kernels (DIV, MOD,
    // SAFE_{ADD,SUBTRACT,MULTIPLY}, bitwise AND/OR/XOR and shifts).
    if (IsUnsignedInt64(a0) && IsUnsignedInt64(a1) && IsUnsignedInt64Out(out)) {
      switch (id) {
        case kDiv:
        case kMod: {
          *handled = true;
          const bool is_div = id == kDiv;
          return RunBinaryFallible<int64_t, int64_t, int64_t>(
              a0, a1, active_mask, count, out, arena, first_error,
              [&](uint32_t row, int64_t l, int64_t r, int64_t* dst,
                  bool& recorded) -> uint32_t {
                const auto ul = static_cast<uint64_t>(l);
                const auto ur = static_cast<uint64_t>(r);
                if (ur == 0ULL) {
                  RecordRowError(
                      row,
                      StatusError(StatusCode::kIsInfinity,
                                  is_div ? "division by zero in DIV"
                                         : "division by zero in MOD"),
                      out, err_mask, first_error, &recorded);
                  return kTileBuiltinOk;
                }
                dst[row] = static_cast<int64_t>(is_div ? (ul / ur) : (ul % ur));
                return kTileBuiltinOk;
              });
        }
        case kSafeAdd:
        case kSafeSubtract:
        case kSafeMultiply:
          *handled = true;
          return RunBinaryFallible<int64_t, int64_t, int64_t>(
              a0, a1, active_mask, count, out, arena, first_error,
              [&](uint32_t row, int64_t l, int64_t r, int64_t* dst,
                  bool& /*recorded*/) -> uint32_t {
                uint64_t res = 0;
                const auto ul = static_cast<uint64_t>(l);
                const auto ur = static_cast<uint64_t>(r);
                const bool ovf =
                    id == kSafeAdd
                        ? __builtin_add_overflow(ul, ur, &res)
                        : (id == kSafeSubtract
                               ? __builtin_sub_overflow(ul, ur, &res)
                               : __builtin_mul_overflow(ul, ur, &res));
                if (ovf) {
                  WriteNullLane(out, row);
                } else {
                  dst[row] = static_cast<int64_t>(res);
                }
                return kTileBuiltinOk;
              });
        case kInternalBitAnd:
          *handled = true;
          return RunBinaryInfallible<int64_t, int64_t, int64_t>(
              a0, a1, active_mask, count, out, arena, first_error,
              [](int64_t l, int64_t r) noexcept { return l & r; });
        case kInternalBitOr:
          *handled = true;
          return RunBinaryInfallible<int64_t, int64_t, int64_t>(
              a0, a1, active_mask, count, out, arena, first_error,
              [](int64_t l, int64_t r) noexcept { return l | r; });
        case kInternalBitXor:
          *handled = true;
          return RunBinaryInfallible<int64_t, int64_t, int64_t>(
              a0, a1, active_mask, count, out, arena, first_error,
              [](int64_t l, int64_t r) noexcept { return l ^ r; });
        case kInternalShiftLeft:
        case kInternalShiftRight: {
          *handled = true;
          const bool left = id == kInternalShiftLeft;
          return RunBinaryInfallible<int64_t, int64_t, int64_t>(
              a0, a1, active_mask, count, out, arena, first_error,
              [left](int64_t l, int64_t r) noexcept {
                const auto ul = static_cast<uint64_t>(l);
                const auto sh = static_cast<uint64_t>(r);
                return sh >= 64ULL ? int64_t{0}
                                   : static_cast<int64_t>(left ? (ul << sh)
                                                               : (ul >> sh));
              });
        }
        default:
          break;
      }
    }
    if (IsUnsignedInt64(a0) && IsPlainInt64(a1) && IsUnsignedInt64Out(out) &&
        (id == kInternalShiftLeft || id == kInternalShiftRight)) {
      *handled = true;
      const bool left = id == kInternalShiftLeft;
      return RunBinaryFallible<int64_t, int64_t, int64_t>(
          a0, a1, active_mask, count, out, arena, first_error,
          [&](uint32_t row, int64_t l, int64_t r, int64_t* dst,
              bool& recorded) -> uint32_t {
            if (r < 0) {
              RecordRowError(row,
                             StatusError(StatusCode::kInvalidArgument,
                                         "Bitwise shift by negative offset."),
                             out, err_mask, first_error, &recorded);
              return kTileBuiltinOk;
            }
            const auto ul = static_cast<uint64_t>(l);
            const auto sh = static_cast<uint64_t>(r);
            dst[row] = sh >= 64ULL ? int64_t{0}
                                   : static_cast<int64_t>(left ? (ul << sh)
                                                               : (ul >> sh));
            return kTileBuiltinOk;
          });
    }

    if (IsPlainDouble(a0) && IsPlainInt64(a1) && IsPlainDoubleOut(out) &&
        (id == kRound || id == kTrunc || id == kTruncate)) {
      *handled = true;
      const bool trunc = id != kRound;
      return RunBinaryFallible<double, int64_t, double>(
          a0, a1, active_mask, count, out, arena, first_error,
          [&](uint32_t row, double l, int64_t r, double* dst,
              bool& recorded) -> uint32_t {
            if (std::isnan(l)) {
              dst[row] = l;
              return kTileBuiltinOk;
            }
            const auto res = ScaleRoundDouble(l, r, trunc);
            if (!res.has_value()) {
              RecordRowError(
                  row,
                  StatusError(
                      StatusCode::kIsInfinity,
                      trunc ? "Floating point overflow in function: TRUNC"
                            : "Floating point overflow in function: ROUND"),
                  out, err_mask, first_error, &recorded);
              return kTileBuiltinOk;
            }
            dst[row] = *res;
            return kTileBuiltinOk;
          });
    }

    if (IsPlainDouble(a0) && IsPlainDouble(a1) && IsPlainDoubleOut(out)) {
      switch (id) {
        case kIeeeDivide:
          *handled = true;
          return RunBinaryInfallible<double, double, double>(
              a0, a1, active_mask, count, out, arena, first_error,
              [](double l, double r) noexcept { return l / r; });
        case kSafeDivide:
          *handled = true;
          return RunBinaryFallible<double, double, double>(
              a0, a1, active_mask, count, out, arena, first_error,
              [&](uint32_t row, double l, double r, double* dst,
                  bool& /*recorded*/) -> uint32_t {
                if (r == 0.0) {
                  WriteNullLane(out, row);
                  return kTileBuiltinOk;
                }
                const double res = l / r;
                if (!std::isfinite(res) && std::isfinite(l) &&
                    std::isfinite(r)) {
                  WriteNullLane(out, row);
                } else {
                  dst[row] = res;
                }
                return kTileBuiltinOk;
              });
        case kSafeAdd:
        case kSafeSubtract:
        case kSafeMultiply:
          *handled = true;
          return RunBinaryFallible<double, double, double>(
              a0, a1, active_mask, count, out, arena, first_error,
              [&](uint32_t row, double l, double r, double* dst,
                  bool& /*recorded*/) -> uint32_t {
                const double res = id == kSafeAdd        ? (l + r)
                                   : id == kSafeSubtract ? (l - r)
                                                         : (l * r);
                if (std::isfinite(l) && std::isfinite(r) &&
                    !std::isfinite(res)) {
                  WriteNullLane(out, row);
                } else {
                  dst[row] = res;
                }
                return kTileBuiltinOk;
              });
        case kPow:
        case kPower:
          *handled = true;
          return RunBinaryFallible<double, double, double>(
              a0, a1, active_mask, count, out, arena, first_error,
              [&](uint32_t row, double l, double r, double* dst,
                  bool& recorded) -> uint32_t {
                if (l < 0.0 && !std::isinf(l) && !std::isnan(r) &&
                    std::floor(r) != r) {
                  RecordRowError(row,
                                 StatusError(StatusCode::kInvalidArgument,
                                             "Floating point error in "
                                             "function: POW"),
                                 out, err_mask, first_error, &recorded);
                  return kTileBuiltinOk;
                }
                if (l == 0.0 && r < 0.0) {
                  RecordRowError(row,
                                 StatusError(StatusCode::kIsInfinity,
                                             "division by zero in POW"),
                                 out, err_mask, first_error, &recorded);
                  return kTileBuiltinOk;
                }
                const double res = std::pow(l, r);
                const double chk = std::isinf(l) ? l : r;
                if (std::isinf(res) && !std::isinf(chk)) {
                  RecordRowError(
                      row,
                      StatusError(StatusCode::kIsInfinity,
                                  "Floating point overflow in function: POW"),
                      out, err_mask, first_error, &recorded);
                  return kTileBuiltinOk;
                }
                dst[row] = res;
                return kTileBuiltinOk;
              });
        case kAtan2:
          *handled = true;
          return RunBinaryInfallible<double, double, double>(
              a0, a1, active_mask, count, out, arena, first_error,
              [](double y, double x) noexcept { return std::atan2(y, x); });
        default:
          break;
      }
    }

    if (a0.encoding == TileColEncoding::kStringSlice &&
        a1.encoding == TileColEncoding::kStringSlice) {
      const bool is_bytes = a0.type == ValueType::kBytes;
      if (IsPlainInt64Out(out)) {
        if ((id == kStartsWith || id == kEndsWith) && a0.type == a1.type) {
          *handled = true;
          const bool starts = id == kStartsWith;
          return RunBinaryInfallible<StringSlice, StringSlice, int64_t>(
              a0, a1, active_mask, count, out, arena, first_error,
              [starts](const StringSlice& hay,
                       const StringSlice& needle) noexcept {
                return int64_t{(starts ? hay.View().starts_with(needle.View())
                                       : hay.View().ends_with(needle.View()))
                                   ? 1
                                   : 0};
              });
        }
        if ((id == kStrpos) || (id == kByteStrpos && is_bytes)) {
          *handled = true;
          const bool byte_mode = id == kByteStrpos || is_bytes;
          return RunBinaryInfallible<StringSlice, StringSlice, int64_t>(
              a0, a1, active_mask, count, out, arena, first_error,
              [byte_mode](const StringSlice& h,
                          const StringSlice& n) noexcept -> int64_t {
                const std::string_view hay = h.View();
                const std::string_view needle = n.View();
                if (needle.empty()) return 1;
                size_t pos = hay.find(needle);
                while (!byte_mode && pos != std::string_view::npos && pos > 0 &&
                       (static_cast<unsigned char>(hay[pos]) & 0xC0U) ==
                           0x80U) {
                  pos = hay.find(needle, pos + 1U);
                }
                if (pos == std::string_view::npos) return 0;
                return (byte_mode
                            ? static_cast<int64_t>(pos)
                            : Utf8CodePointCountSwar(hay.substr(0U, pos))) +
                       1;
              });
        }
      }
      if ((id == kTrim || id == kLtrim || id == kRtrim) && a0.type == a1.type &&
          OutputMatchesTextKind(out, is_bytes)) {
        *handled = true;
        return RunBinaryFallible<StringSlice, StringSlice, StringSlice>(
            a0, a1, active_mask, count, out, arena, first_error,
            [&](uint32_t row, const StringSlice& hay, const StringSlice& cut,
                StringSlice* /*dst*/, bool& recorded) -> uint32_t {
              return handle_slice_view_result(
                  row, TrimView(hay.View(), is_bytes, id, cut.View()),
                  recorded);
            });
      }
    }

    if (a0.encoding == TileColEncoding::kStringSlice && IsPlainInt64(a1)) {
      const bool is_bytes = a0.type == ValueType::kBytes;
      if (OutputMatchesTextKind(out, is_bytes)) {
        if ((id == kSubstr || id == kSubstring) ||
            (id == kByteSubstr && is_bytes)) {
          *handled = true;
          const ScalarFunctionId sub_id =
              id == kByteSubstr ? kByteSubstr : kSubstr;
          return RunBinaryFallible<StringSlice, int64_t, StringSlice>(
              a0, a1, active_mask, count, out, arena, first_error,
              [&](uint32_t row, const StringSlice& s, int64_t start,
                  StringSlice* /*dst*/, bool& recorded) -> uint32_t {
                return handle_slice_view_result(
                    row,
                    SubstringView(s.View(), is_bytes, sub_id, start,
                                  std::nullopt),
                    recorded);
              });
        }
        const bool lr_ok =
            (id == kLeft || id == kRight) ||
            ((id == kByteLeft || id == kByteRight) && is_bytes) ||
            ((id == kUtf8Left || id == kUtf8Right) && !is_bytes);
        if (lr_ok) {
          *handled = true;
          return RunBinaryFallible<StringSlice, int64_t, StringSlice>(
              a0, a1, active_mask, count, out, arena, first_error,
              [&](uint32_t row, const StringSlice& s, int64_t n,
                  StringSlice* /*dst*/, bool& recorded) -> uint32_t {
                return handle_slice_view_result(
                    row, SubstringView(s.View(), is_bytes, id, n, std::nullopt),
                    recorded);
              });
        }
        if (id == kInternalScalePartialSum && is_bytes) {
          *handled = true;
          return RunBinaryFallible<StringSlice, int64_t, StringSlice>(
              a0, a1, active_mask, count, out, arena, first_error,
              [&](uint32_t row, const StringSlice& s, int64_t weight,
                  StringSlice* /*dst*/, bool& recorded) -> uint32_t {
                const std::string_view sv = s.View();
                PartialSumAvgHeader hdr;
                if (weight >= 0 &&
                    sv.size() == PartialSumAvgHeader::kByteSize &&
                    TryDecodePartialSumAvgHeader(sv, &hdr) &&
                    (IsValidSignedInt64Partial(hdr) ||
                     IsValidUint64Partial(hdr))) {
                  if (weight == 0 || hdr.count == 0) {
                    WriteNullLane(out, row);
                    return kTileBuiltinOk;
                  }
                  if (weight == 1) {
                    return handle_slice_view_result(row, sv, recorded);
                  }
                  const auto uw = static_cast<uint64_t>(weight);
                  platform::Int128 new_total = 0;
                  if (uw > static_cast<uint64_t>(INT64_MAX) /
                               static_cast<uint64_t>(hdr.count) ||
                      __builtin_mul_overflow(
                          hdr.int_total, static_cast<platform::Int128>(weight),
                          &new_total)) {
                    RecordRowError(row,
                                   StatusError(StatusCode::kIsInfinity,
                                               "aggregate count overflow"),
                                   out, err_mask, first_error, &recorded);
                    return kTileBuiltinOk;
                  }
                  const auto new_count = static_cast<int64_t>(
                      static_cast<uint64_t>(hdr.count) * uw);
                  std::array<char, PartialSumAvgHeader::kByteSize> buf{};
                  EncodePartialSumAvgHeader(buf.data(), new_count, new_total,
                                            hdr.flags);
                  return handle_slice_view_result(
                      row, std::string_view(buf.data(), buf.size()), recorded);
                }
                StatusOr<Value> scaled = ScalePartialSumAvgBlob(sv, weight);
                if (!scaled.HasValue()) {
                  return handle_slice_view_result(row, scaled.GetStatus(),
                                                  recorded);
                }
                if (scaled.Value().IsNull()) {
                  WriteNullLane(out, row);
                  return kTileBuiltinOk;
                }
                return handle_slice_view_result(
                    row, scaled.Value().value.varchar_value, recorded);
              });
        }
      }
    }
  }

  // --- Ternary typed kernels ---
  if (arity == 3U && args[0].encoding == TileColEncoding::kStringSlice &&
      IsPlainInt64(args[1]) && IsPlainInt64(args[2])) {
    const bool is_bytes = args[0].type == ValueType::kBytes;
    if (OutputMatchesTextKind(out, is_bytes) &&
        ((id == kSubstr || id == kSubstring) ||
         (id == kByteSubstr && is_bytes))) {
      *handled = true;
      const ScalarFunctionId sub_id = id == kByteSubstr ? kByteSubstr : kSubstr;
      return RunTernaryFallible<StringSlice, int64_t, int64_t, StringSlice>(
          args[0], args[1], args[2], active_mask, count, out, arena,
          first_error,
          [&](uint32_t row, const StringSlice& s, int64_t start, int64_t len,
              StringSlice* /*dst*/, bool& recorded) -> uint32_t {
            return handle_slice_view_result(
                row, SubstringView(s.View(), is_bytes, sub_id, start, len),
                recorded);
          });
    }
  }

  // --- N-ary UINT64 GREATEST / LEAST ---
  if ((id == kGreatest || id == kLeast) && arity >= 1U &&
      IsUnsignedInt64Out(out)) {
    bool all_u64 = true;
    for (uint32_t a = 0; a < arity; ++a) {
      if (!IsUnsignedInt64(args[a])) {
        all_u64 = false;
        break;
      }
    }
    if (all_u64) {
      *handled = true;
      const bool is_gt = id == kGreatest;
      auto* dst = static_cast<int64_t*>(out.data);
      const size_t nwords = BitmapWords(count);
      const uint32_t full_words = count >> kWordsShift;
      for (size_t w = 0; w < nwords; ++w) {
        const uint32_t base = static_cast<uint32_t>(w << kWordsShift);
        const uint64_t valid =
            (w < full_words) ? ~uint64_t{0}
                             : ((count & 63U) == 0U
                                    ? 0ULL
                                    : ((uint64_t{1} << (count & 63U)) - 1ULL));
        const uint64_t word =
            active_mask != nullptr ? (active_mask[w] & valid) : valid;
        ScrubMaskedLanes(out, base, valid & ~word);
        if (word == 0ULL) continue;
        uint64_t any_null = 0ULL;
        for (uint32_t a = 0; a < arity; ++a) {
          any_null |= InputNullWord(args[a], w, word);
        }
        ScrubMaskedLanes(out, base, any_null);
        uint64_t live = word & ~any_null;
        if (live == 0ULL) continue;
        auto load_u64 = [&](uint32_t a, uint32_t row) noexcept -> uint64_t {
          const bool c = (args[a].flags & kTileColFlagConstant) != 0U;
          return static_cast<uint64_t>(
              static_cast<const int64_t*>(args[a].data)[c ? 0U : row]);
        };
        while (live != 0ULL) {
          const uint32_t row =
              base + static_cast<uint32_t>(std::countr_zero(live));
          live &= live - 1ULL;
          uint64_t best = load_u64(0U, row);
          for (uint32_t a = 1; a < arity; ++a) {
            const uint64_t cand = load_u64(a, row);
            if (is_gt ? (cand > best) : (cand < best)) best = cand;
          }
          dst[row] = static_cast<int64_t>(best);
        }
      }
      return kTileBuiltinOk;
    }
  }

  // --- N-ary string/bytes CONCAT ---
  if (id == kConcat && arity >= 1U) {
    const ValueType first_type = args[0].type;
    const bool is_bytes = first_type == ValueType::kBytes;
    if ((first_type == ValueType::kVarChar || is_bytes) &&
        OutputMatchesTextKind(out, is_bytes)) {
      bool all_match = true;
      for (uint32_t a = 0; a < arity; ++a) {
        if (args[a].encoding != TileColEncoding::kStringSlice ||
            args[a].type != first_type) {
          all_match = false;
          break;
        }
      }
      if (all_match) {
        *handled = true;
        return RunConcatStringTile(args, arity, active_mask, count, out, arena,
                                   first_error);
      }
    }
  }

  if (id == ScalarFunctionId::kTimestampTrunc && arity == 2 &&
      args[0].encoding == TileColEncoding::kTimestamp &&
      args[0].type == ValueType::kTimestamp &&
      args[1].encoding == TileColEncoding::kStringSlice &&
      args[1].type == ValueType::kVarChar &&
      out.encoding == TileColEncoding::kTimestamp &&
      out.type == ValueType::kTimestamp && GetDefaultTimeZone() == "UTC") {
    const bool unit_const = (args[1].flags & kTileColFlagConstant) != 0U;
    if (unit_const && (InputNullWord(args[1], 0, 1ULL) == 0ULL)) {
      const auto* unit_slices = static_cast<const StringSlice*>(args[1].data);
      const std::string unit = AsciiLowerCopy(unit_slices[0].View());
      int64_t step_sec = 0;
      int32_t step_ns = 0;
      if (unit == "second") {
        step_sec = 1;
      } else if (unit == "minute") {
        step_sec = 60;
      } else if (unit == "hour") {
        step_sec = 3600;
      } else if (unit == "day") {
        step_sec = 86400;
      } else if (unit == "millisecond") {
        step_ns = 1'000'000;
      } else if (unit == "microsecond") {
        step_ns = 1'000;
      }
      if (step_sec > 0 || step_ns > 0) {
        *handled = true;
        const auto* src = static_cast<const TimestampValue*>(args[0].data);
        auto* dst = static_cast<TimestampValue*>(out.data);
        const bool src_const = (args[0].flags & kTileColFlagConstant) != 0U;
        const size_t nwords = BitmapWords(count);
        const uint32_t full_words = count >> kWordsShift;
        for (size_t w = 0; w < nwords; ++w) {
          const uint32_t base = static_cast<uint32_t>(w << kWordsShift);
          const uint64_t valid =
              (w < full_words)
                  ? ~uint64_t{0}
                  : ((count & 63U) == 0U
                         ? 0ULL
                         : ((uint64_t{1} << (count & 63U)) - 1ULL));
          const uint64_t word =
              active_mask != nullptr ? (active_mask[w] & valid) : valid;
          ScrubMaskedLanes(out, base, valid & ~word);
          if (word == 0ULL) continue;
          const uint64_t nulls = InputNullWord(args[0], w, word);
          ScrubMaskedLanes(out, base, nulls);
          uint64_t live = word & ~nulls;
          while (live != 0ULL) {
            const uint32_t row =
                base + static_cast<uint32_t>(std::countr_zero(live));
            live &= live - 1ULL;
            const TimestampValue ts = src[src_const ? 0U : row];
            if (step_sec > 0) {
              int64_t q = ts.seconds / step_sec;
              const int64_t r = ts.seconds % step_sec;
              if (r < 0) --q;
              dst[row] = TimestampValue{q * step_sec, 0};
            } else {
              dst[row] =
                  TimestampValue{ts.seconds, (ts.nanos / step_ns) * step_ns};
            }
          }
        }
        return kTileBuiltinOk;
      }
    }
  }

  return kTileBuiltinOk;
}

[[nodiscard]] StatusOr<Expression> MakeIntervalExprChecked(
    int64_t amount, std::string_view unit, const char* raw_amount) {
  try {
    return std::make_shared<IntervalExpression>(
        amount, std::string(unit),
        raw_amount != nullptr ? std::string(raw_amount) : std::string{});
  } catch (const std::bad_alloc&) {
    return Status(StatusCode::kMemoryLimitExceeded);
  } catch (const std::exception& e) {
    return StatusError(StatusCode::kInvalidArgument, e.what());
  }
}

uint32_t CallBuiltinTileImpl(ScalarFunctionId id, const TileBuiltinSpec* spec,
                             const TileColView* args, uint32_t arity,
                             const uint64_t* active_mask, uint32_t count,
                             TileColOut* out, uint64_t* err_mask,
                             LambStageArena* arena, EvaluationContext* eval_ctx,
                             Status* first_error) noexcept {
  if (first_error != nullptr) {
    *first_error = Status::kSuccess;
  }
  const TileBuiltinInfo info = DescribeTileBuiltin(id);
  if (info.kind == TileBuiltinKind::kUnsupported) {
    return FailFatal(StatusError(StatusCode::kInvalidArgument,
                                 "unsupported or unknown ScalarFunctionId"),
                     arena, first_error);
  }
  if (info.kind == TileBuiltinKind::kDedicatedControl) {
    return FailFatal(
        StatusError(StatusCode::kInvalidArgument,
                    "control-flow/error-handling builtin requires dedicated "
                    "LambIR instruction rather than tile dispatch"),
        arena, first_error);
  }
  if (out == nullptr || !IsValidOutputEncoding(*out, count)) {
    return FailFatal(
        StatusError(StatusCode::kInvalidArgument, "invalid tile output"), arena,
        first_error);
  }
  if (arity > 0 && args == nullptr) {
    return FailFatal(StatusError(StatusCode::kInvalidArgument,
                                 "tile args pointer is null for arity > 0"),
                     arena, first_error);
  }
  for (uint32_t a = 0; a < arity; ++a) {
    if (!IsValidInputEncoding(args[a])) {
      return FailFatal(StatusError(StatusCode::kInvalidArgument,
                                   "invalid tile input column encoding"),
                       arena, first_error);
    }
  }

  try {
    std::string fn_name;
    bool const_interval = false;
    bool has_raw_interval = false;
    if (info.kind == TileBuiltinKind::kNeedsFunctionName) {
      if (spec == nullptr || spec->function_name == nullptr ||
          spec->function_name[0] == '\0') {
        return FailFatal(
            StatusError(StatusCode::kInvalidArgument,
                        "dynamic EXTRACT builtin requires spec->function_name"),
            arena, first_error);
      }
      fn_name = AsciiLowerCopy(spec->function_name);
      if (LookupScalarFunctionId(fn_name) != id) {
        return FailFatal(
            StatusError(StatusCode::kInvalidArgument,
                        "spec->function_name does not match ScalarFunctionId"),
            arena, first_error);
      }
    } else {
      fn_name.assign(info.canonical_name);
    }

    if (info.kind == TileBuiltinKind::kNeedsIntervalArg) {
      if (spec == nullptr || spec->interval_unit == nullptr ||
          spec->interval_unit[0] == '\0') {
        return FailFatal(
            StatusError(
                StatusCode::kInvalidArgument,
                "temporal interval builtin requires spec->interval_unit"),
            arena, first_error);
      }
      has_raw_interval = spec->interval_raw_amount != nullptr;
      const_interval =
          has_raw_interval || (spec->flags & kTileSpecConstInterval) != 0U;
      const bool bucket = IsTemporalBucket(id);
      const uint32_t min_arity = const_interval ? 1U : 2U;
      const uint32_t max_arity = bucket ? (min_arity + 1U) : min_arity;
      if (arity < min_arity || arity > max_arity) {
        return FailFatal(
            StatusError(StatusCode::kInvalidArgument,
                        "temporal interval builtin arity mismatch"),
            arena, first_error);
      }
    } else if (info.kind == TileBuiltinKind::kNeedsRowSchema) {
      if (spec == nullptr || spec->row_schema == nullptr ||
          (spec->row_schema->ColumnCount() > 0 && spec->row_cols == nullptr) ||
          arity != 1U) {
        return FailFatal(
            StatusError(StatusCode::kInvalidArgument,
                        "__row_struct requires spec->row_schema, row_cols, and "
                        "arity == 1"),
            arena, first_error);
      }
      for (size_t c = 0; c < spec->row_schema->ColumnCount(); ++c) {
        if (!IsValidInputEncoding(spec->row_cols[c])) {
          return FailFatal(StatusError(StatusCode::kInvalidArgument,
                                       "invalid __row_struct row column"),
                           arena, first_error);
        }
      }
    }

    if (count == 0) {
      return kTileBuiltinOk;
    }
    if (err_mask == nullptr) {
      return FailFatal(
          StatusError(StatusCode::kInvalidArgument, "err_mask is null"), arena,
          first_error);
    }
    if (const Status timeout = Transaction::CheckThreadStatementTimeout();
        !timeout.ok()) {
      return FailFatal(timeout, arena, first_error);
    }

    const size_t words = BitmapWords(count);
    std::memset(err_mask, 0, words * sizeof(uint64_t));
    if (out->null_bitmap != nullptr) {
      std::memset(out->null_bitmap, 0, words * sizeof(uint64_t));
    }

    // Zero-boxing typed tile fast path for hot pure direct builtins.
    if (info.kind == TileBuiltinKind::kDirect) {
      bool handled = false;
      const uint32_t typed_rc =
          TryExecuteTypedBuiltinTile(id, args, arity, active_mask, count, *out,
                                     err_mask, arena, first_error, &handled);
      if (handled) {
        return typed_rc;
      }
    }

    std::optional<ScopedThreadEvaluationContext> scoped_ctx;
    if (eval_ctx != nullptr) {
      scoped_ctx.emplace(eval_ctx);
    }

    const Schema empty_schema;
    const Row empty_row;
    std::vector<Value> row_args(arity);
    std::vector<Value> struct_values;
    if (info.kind == TileBuiltinKind::kNeedsRowSchema) {
      struct_values.resize(spec->row_schema->ColumnCount());
    }

    // Hoisted reusable AST nodes so fallback evaluation avoids per-row
    // ConstantValue / FunctionCallExpression heap allocations.
    std::shared_ptr<MutableConstantValue> hoisted_arg0;
    std::shared_ptr<MutableConstantValue> hoisted_arg1;
    std::shared_ptr<MutableConstantValue> hoisted_origin;
    std::optional<FunctionCallExpression> hoisted_call;
    // Lazily constructed on the first active row so an all-zero active_mask
    // never parses or fails on a malformed interval literal.
    std::optional<StatusOr<Expression>> cached_const_interval;
    std::optional<int64_t> cached_dyn_amount;
    bool recorded_first_error = false;

    const bool is_time_add_sub =
        id == ScalarFunctionId::kTimeAdd || id == ScalarFunctionId::kTimeSub;
    const bool has_bucket_origin =
        info.kind == TileBuiltinKind::kNeedsIntervalArg &&
        IsTemporalBucket(id) && arity > (const_interval ? 1U : 2U);

    if (info.kind == TileBuiltinKind::kNeedsRowSchema) {
      hoisted_arg0 = std::make_shared<MutableConstantValue>();
      hoisted_call.emplace(fn_name, std::vector<Expression>{hoisted_arg0});
    } else if (info.kind == TileBuiltinKind::kNeedsIntervalArg) {
      hoisted_arg0 = std::make_shared<MutableConstantValue>();
      if (has_bucket_origin) {
        hoisted_origin = std::make_shared<MutableConstantValue>();
      }
      if (!const_interval && is_time_add_sub) {
        hoisted_arg1 = std::make_shared<MutableConstantValue>();
        hoisted_call.emplace(
            fn_name, std::vector<Expression>{
                         hoisted_arg0,
                         FunctionCallExp(
                             "make_interval",
                             {hoisted_arg1, ConstantValueExp(Value(std::string(
                                                spec->interval_unit)))})});
      }
    }

    for (size_t w = 0; w < words; ++w) {
      const uint32_t base = static_cast<uint32_t>(w << kWordsShift);
      const uint32_t len = std::min<uint32_t>(64U, count - base);
      const uint64_t word_mask =
          len == 64U ? ~uint64_t{0} : ((uint64_t{1} << len) - 1U);
      const uint64_t active_word =
          active_mask != nullptr ? (active_mask[w] & word_mask) : word_mask;

      // Scrub inactive lanes without ever reading input columns or evaluating.
      ScrubMaskedLanes(*out, base, (~active_word) & word_mask);
      if (active_word == 0U) {
        continue;
      }

      if (const Status timeout = Transaction::CheckThreadStatementTimeout();
          !timeout.ok()) {
        return FailFatal(timeout, arena, first_error);
      }

      uint64_t pending = active_word;
      while (pending != 0U) {
        const uint32_t bit = static_cast<uint32_t>(std::countr_zero(pending));
        const uint32_t row = base + bit;
        pending &= pending - 1U;

        for (uint32_t a = 0; a < arity; ++a) {
          StatusOr<Value> cell = ReadTileCell(args[a], row);
          if (!cell.HasValue()) {
            return FailFatal(cell.GetStatus(), arena, first_error);
          }
          row_args[a] = cell.MoveValue();
        }

        StatusOr<Value> result = Status(StatusCode::kRuntimeError);
        try {
          if (info.kind == TileBuiltinKind::kNeedsIntervalArg) {
            if (const_interval) {
              if (!cached_const_interval.has_value()) {
                cached_const_interval = MakeIntervalExprChecked(
                    spec->interval_amount, spec->interval_unit,
                    has_raw_interval ? spec->interval_raw_amount : nullptr);
                if (cached_const_interval->HasValue()) {
                  std::vector<Expression> cargs;
                  cargs.reserve(has_bucket_origin ? 3U : 2U);
                  cargs.push_back(hoisted_arg0);
                  cargs.push_back(cached_const_interval->Value());
                  if (has_bucket_origin) {
                    cargs.push_back(hoisted_origin);
                  }
                  hoisted_call.emplace(fn_name, std::move(cargs));
                }
              }
              if (!cached_const_interval->HasValue()) {
                result = cached_const_interval->GetStatus();
              } else {
                hoisted_arg0->Set(std::move(row_args[0]));
                if (has_bucket_origin) {
                  hoisted_origin->Set(std::move(row_args[1]));
                }
                result =
                    eval_ctx != nullptr
                        ? hoisted_call->TryEvaluate(empty_row, empty_schema,
                                                    *eval_ctx)
                        : hoisted_call->TryEvaluate(empty_row, empty_schema);
              }
            } else if (is_time_add_sub) {
              // Delegate dynamic TIME_ADD/TIME_SUB through the hoisted
              // make_interval(amt, unit) AST node so unit validation, NULL
              // propagation, positive UINT64, and INT128 scaling stay exact.
              hoisted_arg0->Set(std::move(row_args[0]));
              hoisted_arg1->Set(std::move(row_args[1]));
              result = eval_ctx != nullptr
                           ? hoisted_call->TryEvaluate(empty_row, empty_schema,
                                                       *eval_ctx)
                           : hoisted_call->TryEvaluate(empty_row, empty_schema);
            } else if (row_args[0].IsNull() || row_args[1].IsNull()) {
              result = Value{};
            } else if (row_args[1].type != ValueType::kInt64 ||
                       row_args[1].IsUnsigned()) {
              result = StatusError(
                  StatusCode::kInvalidArgument,
                  fn_name + " dynamic interval amount must be INT64");
            } else {
              const int64_t amt = row_args[1].value.int_value;
              bool iv_ready =
                  cached_dyn_amount.has_value() && *cached_dyn_amount == amt;
              if (!iv_ready) {
                auto built =
                    MakeIntervalExprChecked(amt, spec->interval_unit, nullptr);
                if (!built.HasValue()) {
                  result = built.GetStatus();
                } else {
                  std::vector<Expression> cargs;
                  cargs.reserve(has_bucket_origin ? 3U : 2U);
                  cargs.push_back(hoisted_arg0);
                  cargs.push_back(built.MoveValue());
                  if (has_bucket_origin) {
                    cargs.push_back(hoisted_origin);
                  }
                  hoisted_call.emplace(fn_name, std::move(cargs));
                  cached_dyn_amount = amt;
                  iv_ready = true;
                }
              }
              if (iv_ready) {
                hoisted_arg0->Set(std::move(row_args[0]));
                if (has_bucket_origin) {
                  hoisted_origin->Set(std::move(row_args[2]));
                }
                result =
                    eval_ctx != nullptr
                        ? hoisted_call->TryEvaluate(empty_row, empty_schema,
                                                    *eval_ctx)
                        : hoisted_call->TryEvaluate(empty_row, empty_schema);
              }
            }
          } else if (info.kind == TileBuiltinKind::kNeedsRowSchema) {
            for (size_t c = 0; c < struct_values.size(); ++c) {
              StatusOr<Value> cell = ReadTileCell(spec->row_cols[c], row);
              if (!cell.HasValue()) {
                return FailFatal(cell.GetStatus(), arena, first_error);
              }
              struct_values[c] = cell.MoveValue();
            }
            const Row full_row(struct_values);
            hoisted_arg0->Set(std::move(row_args[0]));
            result =
                eval_ctx != nullptr
                    ? hoisted_call->TryEvaluate(full_row, *spec->row_schema,
                                                *eval_ctx)
                    : hoisted_call->TryEvaluate(full_row, *spec->row_schema);
          } else {
            result = ExecuteFunctionById(id, fn_name, row_args, eval_ctx);
          }
        } catch (const std::bad_alloc&) {
          return FailFatal(Status(StatusCode::kMemoryLimitExceeded), arena,
                           first_error);
        } catch (const std::exception& e) {
          result = StatusError(StatusCode::kRuntimeError, e.what());
        } catch (...) {
          result = StatusError(StatusCode::kRuntimeError,
                               "unknown exception in builtin tile call");
        }

        if (!result.HasValue()) {
          const Status& st = result.GetStatus();
          if (IsFatalTileStatus(st.GetCode()) || MustAbortEvaluation(st)) {
            return FailFatal(st, arena, first_error);
          }
          RecordRowError(row, st, *out, err_mask, first_error,
                         &recorded_first_error);
          continue;
        }

        const Status write_st =
            WriteTileCell(*out, row, result.MoveValue(), arena);
        if (!write_st.ok()) {
          WriteNullLane(*out, row);
          return FailFatal(write_st, arena, first_error);
        }
      }
    }

    return kTileBuiltinOk;
  } catch (const std::bad_alloc&) {
    return FailFatal(Status(StatusCode::kMemoryLimitExceeded), arena,
                     first_error);
  } catch (const std::exception& e) {
    return FailFatal(StatusError(StatusCode::kRuntimeError, e.what()), arena,
                     first_error);
  } catch (...) {
    return FailFatal(StatusError(StatusCode::kRuntimeError,
                                 "unknown exception in builtin tile call"),
                     arena, first_error);
  }
}

}  // namespace

extern "C" {

uint32_t TinylambCallBuiltinTile(ScalarFunctionId id, const TileColView* args,
                                 uint32_t arity, const uint64_t* active_mask,
                                 uint32_t count, TileColOut* out,
                                 uint64_t* err_mask, LambStageArena* arena,
                                 EvaluationContext* eval_ctx) noexcept {
  return CallBuiltinTileImpl(id, nullptr, args, arity, active_mask, count, out,
                             err_mask, arena, eval_ctx, nullptr);
}

uint32_t TinylambCallBuiltinTileWithSpec(
    ScalarFunctionId id, const TileBuiltinSpec* spec, const TileColView* args,
    uint32_t arity, const uint64_t* active_mask, uint32_t count,
    TileColOut* out, uint64_t* err_mask, LambStageArena* arena,
    EvaluationContext* eval_ctx, Status* first_error) noexcept {
  return CallBuiltinTileImpl(id, spec, args, arity, active_mask, count, out,
                             err_mask, arena, eval_ctx, first_error);
}

}  // extern "C"

}  // namespace tinylamb
