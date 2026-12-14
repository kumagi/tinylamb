/**
 * Copyright 2023 KUMAZAKI Hiroki
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

#ifndef TINYLAMB_VALUE_HPP
#define TINYLAMB_VALUE_HPP

#include <atomic>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <memory>
#include <optional>
#include <type_traits>
#include <utility>
#include <vector>

#include "common/exc_shim.hpp"
#include "common/platform/endian.hpp"
#include "common/serdes.hpp"
#include "common/status_or.hpp"
#include "type/numeric.hpp"
#include "type/value_type.hpp"

namespace tinylamb {
class Encoder;
class Decoder;
struct ArrayPayload;
struct StructPayload;
struct ValuePayload;

// One owner pointer covers either strings or immutable arrays. Scalar
// overwrites may retain this payload until reuse/destruction, independently
// of the Value type tag. String mutation detaches shared storage first.
class OwnedValuePayload {
 public:
  OwnedValuePayload() = default;
  explicit OwnedValuePayload(std::string text);
  OwnedValuePayload(const OwnedValuePayload& other);
  OwnedValuePayload(OwnedValuePayload&& other) noexcept
      : payload_(std::exchange(other.payload_, nullptr)) {}
  OwnedValuePayload& operator=(const OwnedValuePayload& other);
  OwnedValuePayload& operator=(OwnedValuePayload&& other) noexcept {
    if (this != &other) {
      clear();
      payload_ = std::exchange(other.payload_, nullptr);
    }
    return *this;
  }
  OwnedValuePayload& operator=(std::string text);
  ~OwnedValuePayload() { clear(); }
  void clear() noexcept {
    if (payload_ != nullptr) {
      Release();
    }
  }
  [[nodiscard]] bool empty() const;
  [[nodiscard]] uint64_t StringHash(std::string_view text) const;
  // Returns an empty string_view for null or array payloads; callers that must
  // distinguish empty strings from null/array values should inspect Value::type
  // or Array() first.
  operator std::string_view() const;
  bool operator==(std::string_view text) const {
    return std::string_view(*this) == text;
  }
  void assign(std::string_view text);
  std::string& Mutable();
  [[nodiscard]] bool HasRetainedMutableReference() const noexcept;
  // Moves out the underlying string when uniquely owned (references == 1).
  // Shared payloads (references != 1) are never moved or released; Take()
  // returns a copy and leaves the shared payload intact.
  [[nodiscard]] std::string Take();
  void SetArray(std::unique_ptr<ArrayPayload> payload) noexcept;
  [[nodiscard]] ArrayPayload* Array() const noexcept;
  void SetStruct(std::unique_ptr<StructPayload> payload) noexcept;
  [[nodiscard]] StructPayload* Struct() const noexcept;
  [[nodiscard]] size_t RetainedHeapBytes() const noexcept;

 private:
  void Release() noexcept;
  ValuePayload* payload_{nullptr};
};

inline size_t EncodeMemcomparableFormatIntegerTo(char* dst, int64_t in) {
  dst[0] = static_cast<char>(ValueType::kInt64);
  const uint64_t be = htobe64(in);
  std::memcpy(dst + 1, &be, 8);
  dst[1] ^= static_cast<char>(0x80);
  return 9;
}

inline size_t EncodeMemcomparableFormatUint64To(char* dst, uint64_t in) {
  dst[0] = static_cast<char>(6);
  const uint64_t be = htobe64(in);
  std::memcpy(dst + 1, &be, 8);
  return 9;
}

inline size_t EncodeMemcomparableFormatDoubleTo(char* dst, double in) {
  dst[0] = static_cast<char>(ValueType::kDouble);
  if (std::isnan(in)) {
    // Match CompareForOrderBy / Value::TryLess: NULL < NaN < numbers
    // (including -inf). Encoding canonical negative quiet NaN
    // (0xfff8000000000000) via ~bits yields 0x0007ffffffffffff, strictly
    // before -inf (0x000fffffffffffff) and after NULL, and decodes to qNaN.
    in = -std::numeric_limits<double>::quiet_NaN();
    uint64_t bits = 0;
    std::memcpy(&bits, &in, sizeof(bits));
    const uint64_t be = htobe64(~bits);
    std::memcpy(dst + 1, &be, 8);
    return 9;
  }
  uint64_t bits = 0;
  std::memcpy(&bits, &in, sizeof(bits));
  // Deliberate canonicalization: `in < 0` is false for -0.0, so both signed
  // zeros share the +0.0 key image.  Index keys must agree with SQL equality
  // (where -0.0 = +0.0), and value_test.cpp pins this identity; callers that
  // need the bit pattern (rather than the numeric value) must keep the Value.
  const uint64_t code = (in < 0) ? ~bits : (bits | (1ULL << 63));
  const uint64_t be = htobe64(code);
  std::memcpy(dst + 1, &be, 8);
  return 9;
}

enum class UnaryOperation : uint8_t {
  kIsNull,
  kIsNotNull,
  kIsTrue,
  kIsNotTrue,
  kIsFalse,
  kIsNotFalse,
  kNot,
  kMinus,
  kBitwiseNot,
};

enum class AggregationType : uint8_t {
  kCount,
  kSum,
  kAvg,
  kMin,
  kMax,
  kLogicalAnd,
  kLogicalOr,
  kArrayAgg,
  kStringAgg,
  kCountIf,
  // Returns an arbitrary input value (not a statistical aggregate).
  kAnyValue,
  kVarSamp,
  kVarPop,
  kStddevSamp,
  kStddevPop,
  kCovarSamp,
  kCovarPop,
  kCorr,
  // Approximate / sketching aggregates.
  kApproxQuantiles,
  kBitAnd,
  kBitOr,
  kBitXor,
  kArrayConcatAgg,
  kElementwiseSum,
  kElementwiseAvg,
  kApproxTopCount,
  kApproxTopSum,
  kHllInit,
  kHllMerge,
  kHllMergePartial,
  kKllInitInt64,
  kKllInitUint64,
  kKllInitDouble,
  kKllMergePartial,
  kPercentileCont,
  kPercentileDisc,
  kApproxCountDistinct,
  // MODE: most frequent non-NULL value (hash-count accumulation).
  kMode,
  // Linear regression aggregates over paired (y, x) inputs; all share the
  // COVAR/CORR long-double partial sums, y as the child and x as the
  // trailing argument.
  kRegrSlope,
  kRegrIntercept,
  kRegrCount,
  kRegrR2,
  kRegrAvgX,
  kRegrAvgY,
  kRegrSxx,
  kRegrSyy,
  kRegrSxy,
};

bool IsStatisticalAggregate(AggregationType type);
bool IsSketchAggregate(AggregationType type);
// P461/501: single source of truth for aggregate result-type declarations
// (see value.cpp).  std::nullopt = result type follows the child expression.
std::optional<ValueType> CanonicalAggregateResultKind(AggregationType type);
bool IsExtendedAggregate(AggregationType type);
// Two-input statistical aggregates (COVAR_*/CORR/REGR_*): the child is y,
// the single trailing argument is x, and rows where either side is NULL are
// skipped.
bool IsTwoInputStatAggregate(AggregationType type);

// SWAR space-presence scan for the string comparison fast paths below: they
// run once per candidate-unequal string pair, where a memchr call per side
// shows up in profiles; a 4-byte-at-a-time branchless byte-equality test
// stays inline and short.
inline bool ViewContainsSpace(std::string_view s) noexcept {
  const char* p = s.data();
  const size_t n = s.size();
  size_t i = 0;
  for (; i + 4 <= n; i += 4) {
    uint32_t chunk = 0;
    std::memcpy(&chunk, p + i, 4);
    const uint32_t marked = chunk ^ 0x20202020U;
    if (((marked - 0x01010101U) & ~marked & 0x80808080U) != 0U) {
      return true;
    }
  }
  for (; i < n; ++i) {
    if (p[i] == ' ') {
      return true;
    }
  }
  return false;
}

std::string ToString(AggregationType type);
inline std::ostream& operator<<(std::ostream& o, const AggregationType& at) {
  o << ToString(at);
  return o;
}

std::string ToString(UnaryOperation type);
inline std::ostream& operator<<(std::ostream& o, const UnaryOperation& uo) {
  o << ToString(uo);
  return o;
}

class Value {
 public:
  Value() = default;
  explicit Value(int int_val);
  explicit Value(int64_t int_val);
  explicit Value(std::string&& str_val);
  explicit Value(double double_value);
  [[nodiscard]] static StatusOr<Value> TryDate(std::string_view date);
  // EXC-SHIM: deprecated throwing wrapper (common/exc_shim.hpp).
  [[nodiscard]] static Value Date(std::string_view date) {
    return ExcShimUnwrap(TryDate(date), "Value::Date");
  }
  [[nodiscard]] static Value DateFromDays(int64_t days);
  [[nodiscard]] static Value Array(std::vector<Value> elements,
                                   std::string element_sql_type);
  [[nodiscard]] static Value Struct(
      std::vector<std::pair<std::string, Value>> fields);
  [[nodiscard]] static Value Numeric(Numeric128 v);
  [[nodiscard]] static Value Bytes(std::string bytes);
  [[nodiscard]] static Value Bytes(std::string_view bytes);
  [[nodiscard]] static Value Bytes(const char* bytes) {
    return Bytes(std::string_view(bytes));
  }
  [[nodiscard]] int64_t DateDays() const;
  [[nodiscard]] bool IsArray() const { return type == ValueType::kArray; }
  [[nodiscard]] bool IsStruct() const { return type == ValueType::kStruct; }
  [[nodiscard]] bool IsNumeric() const { return type == ValueType::kNumeric; }
  [[nodiscard]] bool IsBytes() const {
    return type == ValueType::kBytes && collation_ != 5;
  }
  [[nodiscard]] bool IsVector() const {
    return type == ValueType::kBytes && collation_ == 5;
  }
  void SetVector() {
    if (type == ValueType::kBytes) {
      collation_ = 5;
    }
  }
  [[nodiscard]] static Value VectorFromPayload(std::string_view payload) {
    Value v = Bytes(payload);
    v.SetVector();
    return v;
  }
  [[nodiscard]] const std::vector<Value>& ArrayElements() const;
  [[nodiscard]] const std::string& ArrayElementSqlType() const;
  [[nodiscard]] const std::vector<std::pair<std::string, Value>>& StructFields()
      const;
  // The copy/move quartet below keeps scalars (kNull/kInt64/kDouble/kDate) on
  // a straight-line fast path: scalar payloads carry no heap state, so only
  // value/type/collation move.  The heap paths (VarChar/Bytes/Array/Struct)
  // live in noinline cold functions in value.cpp -- hot scan/fold callers
  // exhaust their inliner budget long before reaching these, and an
  // out-of-line scalar assign showed up as a top profile entry on
  // multi-million-row aggregate folds.  A scalar overwrite leaves any stale
  // owned_data payload in place: it stays unreachable behind the type tag
  // (bounded to one old payload per slot) and the implicit destructor releases
  // it.
#define TINYLAMB_VALUE_SCALAR(t)                             \
  ((t) != ValueType::kVarChar && (t) != ValueType::kBytes && \
   (t) != ValueType::kArray && (t) != ValueType::kStruct)
  [[gnu::always_inline]] Value(const Value& o) : value(o.value), type(o.type) {
    if (TINYLAMB_VALUE_SCALAR(type)) [[likely]] {
      collation_ = o.collation_;
      return;
    }
    InitCopySlow(o);
  }
  // NOLINTNEXTLINE(performance-noexcept-move-constructor) out-of-line varchar
  // move may allocate
  [[gnu::always_inline]] Value(Value&& o) noexcept
      : value(o.value), type(o.type) {
    if (TINYLAMB_VALUE_SCALAR(type)) [[likely]] {
      collation_ = o.collation_;
      o.type = ValueType::kNull;
      return;
    }
    InitMoveSlow(o);
  }

  template <typename I>
  explicit Value(I val)
    requires(std::is_integral_v<I>)
      : type(ValueType::kInt64) {
    value.int_value = static_cast<int64_t>(val);
  }
  [[gnu::always_inline]] Value& operator=(const Value& rhs) {
    if (this == &rhs) [[unlikely]] {
      return *this;
    }
    const ValueType copied = rhs.type;
    if (TINYLAMB_VALUE_SCALAR(copied)) [[likely]] {
      type = copied;
      value = rhs.value;
      collation_ = rhs.collation_;
      return *this;
    }
    CopyAssignSlow(rhs);
    return *this;
  }
  // NOLINTNEXTLINE(performance-noexcept-move-constructor) out-of-line varchar
  // move may allocate
  [[gnu::always_inline]] Value& operator=(Value&& o) noexcept {
    if (this == &o) [[unlikely]] {
      return *this;
    }
    const ValueType moved = o.type;
    if (TINYLAMB_VALUE_SCALAR(moved)) [[likely]] {
      type = moved;
      value = o.value;
      collation_ = o.collation_;
      o.type = ValueType::kNull;
      return *this;
    }
    MoveAssignSlow(o);
    return *this;
  }
#undef TINYLAMB_VALUE_SCALAR
  ~Value() = default;

 private:
  // Cold halves of the quartet (defined out-of-line in value.cpp): keeping
  // the heap branches out of the always_inline header bodies is what makes
  // every hot call site a straight-line scalar move.
  void InitCopySlow(const Value& o);
  void InitMoveSlow(Value& o);
  Value& CopyAssignSlow(const Value& rhs);
  Value& MoveAssignSlow(Value& o);

 public:
  [[nodiscard]] bool Truthy() const;

  [[nodiscard]] size_t Size() const;
  // True when this value's image fits the inline on-disk widths (VARCHAR/BYTES
  // length is prefixed with bin_size_t).  Row::CheckSerializable applies it per
  // column.
  [[nodiscard]] Status CheckSerializable() const;
  // Logical persistence check allowing top-level BYTES and non-interval
  // VARCHAR values up to kMaxOutOfLineValueBytes (64 MiB) for out-of-line
  // storage, while keeping inline limits for all other types and nested values.
  [[nodiscard]] Status CheckLogicalSerializable() const;
  // Maximum supported ARRAY nesting depth. All persistence/read paths
  // (row page, spill, memcomparable) must agree; writing deeper is rejected.
  static constexpr size_t kMaxArrayNestingDepth = 32;
  [[nodiscard]] Status CheckSerializableWithDepth(size_t depth) const;

  // Read/Write without type info.  Serialize assumes a value whose payload
  // fits the on-disk width (see Row::CheckSerializable); the typed
  // read/skip paths report corrupt or mistyped streams as Status.
  size_t Serialize(char* dst) const;
  [[nodiscard]] StatusOr<size_t> TryDeserialize(const char* src,
                                                ValueType as_type);
  // Hot path (row decode): fill this Value directly from `src` without the
  // StatusOr/optional machinery on the success path.  Returns bytes consumed,
  // or 0 with *out_status set on error (this Value is then partially filled;
  // callers discard the row).  Identical stream semantics to TryDeserialize.
  size_t DeserializeInto(const char* src, ValueType as_type,
                         Status* out_status);
  // EXC-SHIM: deprecated throwing wrapper (common/exc_shim.hpp).
  size_t Deserialize(const char* src, ValueType as_type) {
    return ExcShimUnwrap(TryDeserialize(src, as_type), "Value::Deserialize");
  }
  // Advance past a serialized value without constructing it (projection skip).
  [[nodiscard]] static StatusOr<size_t> TrySkipSerialized(const char* src,
                                                          ValueType as_type);
  // Hot path (row decode): TrySkipSerialized without StatusOr machinery.
  // Returns bytes consumed, or 0 with *out_status set on error.
  static size_t SkipSerializedInto(const char* src, ValueType as_type,
                                   Status* out_status);
  // EXC-SHIM: deprecated throwing wrapper (common/exc_shim.hpp).
  [[nodiscard]] static size_t SkipSerialized(const char* src,
                                             ValueType as_type) {
    return ExcShimUnwrap(TrySkipSerialized(src, as_type),
                         "Value::SkipSerialized");
  }

  [[nodiscard]] StatusOr<std::string> TryEncodeMemcomparableFormat() const;
  // EXC-SHIM: deprecated throwing wrapper (common/exc_shim.hpp).
  [[nodiscard]] std::string EncodeMemcomparableFormat() const {
    return ExcShimUnwrap(TryEncodeMemcomparableFormat(),
                         "Value::EncodeMemcomparableFormat");
  }
  size_t EncodeMemcomparableFormatTo(char* dst) const;
  static size_t DecodeMemcomparableFormatBounded(const char* src, size_t avail);
  // Decodes one self-delimiting chunk from the (possibly NUL-containing)
  // buffer and returns the number of bytes consumed.  Errors on truncation.
  [[nodiscard]] StatusOr<size_t> TryDecodeMemcomparableFormat(
      std::string_view src);
  // EXC-SHIM: deprecated throwing wrapper (common/exc_shim.hpp).
  size_t DecodeMemcomparableFormat(std::string_view src) {
    return ExcShimUnwrap(TryDecodeMemcomparableFormat(src),
                         "Value::DecodeMemcomparableFormat");
  }

  // Hot path: the homogeneous scalar cases (the ones scan filters, join keys
  // and group keys hammer) resolve inline; Null/VarChar/Array tail into
  // EqualsSlow.
  bool operator==(const Value& rhs) const {
    if (type != rhs.type) [[unlikely]] {
      if (type == ValueType::kNumeric || rhs.type == ValueType::kNumeric ||
          (type == ValueType::kInt64 && rhs.type == ValueType::kDouble) ||
          (type == ValueType::kDouble && rhs.type == ValueType::kInt64)) {
        return EqualsSlow(rhs);
      }
      return false;
    }
    switch (type) {
      case ValueType::kInt64:
        if (IsUnsigned() != rhs.IsUnsigned()) [[unlikely]] {
          break;
        }
        return value.int_value == rhs.value.int_value;
      case ValueType::kDate:
        return value.int_value == rhs.value.int_value;
      case ValueType::kDouble: {
        const double l = value.double_value;
        const double r = rhs.value.double_value;
        if (l == r) {
          return true;
        }
        // Exact equality canonicalized like std::hash<Value>: every NaN
        // compares equal to every other NaN; -0.0 equals +0.0 via ==.
        return std::isnan(l) && std::isnan(r);
      }
      case ValueType::kNumeric:
        return Numeric128::Compare(value.numeric_value,
                                   rhs.value.numeric_value) == 0;
      case ValueType::kVarChar: {
        if (IsInterval() || rhs.IsInterval()) {
          break;
        }
        return value.varchar_value == rhs.value.varchar_value;
      }
      case ValueType::kBytes:
        if (IsVector() != rhs.IsVector()) {
          return false;
        }
        return value.varchar_value == rhs.value.varchar_value;
      default:
        break;
    }
    return EqualsSlow(rhs);
  }
  [[nodiscard]] bool EqualsSlow(const Value& rhs) const;
  bool operator!=(const Value& rhs) const { return !operator==(rhs); }
  [[nodiscard]] StatusOr<bool> TryLess(const Value& rhs) const;
  [[nodiscard]] StatusOr<bool> TryGreater(const Value& rhs) const;
  // Hot path: homogeneous scalar ordering (statistics tracking, sort keys)
  // resolves inline for the numerically ordered tags; mismatched types, NULLs,
  // unsigned tags, VARCHAR (its canonical order needs collation/ENUM rank),
  // interval-shaped strings and arrays tail into LessSlow.
  // Note: homogeneous kDouble intentionally uses IEEE 754 `<` (NaN compares
  // false against everything, pinned by OrderingOperators_AreConsistentForNaN);
  // callers needing a strict weak ordering over doubles including NaN must use
  // CompareForOrderBy (which orders NULL < NaN < numbers) or TryLess for
  // non-NULL homogeneous operands (NaN < numbers; returns kInvalidArgument on
  // NULL).
  bool operator<(const Value& rhs) const {
    if (type == rhs.type) [[likely]] {
      switch (type) {
        case ValueType::kInt64:
          if (IsUnsigned() || rhs.IsUnsigned()) [[unlikely]] {
            break;
          }
          return value.int_value < rhs.value.int_value;
        case ValueType::kDate:
          return value.int_value < rhs.value.int_value;
        case ValueType::kDouble:
          return value.double_value < rhs.value.double_value;
        case ValueType::kNumeric:
          return Numeric128::Compare(value.numeric_value,
                                     rhs.value.numeric_value) < 0;
        case ValueType::kVarChar: {
          // TYPE-07 fast inline path: untagged plain VARCHARs compare directly
          // in raw byte order in production unless compliance synthetic ENUM
          // ordering is explicitly enabled for tests/compliance suites.
          if (collation_ == 0 && rhs.collation_ == 0 &&
              !ComplianceEnumOrderingEnabled()) [[likely]] {
            return value.varchar_value < rhs.value.varchar_value;
          }
          break;
        }
        case ValueType::kBytes:
          if (IsVector() != rhs.IsVector()) {
            break;
          }
          return value.varchar_value < rhs.value.varchar_value;
        default:
          break;
      }
    }
    return LessSlow(rhs);
  }
  [[nodiscard]] bool LessSlow(const Value& rhs) const;
  // EXC-SHIM: deprecated throwing wrappers (common/exc_shim.hpp).
  // T3269: `a > b` is by definition `b < a`. Homogeneous kDouble intentionally
  // keeps IEEE 754 NaN semantics (both `<` and `>` return false for NaN, see
  // below), while all other tag combinations mirror TryLess/TryGreater.
  bool operator>(const Value& rhs) const { return rhs.operator<(*this); }
  // Derived from < and == (not from negating >) so that NaN, which compares
  // false against everything in both < and >, stays consistent: the old
  // `!(a > b)` form made `NaN <= x` true while `NaN < x` and `NaN == x` were
  // both false.
  bool operator<=(const Value& rhs) const {
    if (type == ValueType::kVarChar && rhs.type == ValueType::kVarChar &&
        (Collation() != 0 || rhs.Collation() != 0) && !IsInterval() &&
        !rhs.IsInterval() && !IsJson() && !rhs.IsJson()) {
      return CompareCollatedString(rhs) <= 0;
    }
    return operator<(rhs) || operator==(rhs);
  }
  bool operator>=(const Value& rhs) const { return rhs.operator<=(*this); }

  // Arithmetic and bitwise evaluation with SQL semantics: type mismatches,
  // integer overflow and division by zero surface as Status instead of
  // exceptions.
  [[nodiscard]] StatusOr<Value> TryArithmetic(const Value& rhs,
                                              BinaryOperation op) const;

  // EXC-SHIM: deprecated throwing wrappers (common/exc_shim.hpp).
  Value operator+(const Value& rhs) const {
    return ExcShimUnwrap(TryArithmetic(rhs, BinaryOperation::kAdd),
                         "Value::operator+");
  }
  Value operator-(const Value& rhs) const {
    return ExcShimUnwrap(TryArithmetic(rhs, BinaryOperation::kSubtract),
                         "Value::operator-");
  }
  Value operator*(const Value& rhs) const {
    return ExcShimUnwrap(TryArithmetic(rhs, BinaryOperation::kMultiply),
                         "Value::operator*");
  }
  Value operator/(const Value& rhs) const {
    return ExcShimUnwrap(TryArithmetic(rhs, BinaryOperation::kDivide),
                         "Value::operator/");
  }
  Value operator%(const Value& rhs) const {
    return ExcShimUnwrap(TryArithmetic(rhs, BinaryOperation::kModulo),
                         "Value::operator%");
  }
  Value operator&(const Value& rhs) const {
    return ExcShimUnwrap(TryArithmetic(rhs, BinaryOperation::kAnd),
                         "Value::operator&");
  }
  Value operator|(const Value& rhs) const {
    return ExcShimUnwrap(TryArithmetic(rhs, BinaryOperation::kOr),
                         "Value::operator|");
  }
  Value operator^(const Value& rhs) const {
    return ExcShimUnwrap(TryArithmetic(rhs, BinaryOperation::kXor),
                         "Value::operator^");
  }

  [[nodiscard]] std::string AsString() const;
  // T1320: reads a kInt64 payload only. DATE used to flow through here and
  // silently return its day count — a different SQL domain than the name
  // promised; use AsDateDays() (or DateDays()) for DATE values.
  [[nodiscard]] int64_t AsInt64() const {
    if (type != ValueType::kInt64) {
      ThrowAsInt64();
    }
    return value.int_value;
  }
  // Day-count accessor for the DATE domain (and raw int64 pass-through for
  // callers holding already-lowered keys).
  [[nodiscard]] int64_t AsDateDays() const {
    if (type != ValueType::kInt64 && type != ValueType::kDate) {
      ThrowAsInt64();
    }
    return value.int_value;
  }
  [[nodiscard]] double AsDouble() const {
    if (type != ValueType::kDouble) {
      ThrowAsDouble();
    }
    return value.double_value;
  }
  [[nodiscard]] Numeric128 AsNumeric() const {
    if (type != ValueType::kNumeric) {
      ThrowAsNumeric();
    }
    return value.numeric_value;
  }
  [[nodiscard]] std::string_view AsStringView() const {
    if (type != ValueType::kVarChar) {
      ThrowAsStringView();
    }
    return value.varchar_value;
  }
  [[nodiscard]] std::string_view AsBytesView() const {
    if (type != ValueType::kBytes) {
      ThrowAsStringView();
    }
    return value.varchar_value;
  }
  [[nodiscard]] std::string_view RawBytesView() const {
    if (type != ValueType::kVarChar && type != ValueType::kBytes) {
      ThrowAsStringView();
    }
    return value.varchar_value;
  }
  [[noreturn]] static void ThrowAsInt64();
  [[noreturn]] static void ThrowAsDouble();
  [[noreturn]] static void ThrowAsNumeric();
  [[noreturn]] static void ThrowAsStringView();
  friend std::ostream& operator<<(std::ostream& o, const Value& v);

  // Three-way comparison with SQL ORDER BY semantics among non-NULL values:
  // NULL orders below everything, NaN orders directly above NULL and below
  // every other number, and cross-type or unordered operands fall back to a
  // deterministic total order instead of throwing.
  // Returns a negative value when a sorts before b, zero when equal under the
  // ordering, positive when a sorts after b.
  friend int CompareForOrderBy(const Value& a, const Value& b);

  // Read/Write with type info.
  friend Encoder& operator<<(Encoder& a, const Value& v);
  friend Decoder& operator>>(Decoder& e, Value& v);

  [[nodiscard]] bool IsNull() const { return type == ValueType::kNull; }

  void SetNull() {
    owned_data.clear();
    type = ValueType::kNull;
    collation_ = 0;
  }
  void SetInt64(int64_t v) {
    owned_data.clear();
    type = ValueType::kInt64;
    value.int_value = v;
    collation_ = 0;
  }
  void SetDouble(double d) {
    owned_data.clear();
    type = ValueType::kDouble;
    value.double_value = d;
    collation_ = 0;
  }
  void SetNumeric(Numeric128 v) {
    owned_data.clear();
    type = ValueType::kNumeric;
    value.numeric_value = v;
    collation_ = 0;
  }
  void SetString(std::string&& s) {
    owned_data = std::move(s);
    type = ValueType::kVarChar;
    value.varchar_value = owned_data;
    collation_ = 0;
  }
  void SetBytes(std::string&& b) {
    owned_data = std::move(b);
    type = ValueType::kBytes;
    value.varchar_value = owned_data;
    collation_ = 0;
  }
  // T1320: deep-copies `s` into this value's owned storage (the old name
  // suggested a zero-copy view; CopyFromStringView says what runs). The
  // paired AsStringView() really is non-owning.
  void CopyFromStringView(std::string_view s) {
    owned_data.assign(s);
    type = ValueType::kVarChar;
    value.varchar_value = owned_data;
    collation_ = 0;
  }
  void CopyFromBytesView(std::string_view b) {
    owned_data.assign(b);
    type = ValueType::kBytes;
    value.varchar_value = owned_data;
    collation_ = 0;
  }
  // Transfer the visible string bytes and leave this value NULL.
  [[nodiscard]] std::string MoveString();

  // Collation attachment (COLLATE(value, spec)).  0 = none, 1 = 'binary',
  // 2 = case-insensitive ('und:ci' style).  The tag survives Encoder/Decoder
  // and row-page serialization; memcomparable key images carry no collation
  // tag and decode with collation 0.
  // The generic Value comparison paths (TryLess/TryGreater ->
  // CompareWithCollation, and LessSlow/operator<) DO fold case when either
  // side carries the case-insensitive tag; explicit call sites (join keys,
  // ORDER BY, set ops via EqualUnderCollation in type/collation.cpp) resolve
  // the same collation contract themselves. std::hash<Value> matches
  // operator==: it consults the tag for interval-shaped VARCHARs and hashes
  // all other VARCHARs by raw bytes regardless of collation tag so equal
  // Values always produce the same hash. Call sites using EqualUnderCollation
  // must fold (HashFoldedForCollation) or canonicalize via
  // CanonicalDistinctValue before hashing.
  [[nodiscard]] uint8_t Collation() const { return collation_; }
  [[nodiscard]] static constexpr bool IsValidTagForType(
      ValueType value_type, uint8_t collation) noexcept {
    if (collation == 0) {
      return true;
    }
    if (collation > 5) {
      return false;
    }
    switch (value_type) {
      case ValueType::kNull:
        // Stream codecs preserve the wire tag across round-trips while NULL
        // accessors (IsUnsigned/CollationOf/IsInterval/IsJson) ignore it.
        return true;
      case ValueType::kInt64:
        return collation == 3 || collation == 4;
      case ValueType::kVarChar:
        return collation == 1 || collation == 2 || collation == 4 ||
               collation == 5;
      case ValueType::kBytes:
        return collation == 5;
      case ValueType::kArray:
      case ValueType::kStruct:
        return collation <= 2;
      case ValueType::kDate:
      case ValueType::kDouble:
      case ValueType::kNumeric:
        return false;
    }
    return false;
  }

  // Reject unknown or type-incompatible tags without changing the existing
  // value.
  bool SetCollation(uint8_t collation) {
    if (!IsValidTagForType(type, collation)) {
      return false;
    }
    collation_ = collation;
    return true;
  }
  [[nodiscard]] bool IsCaseInsensitive() const { return collation_ == 2; }
  // UINT64 values share the INT64 storage representation, so retain their
  // SQL signedness in the otherwise-unused collation tag.  This lets joins
  // and comparisons distinguish UINT64(2^64-1) from INT64(-1).
  [[nodiscard]] bool IsUnsigned() const {
    // The tag is also restored on NULLs decoded from older spill streams;
    // require an INT64 payload so another type's tag 3 never masquerades as
    // UINT64 (and NULL never becomes a tagged number).
    return type == ValueType::kInt64 && collation_ == 3;
  }
  // Hot path: tag in place (WithUnsigned copies the whole value).
  // Only kInt64 payloads carry the UINT64 tag; ignoring other types avoids
  // tagging NULL or clobbering VARCHAR collation / interval tags.
  void SetUnsigned() {
    if (type != ValueType::kInt64) {
      return;
    }
    collation_ = 3;
  }
  [[nodiscard]] Value WithUnsigned() const {
    Value copy = *this;
    copy.SetUnsigned();
    return copy;
  }
  [[nodiscard]] bool IsInterval() const {
    return type == ValueType::kVarChar && collation_ == 4;
  }
  void SetInterval() {
    if (type != ValueType::kVarChar) {
      return;
    }
    collation_ = 4;
  }
  [[nodiscard]] Value WithInterval() const {
    Value copy = *this;
    copy.SetInterval();
    return copy;
  }
  [[nodiscard]] bool IsJson() const {
    return type == ValueType::kVarChar && collation_ == 5;
  }
  void SetJson() {
    if (type != ValueType::kVarChar) {
      return;
    }
    collation_ = 5;
  }
  [[nodiscard]] Value WithJson() const {
    Value copy = *this;
    copy.SetJson();
    return copy;
  }
  [[nodiscard]] Value WithCollation(uint8_t collation) const {
    Value copy = *this;
    // Leave NULL untagged so collation metadata only rides on non-NULL values
    // and NULL comparisons/hashing stay independent of tag bits.
    if (copy.type != ValueType::kNull) {
      copy.SetCollation(collation);
    }
    return copy;
  }

  // TYPE-01: Compact 17-byte data-size storage (`dsize == 17`) so
  // `[[no_unique_address]]` packs `type` (offset 17) and `collation_` (offset
  // 18) into the 7 bytes of Numeric128 tail padding, shrinking `sizeof(Value)`
  // from 40B to 32B (exact two values per 64B cache line) while keeping
  // `v.value.numeric_value` source-compatible via a zero-size
  // pointer-interconvertible proxy.
  struct ValueStorage {
    struct NumericBits {
      int64_t hi;
      uint64_t lo;
    };
    struct NumericValueProxy {
      [[nodiscard]] const ValueStorage* Owner() const noexcept;
      [[nodiscard]] ValueStorage* Owner() noexcept;

      [[nodiscard]] Numeric128 Load() const noexcept {
        const ValueStorage* s = Owner();
        return Numeric128::FromRaw(s->numeric_bits.hi, s->numeric_bits.lo,
                                   s->numeric_scale);
      }
      // Implicit conversion preserves existing callers passing
      // `v.value.numeric_value` directly to Numeric128 APIs and ternaries.
      // NOLINTNEXTLINE(google-explicit-constructor)
      operator Numeric128() const noexcept { return Load(); }

      NumericValueProxy& operator=(Numeric128 v) noexcept {
        ValueStorage* s = Owner();
        s->numeric_bits.hi = v.RawHi();
        s->numeric_bits.lo = v.RawLo();
        s->numeric_scale = v.Scale();
        return *this;
      }
      NumericValueProxy& operator=(const NumericValueProxy& o) noexcept {
        return (*this = o.Load());
      }

      [[nodiscard]] int64_t RawHi() const noexcept {
        return Owner()->numeric_bits.hi;
      }
      [[nodiscard]] uint64_t RawLo() const noexcept {
        return Owner()->numeric_bits.lo;
      }
      [[nodiscard]] uint8_t Scale() const noexcept {
        return Owner()->numeric_scale;
      }
      [[nodiscard]] bool IsZero() const noexcept { return Load().IsZero(); }
      [[nodiscard]] bool IsNegative() const noexcept {
        return Load().IsNegative();
      }
      [[nodiscard]] int Sign() const noexcept { return Load().Sign(); }
      [[nodiscard]] uint64_t Hash() const noexcept { return Load().Hash(); }
      [[nodiscard]] double ToDouble() const { return Load().ToDouble(); }
      [[nodiscard]] std::string ToString() const { return Load().ToString(); }
      [[nodiscard]] std::string ToPgText() const { return Load().ToPgText(); }
      [[nodiscard]] std::string ToPgBinary() const {
        return Load().ToPgBinary();
      }
      [[nodiscard]] StatusOr<int64_t> TryToInt64() const {
        return Load().TryToInt64();
      }
      [[nodiscard]] std::optional<int64_t> TryToExactInt64() const noexcept {
        return Load().TryToExactInt64();
      }
      [[nodiscard]] std::optional<uint64_t> TryToExactUint64() const noexcept {
        return Load().TryToExactUint64();
      }
      [[nodiscard]] StatusOr<Numeric128> Rescale(uint8_t precision,
                                                 uint8_t scale) const {
        return Load().Rescale(precision, scale);
      }
      [[nodiscard]] StatusOr<Numeric128> Negate() const {
        return Load().Negate();
      }
      [[nodiscard]] StatusOr<Numeric128> Abs() const { return Load().Abs(); }
      [[nodiscard]] StatusOr<Numeric128> Floor() const {
        return Load().Floor();
      }
      [[nodiscard]] StatusOr<Numeric128> Ceil() const { return Load().Ceil(); }
      [[nodiscard]] StatusOr<Numeric128> Trunc(int64_t digits = 0) const {
        return Load().Trunc(digits);
      }
      [[nodiscard]] StatusOr<Numeric128> Round(int64_t digits = 0) const {
        return Load().Round(digits);
      }
      [[nodiscard]] int CompareWithInt64(int64_t v) const noexcept {
        return Load().CompareWithInt64(v);
      }
      [[nodiscard]] int CompareWithUint64(uint64_t v) const noexcept {
        return Load().CompareWithUint64(v);
      }
      [[nodiscard]] int CompareWithDouble(double d) const noexcept {
        return Load().CompareWithDouble(d);
      }
      void Serialize(std::string* out) const { Load().Serialize(out); }
      void SerializeTo(char* dst) const noexcept { Load().SerializeTo(dst); }
      void AppendMemcomparable(std::string* out) const {
        Load().AppendMemcomparable(out);
      }
      [[nodiscard]] bool operator==(const Numeric128& rhs) const noexcept {
        return Load() == rhs;
      }
      [[nodiscard]] bool operator==(
          const NumericValueProxy& rhs) const noexcept {
        return Load() == rhs.Load();
      }
      [[nodiscard]] std::strong_ordering operator<=>(
          const Numeric128& rhs) const noexcept {
        return Load() <=> rhs;
      }
      [[nodiscard]] std::strong_ordering operator<=>(
          const NumericValueProxy& rhs) const noexcept {
        return Load() <=> rhs.Load();
      }
      friend std::ostream& operator<<(std::ostream& os,
                                      const NumericValueProxy& p) {
        return os << p.Load();
      }
    };

    // First member of standard-layout ValueStorage -> offset 0 guaranteed.
    [[no_unique_address]] NumericValueProxy numeric_value{};
    union {
      int64_t int_value;
      std::string_view varchar_value;
      double double_value;
      NumericBits numeric_bits;
    };
    uint8_t numeric_scale{0};

    constexpr ValueStorage() noexcept : numeric_bits{0, 0}, numeric_scale(0) {}
    // Explicitly copy only the 17 active bytes (16B union + 1B scale) so
    // assigning `value = rhs.value` never overwrites `type`/`collation_`
    // packed into bytes 17..23 via `[[no_unique_address]]`.
    ValueStorage(const ValueStorage& o) noexcept {
      std::memcpy(&numeric_bits, &o.numeric_bits, sizeof(NumericBits));
      numeric_scale = o.numeric_scale;
    }
    ValueStorage& operator=(const ValueStorage& o) noexcept {
      std::memcpy(&numeric_bits, &o.numeric_bits, sizeof(NumericBits));
      numeric_scale = o.numeric_scale;
      return *this;
    }
  };

  [[no_unique_address]] ValueStorage value{};
  ValueType type{ValueType::kNull};

  [[nodiscard]] static bool ComplianceEnumOrderingEnabled() noexcept {
    return compliance_enum_ordering_.load(std::memory_order_relaxed);
  }
  static void SetComplianceEnumOrderingEnabled(bool enabled) noexcept {
    compliance_enum_ordering_.store(enabled, std::memory_order_release);
  }

 private:
  inline static std::atomic<bool> compliance_enum_ordering_{false};
  [[nodiscard]] int CompareCollatedString(const Value& rhs) const;

  // Pack both tags into ValueStorage's tail padding (bytes 17..18).
  uint8_t collation_{0};

 public:
  OwnedValuePayload owned_data;
};

static_assert(std::is_standard_layout_v<Value::ValueStorage>);
static_assert(sizeof(Value) <= 32,
              "Value must stay <= 32 bytes (two per 64B cache line)");

inline const Value::ValueStorage*
Value::ValueStorage::NumericValueProxy::Owner() const noexcept {
  return reinterpret_cast<const ValueStorage*>(
      reinterpret_cast<const char*>(this) -
      offsetof(ValueStorage, numeric_value));
}

inline Value::ValueStorage*
Value::ValueStorage::NumericValueProxy::Owner() noexcept {
  return reinterpret_cast<ValueStorage*>(reinterpret_cast<char*>(this) -
                                         offsetof(ValueStorage, numeric_value));
}

}  // namespace tinylamb

namespace tinylamb {

// Shortest round-trip text for a DOUBLE ("17.5", "0.1", "inf", "nan").
// Shared by struct/JSON encoders so nested values render like the
// compliance goldens instead of fixed-precision "%f" output.
[[nodiscard]] std::string FormatDoubleShortest(double value);

}  // namespace tinylamb

template <>
class std::hash<tinylamb::Value> {
 public:
  uint64_t operator()(const tinylamb::Value& v) const;
};

#endif  // TINYLAMB_VALUE_HPP
