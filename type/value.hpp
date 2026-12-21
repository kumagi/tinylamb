/** Copyright 2023 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#ifndef TINYLAMB_VALUE_HPP
#define TINYLAMB_VALUE_HPP

#include <atomic>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <limits>
#include <memory>
#include <optional>
#include <type_traits>
#include <utility>
#include <vector>

#include "common/exc_shim.hpp"
#include "common/platform/endian.hpp"
#include "common/serdes.hpp"
#include "common/status_or.hpp"
#include "common/value_type.hpp"
#include "type/date.hpp"
#include "type/interval.hpp"
#include "type/numeric.hpp"

namespace tinylamb {
class Encoder;
class Decoder;
struct ArrayPayload;
struct IntervalPayload;
struct StructPayload;
struct ValuePayload;

// Shared owner for strings, immutable arrays, or structs. Scalar overwrites may
// retain a stale payload until reuse/destruction independently of Value::type.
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
  // Returns "" for null or container payloads.
  operator std::string_view() const;
  bool operator==(std::string_view text) const {
    return std::string_view(*this) == text;
  }
  void assign(std::string_view text);
  std::string& Mutable();
  [[nodiscard]] bool HasRetainedMutableReference() const noexcept;
  // Moves out uniquely owned string; copies if shared.
  [[nodiscard]] std::string Take();
  void SetArray(std::unique_ptr<ArrayPayload> payload) noexcept;
  [[nodiscard]] ArrayPayload* Array() const noexcept;
  void SetStruct(std::unique_ptr<StructPayload> payload) noexcept;
  [[nodiscard]] StructPayload* Struct() const noexcept;
  void SetInterval(std::unique_ptr<IntervalPayload> payload) noexcept;
  [[nodiscard]] IntervalPayload* Interval() const noexcept;
  [[nodiscard]] size_t RetainedHeapBytes() const noexcept;

 private:
  void Release() noexcept;
  ValuePayload* payload_{nullptr};
};

inline size_t EncodeMemcomparableFormatUint64To(char* dst, uint64_t in) {
  dst[0] = static_cast<char>(6);
  const uint64_t be = htobe64(in);
  std::memcpy(dst + 1, &be, 8);
  return 9;
}

inline size_t EncodeMemcomparableFormatIntegerTo(char* dst, int64_t in) {
  const size_t n =
      EncodeMemcomparableFormatUint64To(dst, static_cast<uint64_t>(in));
  dst[0] = static_cast<char>(ValueType::kInt64);
  dst[1] ^= static_cast<char>(0x80);
  return n;
}

inline size_t EncodeMemcomparableFormatDoubleTo(char* dst, double in) {
  dst[0] = static_cast<char>(ValueType::kDouble);
  if (std::isnan(in)) {
    // Match NULL < NaN < numbers; -0.0 canonicalizes to +0.0 (`in < 0` false).
    in = -std::numeric_limits<double>::quiet_NaN();
  }
  uint64_t bits = 0;
  std::memcpy(&bits, &in, sizeof(bits));
  const uint64_t be =
      htobe64((std::isnan(in) || in < 0) ? ~bits : (bits | (1ULL << 63)));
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
  kAnyValue,
  kVarSamp,
  kVarPop,
  kStddevSamp,
  kStddevPop,
  kCovarSamp,
  kCovarPop,
  kCorr,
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
  kMode,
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
// nullopt = result type follows the child expression.
std::optional<ValueType> CanonicalAggregateResultKind(AggregationType type);
bool IsExtendedAggregate(AggregationType type);
bool IsTwoInputStatAggregate(AggregationType type);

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
  return o << ToString(at);
}

std::string ToString(UnaryOperation type);
inline std::ostream& operator<<(std::ostream& o, const UnaryOperation& uo) {
  return o << ToString(uo);
}

class Value {
 public:
  Value() = default;
  explicit Value(int int_val);
  explicit Value(int64_t int_val);
  explicit Value(std::string&& str_val);
  explicit Value(double double_value);
  [[nodiscard]] static StatusOr<Value> TryDate(std::string_view date);
  [[nodiscard]] static Value Date(std::string_view date) {
    return ExcShimUnwrap(TryDate(date), "Value::Date");
  }
  [[nodiscard]] static Value DateFromDays(int64_t days);
  [[nodiscard]] static StatusOr<Value> TryTimestamp(int64_t seconds,
                                                    int64_t nanos = 0);
  [[nodiscard]] static Value Timestamp(TimestampValue ts);
  [[nodiscard]] static StatusOr<Value> TryDatetime(int64_t seconds,
                                                   int64_t nanos = 0);
  [[nodiscard]] static Value Datetime(TimestampValue dt);
  [[nodiscard]] static StatusOr<Value> TryTimeFromNanos(int64_t nanos);
  [[nodiscard]] static Value TimeFromNanos(int64_t nanos);
  [[nodiscard]] static Value Interval(const IntervalValue& iv);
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
  [[nodiscard]] bool IsTimestamp() const {
    return type == ValueType::kTimestamp;
  }
  [[nodiscard]] bool IsDatetime() const { return type == ValueType::kDatetime; }
  [[nodiscard]] bool IsTime() const { return type == ValueType::kTime; }
  [[nodiscard]] bool IsBytes() const {
    return type == ValueType::kBytes && collation_ != 5;
  }
  [[nodiscard]] bool IsVector() const {
    return type == ValueType::kBytes && collation_ == 5;
  }
  void SetVector() { SetTagIf(ValueType::kBytes, 5); }
  [[nodiscard]] static Value VectorFromPayload(std::string_view payload) {
    Value v = Bytes(payload);
    v.SetVector();
    return v;
  }
  [[nodiscard]] const std::vector<Value>& ArrayElements() const;
  [[nodiscard]] const std::string& ArrayElementSqlType() const;
  [[nodiscard]] const std::vector<std::pair<std::string, Value>>& StructFields()
      const;

// Keep scalar copy/move straight-line inline; heap paths live out-of-line.
#define TINYLAMB_VALUE_SCALAR(t)                             \
  ((t) != ValueType::kVarChar && (t) != ValueType::kBytes && \
   (t) != ValueType::kArray && (t) != ValueType::kStruct &&  \
   (t) != ValueType::kInterval)
  [[gnu::always_inline]] Value(const Value& o) : value(o.value), type(o.type) {
    if (TINYLAMB_VALUE_SCALAR(type)) [[likely]] {
      collation_ = o.collation_;
      return;
    }
    InitCopySlow(o);
  }
  // NOLINTNEXTLINE(performance-noexcept-move-constructor)
  [[gnu::always_inline]] Value(Value&& o) noexcept
      : value(std::move(o.value)), type(o.type) {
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
  // NOLINTNEXTLINE(performance-noexcept-move-constructor)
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
  void InitCopySlow(const Value& o);
  void InitMoveSlow(Value& o);
  Value& CopyAssignSlow(const Value& rhs);
  Value& MoveAssignSlow(Value& o);
  void ResetScalar(ValueType t) noexcept {
    owned_data.clear();
    type = t;
    collation_ = 0;
  }
  template <typename S>
  void SetTextPayload(ValueType t, S&& s) {
    if constexpr (std::is_same_v<std::decay_t<S>, std::string> &&
                  !std::is_lvalue_reference_v<S>) {
      owned_data = std::forward<S>(s);
    } else {
      owned_data.assign(s);
    }
    type = t;
    value.varchar_value = owned_data;
    collation_ = 0;
  }
  void SetTagIf(ValueType req, uint8_t tag) noexcept {
    if (type == req) {
      collation_ = tag;
    }
  }
  [[nodiscard]] Value WithTagIf(ValueType req, uint8_t tag) const {
    Value copy = *this;
    copy.SetTagIf(req, tag);
    return copy;
  }
  [[nodiscard]] Value ArithShim(const Value& rhs, BinaryOperation op,
                                const char* fn) const {
    return ExcShimUnwrap(TryArithmetic(rhs, op), fn);
  }

 public:
  [[nodiscard]] bool Truthy() const;
  [[nodiscard]] size_t Size() const;
  [[nodiscard]] Status CheckSerializable() const;
  [[nodiscard]] Status CheckLogicalSerializable() const;
  static constexpr size_t kMaxArrayNestingDepth = 32;
  [[nodiscard]] Status CheckSerializableWithDepth(size_t depth) const;

  size_t Serialize(char* dst) const;
  [[nodiscard]] StatusOr<size_t> TryDeserialize(const char* src,
                                                ValueType as_type);
  // Hot row-decode path without StatusOr overhead; sets *out_status on error.
  size_t DeserializeInto(const char* src, ValueType as_type,
                         Status* out_status);
  size_t Deserialize(const char* src, ValueType as_type) {
    return ExcShimUnwrap(TryDeserialize(src, as_type), "Value::Deserialize");
  }
  [[nodiscard]] static StatusOr<size_t> TrySkipSerialized(const char* src,
                                                          ValueType as_type);
  static size_t SkipSerializedInto(const char* src, ValueType as_type,
                                   Status* out_status);
  [[nodiscard]] static size_t SkipSerialized(const char* src,
                                             ValueType as_type) {
    return ExcShimUnwrap(TrySkipSerialized(src, as_type),
                         "Value::SkipSerialized");
  }

  [[nodiscard]] StatusOr<std::string> TryEncodeMemcomparableFormat() const;
  [[nodiscard]] std::string EncodeMemcomparableFormat() const {
    return ExcShimUnwrap(TryEncodeMemcomparableFormat(),
                         "Value::EncodeMemcomparableFormat");
  }
  size_t EncodeMemcomparableFormatTo(char* dst) const;
  static size_t DecodeMemcomparableFormatBounded(const char* src, size_t avail);
  [[nodiscard]] StatusOr<size_t> TryDecodeMemcomparableFormat(
      std::string_view src);
  size_t DecodeMemcomparableFormat(std::string_view src) {
    return ExcShimUnwrap(TryDecodeMemcomparableFormat(src),
                         "Value::DecodeMemcomparableFormat");
  }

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
      case ValueType::kTime:
        return value.int_value == rhs.value.int_value;
      case ValueType::kTimestamp:
      case ValueType::kDatetime:
        return value.timestamp_value == rhs.value.timestamp_value;
      case ValueType::kDouble: {
        const double l = value.double_value;
        const double r = rhs.value.double_value;
        return l == r || (std::isnan(l) && std::isnan(r));
      }
      case ValueType::kNumeric:
        return Numeric128::Compare(value.numeric_value,
                                   rhs.value.numeric_value) == 0;
      case ValueType::kVarChar:
        if (IsInterval() || rhs.IsInterval()) {
          break;
        }
        return value.varchar_value == rhs.value.varchar_value;
      case ValueType::kBytes:
        return IsVector() == rhs.IsVector() &&
               value.varchar_value == rhs.value.varchar_value;
      default:
        break;
    }
    return EqualsSlow(rhs);
  }
  [[nodiscard]] bool EqualsSlow(const Value& rhs) const;
  bool operator!=(const Value& rhs) const { return !operator==(rhs); }
  [[nodiscard]] StatusOr<bool> TryLess(const Value& rhs) const;
  [[nodiscard]] StatusOr<bool> TryGreater(const Value& rhs) const;
  // Homogeneous kDouble uses IEEE 754 `<`; ORDER BY uses CompareForOrderBy.
  bool operator<(const Value& rhs) const {
    if (type == rhs.type) [[likely]] {
      switch (type) {
        case ValueType::kInt64:
          if (IsUnsigned() || rhs.IsUnsigned()) [[unlikely]] {
            break;
          }
          return value.int_value < rhs.value.int_value;
        case ValueType::kDate:
        case ValueType::kTime:
          return value.int_value < rhs.value.int_value;
        case ValueType::kTimestamp:
        case ValueType::kDatetime:
          return value.timestamp_value < rhs.value.timestamp_value;
        case ValueType::kDouble:
          return value.double_value < rhs.value.double_value;
        case ValueType::kNumeric:
          return Numeric128::Compare(value.numeric_value,
                                     rhs.value.numeric_value) < 0;
        case ValueType::kVarChar:
          if (collation_ == 0 && rhs.collation_ == 0 &&
              !ComplianceEnumOrderingEnabled()) [[likely]] {
            return value.varchar_value < rhs.value.varchar_value;
          }
          break;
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
  bool operator>(const Value& rhs) const { return rhs.operator<(*this); }
  bool operator<=(const Value& rhs) const {
    if (type == ValueType::kVarChar && rhs.type == ValueType::kVarChar &&
        (Collation() != 0 || rhs.Collation() != 0) && !IsInterval() &&
        !rhs.IsInterval() && !IsJson() && !rhs.IsJson()) {
      return CompareCollatedString(rhs) <= 0;
    }
    return operator<(rhs) || operator==(rhs);
  }
  bool operator>=(const Value& rhs) const { return rhs.operator<=(*this); }

  [[nodiscard]] StatusOr<Value> TryArithmetic(const Value& rhs,
                                              BinaryOperation op) const;
  Value operator+(const Value& rhs) const {
    return ArithShim(rhs, BinaryOperation::kAdd, "Value::operator+");
  }
  Value operator-(const Value& rhs) const {
    return ArithShim(rhs, BinaryOperation::kSubtract, "Value::operator-");
  }
  Value operator*(const Value& rhs) const {
    return ArithShim(rhs, BinaryOperation::kMultiply, "Value::operator*");
  }
  Value operator/(const Value& rhs) const {
    return ArithShim(rhs, BinaryOperation::kDivide, "Value::operator/");
  }
  Value operator%(const Value& rhs) const {
    return ArithShim(rhs, BinaryOperation::kModulo, "Value::operator%");
  }
  Value operator&(const Value& rhs) const {
    return ArithShim(rhs, BinaryOperation::kAnd, "Value::operator&");
  }
  Value operator|(const Value& rhs) const {
    return ArithShim(rhs, BinaryOperation::kOr, "Value::operator|");
  }
  Value operator^(const Value& rhs) const {
    return ArithShim(rhs, BinaryOperation::kXor, "Value::operator^");
  }

  [[nodiscard]] std::string AsString() const;
  [[nodiscard]] int64_t AsInt64() const {
    if (type != ValueType::kInt64) {
      ThrowAsInt64();
    }
    return value.int_value;
  }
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
  [[nodiscard]] TimestampValue AsTimestamp() const {
    if (type != ValueType::kTimestamp) {
      ThrowAsTemporal("AsTimestamp called on non-timestamp value");
    }
    return value.timestamp_value;
  }
  [[nodiscard]] TimestampValue AsDatetime() const {
    if (type != ValueType::kDatetime) {
      ThrowAsTemporal("AsDatetime called on non-datetime value");
    }
    return value.timestamp_value;
  }
  [[nodiscard]] int64_t AsTimeNanos() const {
    if (type != ValueType::kTime) {
      ThrowAsTemporal("AsTimeNanos called on non-time value");
    }
    return value.int_value;
  }
  [[nodiscard]] const IntervalValue& AsInterval() const;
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
  [[noreturn]] static void ThrowAsTemporal(const char* msg);
  friend std::ostream& operator<<(std::ostream& o, const Value& v);

  // Total order: NULL < NaN < numbers; cross-type/unordered use type rank.
  friend int CompareForOrderBy(const Value& a, const Value& b);
  friend Encoder& operator<<(Encoder& a, const Value& v);
  friend Decoder& operator>>(Decoder& e, Value& v);

  [[nodiscard]] bool IsNull() const { return type == ValueType::kNull; }

  void SetNull() { ResetScalar(ValueType::kNull); }
  void SetInt64(int64_t v) {
    ResetScalar(ValueType::kInt64);
    value.int_value = v;
  }
  void SetDouble(double d) {
    ResetScalar(ValueType::kDouble);
    value.double_value = d;
  }
  void SetNumeric(Numeric128 v) {
    ResetScalar(ValueType::kNumeric);
    value.numeric_value = v;
  }
  void SetTimestamp(TimestampValue ts);
  void SetDatetime(TimestampValue dt);
  void SetTimeNanos(int64_t nanos);
  void SetIntervalValue(const IntervalValue& iv);
  void SetString(std::string&& s) {
    SetTextPayload(ValueType::kVarChar, std::move(s));
  }
  void SetBytes(std::string&& b) {
    SetTextPayload(ValueType::kBytes, std::move(b));
  }
  void CopyFromStringView(std::string_view s) {
    SetTextPayload(ValueType::kVarChar, s);
  }
  void CopyFromBytesView(std::string_view b) {
    SetTextPayload(ValueType::kBytes, b);
  }
  [[nodiscard]] std::string MoveString();

  // Tag: 0=none, 1='binary', 2='und:ci', 3=UINT64, 4=INTERVAL, 5=JSON/VECTOR.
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
      default:
        return false;
    }
  }

  bool SetCollation(uint8_t collation) {
    if (!IsValidTagForType(type, collation)) {
      return false;
    }
    collation_ = collation;
    return true;
  }
  [[nodiscard]] bool IsCaseInsensitive() const { return collation_ == 2; }
  [[nodiscard]] bool IsUnsigned() const {
    return type == ValueType::kInt64 && collation_ == 3;
  }
  void SetUnsigned() { SetTagIf(ValueType::kInt64, 3); }
  [[nodiscard]] Value WithUnsigned() const {
    return WithTagIf(ValueType::kInt64, 3);
  }
  [[nodiscard]] bool IsInterval() const {
    return type == ValueType::kInterval ||
           (type == ValueType::kVarChar && collation_ == 4);
  }
  void SetInterval() { SetTagIf(ValueType::kVarChar, 4); }
  [[nodiscard]] Value WithInterval() const {
    return WithTagIf(ValueType::kVarChar, 4);
  }
  [[nodiscard]] bool IsJson() const {
    return type == ValueType::kVarChar && collation_ == 5;
  }
  void SetJson() { SetTagIf(ValueType::kVarChar, 5); }
  [[nodiscard]] Value WithJson() const {
    return WithTagIf(ValueType::kVarChar, 5);
  }
  [[nodiscard]] Value WithCollation(uint8_t collation) const {
    Value copy = *this;
    if (copy.type != ValueType::kNull) {
      copy.SetCollation(collation);
    }
    return copy;
  }

  // Packs type/collation into 7B Numeric128 tail padding (sizeof(Value) <= 32).
  struct ValueStorage {
    struct NumericBits {
      int64_t hi;
      uint64_t lo;
    };
    struct NumericValueProxy {
      NumericValueProxy() = default;
      NumericValueProxy(const NumericValueProxy&) = default;
      NumericValueProxy(NumericValueProxy&&) = default;
      ~NumericValueProxy() = default;

      [[nodiscard]] const ValueStorage* Owner() const noexcept;
      [[nodiscard]] ValueStorage* Owner() noexcept;

      [[nodiscard]] Numeric128 Load() const noexcept {
        const ValueStorage* s = Owner();
        return Numeric128::FromRaw(s->numeric_bits.hi, s->numeric_bits.lo,
                                   s->numeric_scale);
      }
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
        if (this == &o) {
          return *this;
        }
        return (*this = o.Load());
      }
      NumericValueProxy& operator=(NumericValueProxy&& o) noexcept {
        if (this == &o) {
          return *this;
        }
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
      TimestampValue timestamp_value;
    };
    uint8_t numeric_scale{0};

    constexpr ValueStorage() noexcept : numeric_bits{.hi = 0, .lo = 0} {}
    // Copy only the 17 active bytes so packed type/collation stay intact.
    ValueStorage(const ValueStorage& o) noexcept : numeric_bits{} {
      std::memcpy(&numeric_bits, &o.numeric_bits, sizeof(NumericBits));
      numeric_scale = o.numeric_scale;
    }
    ValueStorage(ValueStorage&& o) noexcept : numeric_bits{} {
      std::memcpy(&numeric_bits, &o.numeric_bits, sizeof(NumericBits));
      numeric_scale = o.numeric_scale;
    }
    ValueStorage& operator=(const ValueStorage& o) noexcept {
      if (this == &o) {
        return *this;
      }
      std::memcpy(&numeric_bits, &o.numeric_bits, sizeof(NumericBits));
      numeric_scale = o.numeric_scale;
      return *this;
    }
    ValueStorage& operator=(ValueStorage&& o) noexcept {
      if (this == &o) {
        return *this;
      }
      std::memcpy(&numeric_bits, &o.numeric_bits, sizeof(NumericBits));
      numeric_scale = o.numeric_scale;
      return *this;
    }
    ~ValueStorage() = default;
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

  uint8_t collation_{0};

 public:
  OwnedValuePayload owned_data;
};

static_assert(std::is_standard_layout_v<Value::ValueStorage>);
static_assert(sizeof(TimestampValue) ==
              sizeof(Value::ValueStorage::NumericBits));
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

[[nodiscard]] std::string FormatDoubleShortest(double value);

}  // namespace tinylamb

template <>
class std::hash<tinylamb::Value> {
 public:
  uint64_t operator()(const tinylamb::Value& v) const;
};

#endif  // TINYLAMB_VALUE_HPP
