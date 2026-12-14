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

#include "type/value.hpp"

#include <algorithm>
#include <array>
#include <atomic>
#include <bit>
#include <charconv>
#include <cmath>
#include <cstdint>
#include <cstring>
#include <functional>
#include <limits>
#include <memory>
#include <new>
#include <optional>
#include <ostream>
#include <stdexcept>
#include <string>
#include <string_view>
#include <system_error>
#include <utility>
#include <vector>

#include "common/constants.hpp"
#include "common/decoder.hpp"
#include "common/encoder.hpp"
#include "common/json_string.hpp"
#include "common/log_message.hpp"
#include "common/platform/endian.hpp"
#include "common/serdes.hpp"
#include "type/collation.hpp"
#include "type/date.hpp"
#include "type/interval.hpp"
#include "type/out_of_line_ref.hpp"
#include "type/value_type.hpp"
#include "type/vector.hpp"

namespace tinylamb {

struct ValuePayload {
  enum class Kind : uint8_t {
    kString = 0,
    kArray = 1,
    kStruct = 2,
  };
  explicit ValuePayload(Kind k) : kind(k) {}
  std::atomic<size_t> references{1};
  Kind kind;
};

struct StringPayload : ValuePayload {
  explicit StringPayload(std::string text_in)
      : ValuePayload(Kind::kString), text(std::move(text_in)) {}
  std::string text;
  // Zero means uncomputed. UINT64_MAX disables caching after exposing a
  // mutable string reference, which a caller may retain across hash calls.
  // Shared immutable strings may be hashed by several execution workers.
  std::atomic<uint64_t> hash{0};
};

struct ArrayPayload : ValuePayload {
  ArrayPayload() : ValuePayload(Kind::kArray) {}
  std::string element_sql_type;
  std::vector<Value> elements;
};

struct StructPayload : ValuePayload {
  StructPayload() : ValuePayload(Kind::kStruct) {}
  std::vector<std::pair<std::string, Value>> fields;
};

size_t OwnedValuePayload::RetainedHeapBytes() const noexcept {
  if (payload_ == nullptr) {
    return 0;
  }
  constexpr size_t kHeapPayloadOverhead = 96;
  switch (payload_->kind) {
    case ValuePayload::Kind::kString: {
      // NOLINTNEXTLINE(cppcoreguidelines-pro-type-static-cast-downcast)
      const auto* str = static_cast<const StringPayload*>(payload_);
      return kHeapPayloadOverhead +
             std::max(str->text.size(), str->text.capacity());
    }
    case ValuePayload::Kind::kArray: {
      // NOLINTNEXTLINE(cppcoreguidelines-pro-type-static-cast-downcast)
      const auto* arr = static_cast<const ArrayPayload*>(payload_);
      size_t total = kHeapPayloadOverhead +
                     std::max(arr->element_sql_type.size(),
                              arr->element_sql_type.capacity()) +
                     (arr->elements.capacity() * sizeof(Value));
      for (const Value& elem : arr->elements) {
        total += elem.owned_data.RetainedHeapBytes();
      }
      return total;
    }
    case ValuePayload::Kind::kStruct: {
      // NOLINTNEXTLINE(cppcoreguidelines-pro-type-static-cast-downcast)
      const auto* st = static_cast<const StructPayload*>(payload_);
      size_t total =
          kHeapPayloadOverhead +
          (st->fields.capacity() * sizeof(std::pair<std::string, Value>));
      for (const auto& [name, field] : st->fields) {
        total += std::max(name.size(), name.capacity()) +
                 field.owned_data.RetainedHeapBytes();
      }
      return total;
    }
  }
  return 0;
}

OwnedValuePayload::OwnedValuePayload(std::string text) {
  if (!text.empty()) {
    payload_ = std::make_unique<StringPayload>(std::move(text)).release();
  }
}

OwnedValuePayload::OwnedValuePayload(const OwnedValuePayload& other)
    : payload_(other.payload_) {
  if (payload_ != nullptr) {
    payload_->references.fetch_add(1, std::memory_order_relaxed);
  }
}

OwnedValuePayload& OwnedValuePayload::operator=(
    const OwnedValuePayload& other) {
  if (this == &other) {
    return *this;
  }
  if (payload_ != other.payload_) {
    ValuePayload* next = other.payload_;
    if (next != nullptr) {
      next->references.fetch_add(1, std::memory_order_relaxed);
    }
    clear();
    payload_ = next;
  }
  return *this;
}

OwnedValuePayload& OwnedValuePayload::operator=(std::string text) {
  if (text.empty()) {
    clear();
    return *this;
  }
  if (payload_ != nullptr && payload_->kind == ValuePayload::Kind::kString &&
      payload_->references.load(std::memory_order_acquire) == 1) {
    auto* string = static_cast<StringPayload*>(
        payload_);  // NOLINT(cppcoreguidelines-pro-type-static-cast-downcast)
    string->text = std::move(text);
    if (string->hash.load(std::memory_order_relaxed) != UINT64_MAX) {
      string->hash.store(0, std::memory_order_relaxed);
    }
    return *this;
  }
  auto next = std::make_unique<StringPayload>(std::move(text));
  clear();
  payload_ = next.release();
  return *this;
}

// NOLINTBEGIN(cppcoreguidelines-pro-type-static-cast-downcast): kind and
// null checks above each cast select the matching payload subtype.
void OwnedValuePayload::Release() noexcept {
  ValuePayload* previous = std::exchange(payload_, nullptr);
  if (previous->references.fetch_sub(1, std::memory_order_acq_rel) == 1) {
    switch (previous->kind) {
      case ValuePayload::Kind::kString: {
        const std::unique_ptr<StringPayload> last_owner(
            static_cast<StringPayload*>(previous));
        break;
      }
      case ValuePayload::Kind::kArray: {
        const std::unique_ptr<ArrayPayload> last_owner(
            static_cast<ArrayPayload*>(previous));
        break;
      }
      case ValuePayload::Kind::kStruct: {
        const std::unique_ptr<StructPayload> last_owner(
            static_cast<StructPayload*>(previous));
        break;
      }
    }
  }
}

bool OwnedValuePayload::empty() const {
  return payload_ == nullptr || payload_->kind != ValuePayload::Kind::kString ||
         static_cast<const StringPayload*>(payload_)
             ->text
             .empty();  // NOLINT(cppcoreguidelines-pro-type-static-cast-downcast)
}

OwnedValuePayload::operator std::string_view() const {
  return payload_ == nullptr || payload_->kind != ValuePayload::Kind::kString
             ? std::string_view("")
             : static_cast<const StringPayload*>(payload_)
                   ->text;  // NOLINT(cppcoreguidelines-pro-type-static-cast-downcast)
}

std::string& OwnedValuePayload::Mutable() {
  if (payload_ == nullptr || payload_->kind != ValuePayload::Kind::kString) {
    auto next = std::make_unique<StringPayload>(std::string{});
    clear();
    payload_ = next.release();
  } else if (payload_->references.load(std::memory_order_acquire) != 1) {
    auto next = std::make_unique<StringPayload>(
        static_cast<const StringPayload*>(payload_)
            ->text);  // NOLINT(cppcoreguidelines-pro-type-static-cast-downcast)
    Release();
    payload_ = next.release();
  }
  auto* string = static_cast<StringPayload*>(
      payload_);  // NOLINT(cppcoreguidelines-pro-type-static-cast-downcast)
  string->hash.store(UINT64_MAX, std::memory_order_relaxed);
  return string->text;
}

bool OwnedValuePayload::HasRetainedMutableReference() const noexcept {
  return payload_ != nullptr && payload_->kind == ValuePayload::Kind::kString &&
         static_cast<const StringPayload*>(payload_)->hash.load(
             std::memory_order_relaxed) == UINT64_MAX;
}

void OwnedValuePayload::assign(std::string_view text) {
  // Copy before releasing shared storage: text can refer to our old buffer,
  // including a string nested inside an array being overwritten. An empty
  // result releases owned storage directly so old buffers are not retained.
  if (text.empty()) {
    clear();
    return;
  }
  if (payload_ != nullptr && payload_->kind == ValuePayload::Kind::kString &&
      payload_->references.load(std::memory_order_acquire) == 1) {
    auto* string = static_cast<StringPayload*>(
        payload_);  // NOLINT(cppcoreguidelines-pro-type-static-cast-downcast)
    const bool has_mutable_ref =
        string->hash.load(std::memory_order_relaxed) == UINT64_MAX;
    if (!has_mutable_ref) {
      string->hash.store(0, std::memory_order_relaxed);
    }
    if (!has_mutable_ref && string->text.capacity() > 4096 &&
        text.size() * 4 < string->text.capacity()) {
      std::string shrunk(text);
      string->text = std::move(shrunk);
      string->text.shrink_to_fit();
    } else {
      string->text.assign(text);
    }
    return;
  }
  auto next = std::make_unique<StringPayload>(std::string(text));
  clear();
  payload_ = next.release();
}

std::string OwnedValuePayload::Take() {
  if (payload_ == nullptr || payload_->kind != ValuePayload::Kind::kString) {
    return {};
  }
  auto& text =
      static_cast<StringPayload*>(payload_)
          ->text;  // NOLINT(cppcoreguidelines-pro-type-static-cast-downcast)
  if (payload_->references.load(std::memory_order_acquire) == 1) {
    static_cast<StringPayload*>(payload_)
        ->hash
        .store(  // NOLINT(cppcoreguidelines-pro-type-static-cast-downcast)
            UINT64_MAX, std::memory_order_relaxed);
    return std::move(text);
  }
  return text;
}

void OwnedValuePayload::SetArray(
    std::unique_ptr<ArrayPayload> payload) noexcept {
  clear();
  payload_ = payload.release();
}

ArrayPayload* OwnedValuePayload::Array() const noexcept {
  return payload_ != nullptr && payload_->kind == ValuePayload::Kind::kArray
             ? static_cast<ArrayPayload*>(
                   payload_)  // NOLINT(cppcoreguidelines-pro-type-static-cast-downcast)
             : nullptr;
}

void OwnedValuePayload::SetStruct(
    std::unique_ptr<StructPayload> payload) noexcept {
  clear();
  payload_ = payload.release();
}

StructPayload* OwnedValuePayload::Struct() const noexcept {
  return payload_ != nullptr && payload_->kind == ValuePayload::Kind::kStruct
             ? static_cast<StructPayload*>(
                   payload_)  // NOLINT(cppcoreguidelines-pro-type-static-cast-downcast)
             : nullptr;
}

namespace {
const std::vector<Value> kEmptyArrayElements{};
const std::vector<std::pair<std::string, Value>> kEmptyStructFields{};

// Packs a ValueType (0..15) and collation tag (0..5) into one byte while
// staying byte-identical for legacy ValueTypes 0..7: bit 3 of ValueType rides
// in bit 6 (0x40), leaving bit 7 (0x80) reserved as a corrupt-stream guard.
inline uint8_t EncodeValueTag(ValueType type, uint8_t collation) noexcept {
  const auto raw = static_cast<uint8_t>(type);
  return static_cast<uint8_t>((raw & 0x07U) | ((collation & 0x07U) << 3U) |
                              ((raw & 0x08U) << 3U));
}

inline bool DecodeValueTag(uint8_t encoded, ValueType* out_type,
                           uint8_t* out_collation) noexcept {
  if ((encoded & 0x80U) != 0U) {
    return false;
  }
  const auto raw_type =
      static_cast<uint8_t>((encoded & 0x07U) | ((encoded & 0x40U) >> 3U));
  const auto collation = static_cast<uint8_t>((encoded >> 3U) & 0x07U);
  if (raw_type > static_cast<uint8_t>(ValueType::kNumeric) || collation > 5) {
    return false;
  }
  *out_type = static_cast<ValueType>(raw_type);
  *out_collation = collation;
  return true;
}
}  // namespace

std::string ToString(UnaryOperation type) {
  switch (type) {
    case UnaryOperation::kIsNull:
      return "IS NULL";
    case UnaryOperation::kIsNotNull:
      return "IS NOT NULL";
    case UnaryOperation::kIsTrue:
      return "IS TRUE";
    case UnaryOperation::kIsNotTrue:
      return "IS NOT TRUE";
    case UnaryOperation::kIsFalse:
      return "IS FALSE";
    case UnaryOperation::kIsNotFalse:
      return "IS NOT FALSE";
    case UnaryOperation::kNot:
      return "NOT";
    case UnaryOperation::kMinus:
      return "-";
    case UnaryOperation::kBitwiseNot:
      return "~";
  }
  return "UNKNOWN";
}

std::string ToString(AggregationType type) {
  switch (type) {
    case AggregationType::kCount:
      return "COUNT";
    case AggregationType::kSum:
      return "SUM";
    case AggregationType::kAvg:
      return "AVG";
    case AggregationType::kMin:
      return "MIN";
    case AggregationType::kMax:
      return "MAX";
    case AggregationType::kLogicalAnd:
      return "LOGICAL_AND";
    case AggregationType::kLogicalOr:
      return "LOGICAL_OR";
    case AggregationType::kArrayAgg:
      return "ARRAY_AGG";
    case AggregationType::kStringAgg:
      return "STRING_AGG";
    case AggregationType::kCountIf:
      return "COUNTIF";
    case AggregationType::kAnyValue:
      return "ANY_VALUE";
    case AggregationType::kVarSamp:
      return "VAR_SAMP";
    case AggregationType::kVarPop:
      return "VAR_POP";
    case AggregationType::kStddevSamp:
      return "STDDEV_SAMP";
    case AggregationType::kStddevPop:
      return "STDDEV_POP";
    case AggregationType::kCovarSamp:
      return "COVAR_SAMP";
    case AggregationType::kCovarPop:
      return "COVAR_POP";
    case AggregationType::kCorr:
      return "CORR";
    case AggregationType::kApproxQuantiles:
      return "APPROX_QUANTILES";
    case AggregationType::kBitAnd:
      return "BIT_AND";
    case AggregationType::kBitOr:
      return "BIT_OR";
    case AggregationType::kBitXor:
      return "BIT_XOR";
    case AggregationType::kArrayConcatAgg:
      return "ARRAY_CONCAT_AGG";
    case AggregationType::kElementwiseSum:
      return "ELEMENTWISE_SUM";
    case AggregationType::kElementwiseAvg:
      return "ELEMENTWISE_AVG";
    case AggregationType::kApproxTopCount:
      return "APPROX_TOP_COUNT";
    case AggregationType::kApproxTopSum:
      return "APPROX_TOP_SUM";
    case AggregationType::kHllInit:
      return "HLL_COUNT.INIT";
    case AggregationType::kHllMerge:
      return "HLL_COUNT.MERGE";
    case AggregationType::kHllMergePartial:
      return "HLL_COUNT.MERGE_PARTIAL";
    case AggregationType::kKllInitInt64:
      return "KLL_QUANTILES.INIT_INT64";
    case AggregationType::kKllInitUint64:
      return "KLL_QUANTILES.INIT_UINT64";
    case AggregationType::kKllInitDouble:
      return "KLL_QUANTILES.INIT_DOUBLE";
    case AggregationType::kKllMergePartial:
      return "KLL_QUANTILES.MERGE_PARTIAL";
    case AggregationType::kPercentileCont:
      return "PERCENTILE_CONT";
    case AggregationType::kPercentileDisc:
      return "PERCENTILE_DISC";
    case AggregationType::kApproxCountDistinct:
      return "APPROX_COUNT_DISTINCT";
    case AggregationType::kMode:
      return "MODE";
    case AggregationType::kRegrSlope:
      return "REGR_SLOPE";
    case AggregationType::kRegrIntercept:
      return "REGR_INTERCEPT";
    case AggregationType::kRegrCount:
      return "REGR_COUNT";
    case AggregationType::kRegrR2:
      return "REGR_R2";
    case AggregationType::kRegrAvgX:
      return "REGR_AVGX";
    case AggregationType::kRegrAvgY:
      return "REGR_AVGY";
    case AggregationType::kRegrSxx:
      return "REGR_SXX";
    case AggregationType::kRegrSyy:
      return "REGR_SYY";
    case AggregationType::kRegrSxy:
      return "REGR_SXY";
    default:
      return "UNKNOWN";
  }
}

bool IsStatisticalAggregate(AggregationType type) {
  switch (type) {
    case AggregationType::kVarSamp:
    case AggregationType::kVarPop:
    case AggregationType::kStddevSamp:
    case AggregationType::kStddevPop:
    case AggregationType::kCovarSamp:
    case AggregationType::kCovarPop:
    case AggregationType::kCorr:
    case AggregationType::kRegrSlope:
    case AggregationType::kRegrIntercept:
    case AggregationType::kRegrCount:
    case AggregationType::kRegrR2:
    case AggregationType::kRegrAvgX:
    case AggregationType::kRegrAvgY:
    case AggregationType::kRegrSxx:
    case AggregationType::kRegrSyy:
    case AggregationType::kRegrSxy:
      return true;
    default:
      return false;
  }
}

bool IsTwoInputStatAggregate(AggregationType type) {
  switch (type) {
    case AggregationType::kCovarSamp:
    case AggregationType::kCovarPop:
    case AggregationType::kCorr:
    case AggregationType::kRegrSlope:
    case AggregationType::kRegrIntercept:
    case AggregationType::kRegrCount:
    case AggregationType::kRegrR2:
    case AggregationType::kRegrAvgX:
    case AggregationType::kRegrAvgY:
    case AggregationType::kRegrSxx:
    case AggregationType::kRegrSyy:
    case AggregationType::kRegrSxy:
      return true;
    default:
      return false;
  }
}

bool IsSketchAggregate(AggregationType type) {
  switch (type) {
    case AggregationType::kApproxQuantiles:
    case AggregationType::kApproxTopCount:
    case AggregationType::kApproxTopSum:
    case AggregationType::kHllInit:
    case AggregationType::kHllMerge:
    case AggregationType::kHllMergePartial:
    case AggregationType::kKllInitInt64:
    case AggregationType::kKllInitUint64:
    case AggregationType::kKllInitDouble:
    case AggregationType::kKllMergePartial:
      return true;
    default:
      return false;
  }
}

// P461/501: single source of truth for aggregate result-type declarations,
// verified against AggregateAccumulator::Finalize()'s actual returns.
// std::nullopt means "the result carries the child's (or argument's) type"
// (SUM/MIN/MAX/ANY_VALUE/BIT_*/LOGICAL_*/MODE/PERCENTILE_DISC/...); every
// schema-declaring surface -- AggregateExpression::ResultType,
// plan/aggregation_plan, executor/grouped_aggregate and
// query/grouped_pipeline_lowering -- must consult this instead of keeping a
// private table.
std::optional<ValueType> CanonicalAggregateResultKind(AggregationType type) {
  switch (type) {
    // INT64 finalizers (empty/all-NULL groups included):
    case AggregationType::kCount:
    case AggregationType::kCountIf:
    case AggregationType::kRegrCount:
    case AggregationType::kApproxCountDistinct:
    case AggregationType::kHllMerge:  // cardinality, not a double
      return ValueType::kInt64;
    // FLOAT64 finalizers:
    case AggregationType::kAvg:
    case AggregationType::kPercentileCont:
    case AggregationType::kVarSamp:
    case AggregationType::kVarPop:
    case AggregationType::kStddevSamp:
    case AggregationType::kStddevPop:
    case AggregationType::kCovarSamp:
    case AggregationType::kCovarPop:
    case AggregationType::kCorr:
    case AggregationType::kRegrSlope:
    case AggregationType::kRegrIntercept:
    case AggregationType::kRegrR2:
    case AggregationType::kRegrAvgX:
    case AggregationType::kRegrAvgY:
    case AggregationType::kRegrSxx:
    case AggregationType::kRegrSyy:
    case AggregationType::kRegrSxy:
      return ValueType::kDouble;
    // Serialized sketch bytes:
    case AggregationType::kHllInit:
    case AggregationType::kHllMergePartial:
    case AggregationType::kKllInitInt64:
    case AggregationType::kKllInitUint64:
    case AggregationType::kKllInitDouble:
    case AggregationType::kKllMergePartial:
    case AggregationType::kStringAgg:
      return ValueType::kVarChar;
    // Array-valued finalizers (element type travels with the Value):
    case AggregationType::kArrayAgg:
    case AggregationType::kArrayConcatAgg:
    case AggregationType::kElementwiseSum:
    case AggregationType::kElementwiseAvg:
    case AggregationType::kApproxQuantiles:
    case AggregationType::kApproxTopCount:
    case AggregationType::kApproxTopSum:
      return ValueType::kArray;
    default:
      return std::nullopt;
  }
}

// Everything from ANY_VALUE onward is an extended aggregate implemented by
// the relational accumulator only.
bool IsExtendedAggregate(AggregationType type) {
  return type >= AggregationType::kAnyValue;
}

Value::Value(int int_val) {
  type = ValueType::kInt64;
  value.int_value = int_val;
}

Value::Value(int64_t int_val) {
  type = ValueType::kInt64;
  value.int_value = int_val;
}

/*
Value::Value(std::string_view varchar_val) {
  type = ValueType::kVarChar;
  value.varchar_value = varchar_val;
}
*/

Value::Value(std::string&& str_val) : owned_data(std::move(str_val)) {
  type = ValueType::kVarChar;
  value.varchar_value = owned_data;
}

Value Value::Bytes(std::string bytes) {
  Value result;
  result.SetBytes(std::move(bytes));
  return result;
}

Value Value::Bytes(std::string_view bytes) {
  Value result;
  result.CopyFromBytesView(bytes);
  return result;
}

Value::Value(double double_value) {
  type = ValueType::kDouble;
  value.double_value = double_value;
}

StatusOr<Value> Value::TryDate(std::string_view date) {
  ASSIGN_OR_RETURN(int64_t, days, TryParseDateDays(date));
  return DateFromDays(days);
}

Value Value::DateFromDays(int64_t days) {
  Value result;
  result.type = ValueType::kDate;
  // Clamp to the supported date domain so an arbitrary int64 cannot create a
  // DATE whose rendering or comparison overflows.
  result.value.int_value =
      std::clamp(days, int64_t{kDateMinDays}, int64_t{kDateMaxDays});
  return result;
}

int64_t Value::DateDays() const {
  CHECK_MSG(type == ValueType::kDate, "DATE value required");
  return value.int_value;
}

Value Value::Array(std::vector<Value> elements, std::string element_sql_type) {
  Value result;
  result.type = ValueType::kArray;
  result.owned_data.SetArray(std::make_unique<ArrayPayload>());
  result.owned_data.Array()->element_sql_type = std::move(element_sql_type);
  result.owned_data.Array()->elements = std::move(elements);
  return result;
}

const std::vector<Value>& Value::ArrayElements() const {
  if (owned_data.Array() == nullptr) {
    return kEmptyArrayElements;
  }
  return owned_data.Array()->elements;
}

const std::string& Value::ArrayElementSqlType() const {
  static const std::string kEmpty;
  if (owned_data.Array() == nullptr) {
    return kEmpty;
  }
  return owned_data.Array()->element_sql_type;
}

Value Value::Struct(std::vector<std::pair<std::string, Value>> fields) {
  Value result;
  result.type = ValueType::kStruct;
  result.owned_data.SetStruct(std::make_unique<StructPayload>());
  result.owned_data.Struct()->fields = std::move(fields);
  return result;
}

Value Value::Numeric(Numeric128 v) {
  Value result;
  result.SetNumeric(v);
  return result;
}

const std::vector<std::pair<std::string, Value>>& Value::StructFields() const {
  if (owned_data.Struct() == nullptr) {
    return kEmptyStructFields;
  }
  return owned_data.Struct()->fields;
}

// The scalar halves of the copy/move quartet are always_inline in value.hpp;
// these are the cold VarChar/Array halves (kept out of line so every hot call
// site is a straight-line scalar move).  VarChar keeps the materialize-on-move
// contract: a view into a page buffer must not outlive the pin, so it lands
// in owned_data here.

namespace {
bool ViewInsideOwned(std::string_view owned, std::string_view view) noexcept {
  return !owned.empty() &&
         !std::less<const char*>{}(view.data(), owned.data()) &&
         !std::less<const char*>{}(owned.data() + owned.size(),
                                   view.data() + view.size());
}

void CopyVarcharPayload(Value& dst, const Value& src) {
  const std::string_view src_view = src.value.varchar_value;
  if (src_view.empty()) {
    dst.owned_data.clear();
    dst.value.varchar_value = {};
    return;
  }
  const std::string_view src_owned = src.owned_data;
  if (ViewInsideOwned(src_owned, src_view) &&
      !(src_owned.size() > 4096 && src_view.size() * 4 <= src_owned.size() &&
        !src.owned_data.HasRetainedMutableReference())) {
    dst.owned_data = src.owned_data;
    // ValuePayload is heap-allocated and reference-counted; its data stays put.
    dst.value.varchar_value = src_view;
  } else {
    dst.owned_data.assign(src_view);
    dst.value.varchar_value = dst.owned_data;
  }
}

void MoveVarcharPayload(Value& dst, Value& src) {
  const std::string_view src_view = src.value.varchar_value;
  if (src_view.empty()) {
    dst.owned_data.clear();
    dst.value.varchar_value = {};
    src.owned_data.clear();
    return;
  }
  const std::string_view src_owned = src.owned_data;
  if (ViewInsideOwned(src_owned, src_view) &&
      !(src_owned.size() > 4096 && src_view.size() * 4 <= src_owned.size() &&
        !src.owned_data.HasRetainedMutableReference())) {
    dst.owned_data = std::move(src.owned_data);
    dst.value.varchar_value = src_view;
  } else {
    dst.owned_data.assign(src_view);
    dst.value.varchar_value = dst.owned_data;
    src.owned_data.clear();
  }
}
}  // namespace

void Value::InitCopySlow(const Value& o) {
  collation_ = o.collation_;
  if (type == ValueType::kVarChar || type == ValueType::kBytes) {
    CopyVarcharPayload(*this, o);
  } else {
    owned_data = o.owned_data;
  }
}

void Value::InitMoveSlow(Value& o) {
  collation_ = o.collation_;
  if (type == ValueType::kVarChar || type == ValueType::kBytes) {
    MoveVarcharPayload(*this, o);
  } else {
    owned_data = std::move(o.owned_data);
  }
  o.type = ValueType::kNull;
}

Value& Value::CopyAssignSlow(const Value& rhs) {
  type = rhs.type;
  value = rhs.value;
  collation_ = rhs.collation_;
  if (rhs.type == ValueType::kVarChar || rhs.type == ValueType::kBytes) {
    CopyVarcharPayload(*this, rhs);
  } else {
    owned_data = rhs.owned_data;
  }
  return *this;
}

Value& Value::MoveAssignSlow(Value& o) {
  type = o.type;
  value = o.value;
  collation_ = o.collation_;
  if (o.type == ValueType::kVarChar || o.type == ValueType::kBytes) {
    MoveVarcharPayload(*this, o);
  } else {
    owned_data = std::move(o.owned_data);
  }
  o.type = ValueType::kNull;
  return *this;
}

std::string Value::MoveString() {
  if (type != ValueType::kVarChar && type != ValueType::kBytes) {
    throw std::runtime_error("MoveString called on non-varchar value");
  }
  const bool keep_mutable_storage = owned_data.HasRetainedMutableReference();
  const std::string_view owned = owned_data;
  const std::string_view visible = value.varchar_value;
  std::string result =
      owned.data() == visible.data() && owned.size() == visible.size()
          ? owned_data.Take()
          : std::string(visible);
  if (!keep_mutable_storage) {
    owned_data.clear();
  }
  type = ValueType::kNull;
  collation_ = 0;
  value.int_value = 0;
  return result;
}

bool Value::Truthy() const {
  if (IsNull()) {
    return false;
  }
  if (type == ValueType::kInt64) {
    return value.int_value != 0;
  }
  if (type == ValueType::kDouble) {
    // Zero (either sign) is false; NaN is true by IEEE semantics (it is
    // "non-zero").  Before this, DOUBLE fell into the blanket `return true`
    // below, so `(0.0 OR x)` short-circuited to TRUE in the AST while the
    // same expression on INT64 operands was FALSE (fuzz-found divergence).
    return value.double_value != 0.0;
  }
  if (type == ValueType::kNumeric) {
    return !value.numeric_value.IsZero();
  }
  return true;
}

[[nodiscard]] size_t Value::Size() const {
  switch (type) {
    case ValueType::kNull:
      return 1;
    case ValueType::kInt64:
    case ValueType::kDate:
      return sizeof(int64_t);
    case ValueType::kVarChar:
    case ValueType::kBytes:
      return SerializeSize(value.varchar_value);
    case ValueType::kDouble:
      return sizeof(double);
    case ValueType::kNumeric:
      return Numeric128::kSerializedSize;
    case ValueType::kArray: {
      size_t bytes = sizeof(uint32_t) + SerializeSize(ArrayElementSqlType());
      for (const Value& element : ArrayElements()) {
        bytes += 1;
        if (!element.IsNull()) {
          bytes += 1 + element.Size();
        }
      }
      return bytes;
    }
    case ValueType::kStruct: {
      size_t bytes = sizeof(uint32_t);
      for (const auto& [name, field] : StructFields()) {
        bytes += SerializeSize(name) + 1;
        if (!field.IsNull()) {
          bytes += 1 + field.Size();
        }
      }
      return bytes;
    }
  }
  // An out-of-range type can only come from corrupt storage data. Size() has
  // no Status channel; aborting here would turn a recoverable kCorrupt into a
  // server crash, so report an empty extent instead.
  return 0;
}

Status Value::CheckSerializable() const {
  return CheckSerializableWithDepth(0);
}

Status Value::CheckLogicalSerializable() const {
  if ((type == ValueType::kBytes ||
       (type == ValueType::kVarChar && !IsInterval()))) {
    if (value.varchar_value.size() > kMaxOutOfLineValueBytes) {
      return StatusError(StatusCode::kTooBigData,
                         "value exceeds maximum out-of-line byte length");
    }
    return Status::kSuccess;
  }
  return CheckSerializableWithDepth(0);
}

Status Value::CheckSerializableWithDepth(size_t depth) const {
  if ((type == ValueType::kArray || type == ValueType::kStruct) &&
      depth >= kMaxArrayNestingDepth) {
    return StatusError(StatusCode::kTooBigData,
                       "array nesting depth exceeds persistence limit");
  }
  switch (type) {
    case ValueType::kNull:
    case ValueType::kInt64:
    case ValueType::kDate:
    case ValueType::kDouble:
    case ValueType::kNumeric:
      return Status::kSuccess;
    case ValueType::kVarChar:
    case ValueType::kBytes:
      if (value.varchar_value.size() > std::numeric_limits<bin_size_t>::max()) {
        return StatusError(StatusCode::kTooBigData,
                           "string too long to serialize");
      }
      return Status::kSuccess;
    case ValueType::kArray: {
      constexpr size_t kMaxEncodedArrayElements = size_t{1} << 20;
      if (ArrayElements().size() > kMaxEncodedArrayElements) {
        return StatusError(StatusCode::kTooBigData,
                           "array element count exceeds persistence limit");
      }
      if (ArrayElementSqlType().size() >
          std::numeric_limits<bin_size_t>::max()) {
        return StatusError(StatusCode::kTooBigData,
                           "array type name too long to serialize");
      }
      for (const Value& element : ArrayElements()) {
        RETURN_IF_FAIL(element.CheckSerializableWithDepth(depth + 1));
      }
      return Status::kSuccess;
    }
    case ValueType::kStruct: {
      constexpr size_t kMaxEncodedStructFields = size_t{1} << 20;
      if (StructFields().size() > kMaxEncodedStructFields) {
        return StatusError(StatusCode::kTooBigData,
                           "struct field count exceeds persistence limit");
      }
      for (const auto& [name, field] : StructFields()) {
        if (name.size() > std::numeric_limits<bin_size_t>::max()) {
          return StatusError(StatusCode::kTooBigData,
                             "struct field name too long to serialize");
        }
        RETURN_IF_FAIL(field.CheckSerializableWithDepth(depth + 1));
      }
      return Status::kSuccess;
    }
  }
  return StatusError(StatusCode::kCorrupt, "invalid value type tag");
}

// The recursive array path mirrors the depth guard in
// CheckSerializableWithDepth(0); callers must validate with CheckSerializable
// before Serialize so a deeply nested hand-built Value cannot overflow here.
size_t Value::Serialize(char* dst) const {
  switch (type) {
    case ValueType::kNull:
      return SerializeNull(dst);
    case ValueType::kInt64:
    case ValueType::kDate:
      return SerializeInteger(dst, value.int_value);
    case ValueType::kVarChar:
    case ValueType::kBytes:
      return SerializeStringView(dst, value.varchar_value);
    case ValueType::kDouble:
      return SerializeDouble(dst, value.double_value);
    case ValueType::kNumeric:
      value.numeric_value.SerializeTo(dst);
      return Numeric128::kSerializedSize;
    case ValueType::kArray: {
      char* cursor = dst;
      const auto& elements = ArrayElements();
      cursor += SerializeU32(cursor, static_cast<uint32_t>(elements.size()));
      cursor += SerializeStringView(cursor, ArrayElementSqlType());
      for (const Value& element : elements) {
        if (element.IsNull()) {
          *cursor++ = 0;
          continue;
        }
        *cursor++ = 1;
        *cursor++ = static_cast<char>(
            EncodeValueTag(element.type, element.Collation()));
        cursor += element.Serialize(cursor);
      }
      return static_cast<size_t>(cursor - dst);
    }
    case ValueType::kStruct: {
      char* cursor = dst;
      const auto& fields = StructFields();
      cursor += SerializeU32(cursor, static_cast<uint32_t>(fields.size()));
      for (const auto& [name, field] : fields) {
        cursor += SerializeStringView(cursor, name);
        if (field.IsNull()) {
          *cursor++ = 0;
          continue;
        }
        *cursor++ = 1;
        *cursor++ =
            static_cast<char>(EncodeValueTag(field.type, field.Collation()));
        cursor += field.Serialize(cursor);
      }
      return static_cast<size_t>(cursor - dst);
    }
  }
  // Callers must validate with CheckSerializable() at the Status boundary.
  // If they violate that precondition, fail-stop rather than write a truncated
  // row image after an invalid value silently contributes zero bytes.
  CHECK_MSG(false, "cannot serialize an invalid value type tag");
  return 0;
}

size_t Value::DeserializeInto(const char* src, ValueType as_type,
                              Status* out_status) {
  // Reject a corrupt type tag before touching `this`: leaving an invalid
  // ValueType installed makes a later Size()/CheckSerializable() CHECK-fail.
  if (static_cast<uint8_t>(as_type) >
      static_cast<uint8_t>(ValueType::kNumeric)) {
    *out_status = StatusError(StatusCode::kCorrupt, "corrupt value type tag");
    // Drop any payload from a previous decode into this slot.  Leaving a
    // large VARCHAR/ARRAY buffer alive behind a kNull tag keeps it pinned
    // across row-slot reuse, defeating the "one bounded payload" contract.
    owned_data.clear();
    type = ValueType::kNull;
    collation_ = 0;
    return 0;
  }
  type = as_type;
  collation_ = 0;
  static thread_local size_t deserialize_depth = 0;
  switch (as_type) {
    case ValueType::kNull:
      owned_data.clear();
      *out_status = StatusError(StatusCode::kInvalidArgument,
                                "Cannot parse without type.");
      return 0;
    case ValueType::kInt64:
      return DeserializeInteger(src, &value.int_value);
    case ValueType::kDate: {
      int64_t days = 0;
      const size_t consumed = DeserializeInteger(src, &days);
      if (days < kDateMinDays || days > kDateMaxDays) {
        owned_data.clear();
        type = ValueType::kNull;
        *out_status = StatusError(StatusCode::kCorrupt,
                                  "corrupt date: day count out of range");
        return 0;
      }
      value.int_value = days;
      return consumed;
    }
    case ValueType::kVarChar:
    case ValueType::kBytes: {
      std::string_view decoded;
      const size_t consumed = DeserializeStringView(src, &decoded);
      owned_data.assign(decoded);
      value.varchar_value = owned_data;
      return consumed;
    }
    case ValueType::kDouble:
      return DeserializeDouble(src, &value.double_value);
    case ValueType::kNumeric: {
      auto decoded = Numeric128::TryDeserialize(
          std::string_view(src, Numeric128::kSerializedSize));
      if (!decoded.HasValue()) {
        owned_data.clear();
        type = ValueType::kNull;
        *out_status = decoded.GetStatus();
        return 0;
      }
      value.numeric_value = decoded.Value();
      return Numeric128::kSerializedSize;
    }
    case ValueType::kArray: {
      if (deserialize_depth >= kMaxArrayNestingDepth) {
        owned_data.clear();
        type = ValueType::kNull;
        *out_status = StatusError(StatusCode::kCorrupt,
                                  "corrupt array: nesting depth exceeded");
        return 0;
      }
      struct DepthGuard {
        DepthGuard(const DepthGuard&) = delete;
        DepthGuard(DepthGuard&&) = delete;
        DepthGuard& operator=(const DepthGuard&) = delete;
        DepthGuard& operator=(DepthGuard&&) = delete;
        DepthGuard() { ++deserialize_depth; }
        ~DepthGuard() { --deserialize_depth; }
      } guard;
      owned_data.clear();
      const char* cursor = src;
      uint32_t count = 0;
      cursor += DeserializeU32(cursor, &count);
      constexpr uint32_t kMaxEncodedArrayElements = 1U << 20;
      if (count > kMaxEncodedArrayElements) {
        *out_status =
            StatusError(StatusCode::kCorrupt, "corrupt array element count");
        return 0;
      }
      std::string_view sql_type;
      cursor += DeserializeStringView(cursor, &sql_type);
      std::vector<Value> elements;
      // DeserializeInto is bounds-agnostic (Row::TryDeserialize passes no
      // end pointer), so a corrupt count cannot be checked against the
      // remaining image here.  Cap the *reservation* instead: a valid array
      // still grows to `count`, but a forged 1<<20 count no longer forces a
      // multi-megabyte allocation up front for every nested corrupt frame.
      elements.reserve(std::min<uint32_t>(count, 1024));
      for (uint32_t i = 0; i < count; ++i) {
        const bool present = *cursor++ != 0;
        if (!present) {
          elements.emplace_back();
          continue;
        }
        const auto encoded_type = static_cast<uint8_t>(*cursor++);
        ValueType elem_type = ValueType::kNull;
        uint8_t elem_collation = 0;
        if (!DecodeValueTag(encoded_type, &elem_type, &elem_collation)) {
          *out_status = Status::kCorrupt;
          return 0;
        }
        Value& element = elements.emplace_back();
        const size_t consumed =
            element.DeserializeInto(cursor, elem_type, out_status);
        if (!element.SetCollation(elem_collation)) {
          *out_status = Status::kCorrupt;
          return 0;
        }
        if (*out_status != Status::kSuccess) {
          return 0;
        }
        cursor += consumed;
      }
      owned_data.SetArray(std::make_unique<ArrayPayload>());
      owned_data.Array()->element_sql_type = std::string(sql_type);
      owned_data.Array()->elements = std::move(elements);
      return static_cast<size_t>(cursor - src);
    }
    case ValueType::kStruct: {
      if (deserialize_depth >= kMaxArrayNestingDepth) {
        owned_data.clear();
        type = ValueType::kNull;
        *out_status = StatusError(StatusCode::kCorrupt,
                                  "corrupt struct: nesting depth exceeded");
        return 0;
      }
      struct DepthGuard {
        DepthGuard(const DepthGuard&) = delete;
        DepthGuard(DepthGuard&&) = delete;
        DepthGuard& operator=(const DepthGuard&) = delete;
        DepthGuard& operator=(DepthGuard&&) = delete;
        DepthGuard() { ++deserialize_depth; }
        ~DepthGuard() { --deserialize_depth; }
      } guard;
      owned_data.clear();
      const char* cursor = src;
      uint32_t count = 0;
      cursor += DeserializeU32(cursor, &count);
      constexpr uint32_t kMaxEncodedStructFields = 1U << 20;
      if (count > kMaxEncodedStructFields) {
        *out_status =
            StatusError(StatusCode::kCorrupt, "corrupt struct field count");
        return 0;
      }
      std::vector<std::pair<std::string, Value>> fields;
      fields.reserve(std::min<uint32_t>(count, 1024));
      for (uint32_t i = 0; i < count; ++i) {
        std::string_view name;
        cursor += DeserializeStringView(cursor, &name);
        const bool present = *cursor++ != 0;
        if (!present) {
          fields.emplace_back(std::string(name), Value{});
          continue;
        }
        const auto encoded_type = static_cast<uint8_t>(*cursor++);
        ValueType field_type = ValueType::kNull;
        uint8_t field_collation = 0;
        if (!DecodeValueTag(encoded_type, &field_type, &field_collation)) {
          *out_status = Status::kCorrupt;
          return 0;
        }
        auto& [_, field_val] = fields.emplace_back(std::string(name), Value{});
        const size_t consumed =
            field_val.DeserializeInto(cursor, field_type, out_status);
        if (!field_val.SetCollation(field_collation)) {
          *out_status = Status::kCorrupt;
          return 0;
        }
        if (*out_status != Status::kSuccess) {
          return 0;
        }
        cursor += consumed;
      }
      owned_data.SetStruct(std::make_unique<StructPayload>());
      owned_data.Struct()->fields = std::move(fields);
      return static_cast<size_t>(cursor - src);
    }
  }
  *out_status = StatusError(StatusCode::kCorrupt, "undefined type");
  return 0;
}

StatusOr<size_t> Value::TryDeserialize(const char* src, ValueType as_type) {
  Status status = Status::kSuccess;
  const size_t consumed = DeserializeInto(src, as_type, &status);
  if (status != Status::kSuccess) {
    return status;
  }
  return consumed;
}

size_t Value::SkipSerializedInto(const char* src, ValueType as_type,
                                 Status* out_status) {
  static thread_local size_t skip_depth = 0;
  switch (as_type) {
    case ValueType::kNull:
      *out_status = StatusError(StatusCode::kInvalidArgument,
                                "Cannot skip without type.");
      return 0;
    case ValueType::kInt64:
    case ValueType::kDate:
      return sizeof(int64_t);
    case ValueType::kDouble:
      return sizeof(double);
    case ValueType::kNumeric:
      return Numeric128::kSerializedSize;
    case ValueType::kVarChar:
    case ValueType::kBytes: {
      bin_size_t len = 0;
      DeserializeU16(src, &len);
      return sizeof(bin_size_t) + len;
    }
    case ValueType::kArray: {
      if (skip_depth >= kMaxArrayNestingDepth) {
        *out_status = StatusError(StatusCode::kCorrupt,
                                  "corrupt array: nesting depth exceeded");
        return 0;
      }
      struct DepthGuard {
        DepthGuard(const DepthGuard&) = delete;
        DepthGuard(DepthGuard&&) = delete;
        DepthGuard& operator=(const DepthGuard&) = delete;
        DepthGuard& operator=(DepthGuard&&) = delete;
        DepthGuard() { ++skip_depth; }
        ~DepthGuard() { --skip_depth; }
      } guard;
      const char* cursor = src;
      uint32_t count = 0;
      cursor += DeserializeU32(cursor, &count);
      constexpr uint32_t kMaxEncodedArrayElements = 1U << 20;
      if (count > kMaxEncodedArrayElements) {
        *out_status =
            StatusError(StatusCode::kCorrupt, "corrupt array element count");
        return 0;
      }
      std::string_view sql_type;
      cursor += DeserializeStringView(cursor, &sql_type);
      for (uint32_t i = 0; i < count; ++i) {
        const bool present = *cursor++ != 0;
        if (!present) {
          continue;
        }
        const auto encoded_type = static_cast<uint8_t>(*cursor++);
        ValueType elem_type = ValueType::kNull;
        uint8_t elem_collation = 0;
        if (!DecodeValueTag(encoded_type, &elem_type, &elem_collation)) {
          *out_status = Status::kCorrupt;
          return 0;
        }
        const size_t consumed =
            SkipSerializedInto(cursor, elem_type, out_status);
        if (*out_status != Status::kSuccess) {
          return 0;
        }
        cursor += consumed;
      }
      return static_cast<size_t>(cursor - src);
    }
    case ValueType::kStruct: {
      if (skip_depth >= kMaxArrayNestingDepth) {
        *out_status = StatusError(StatusCode::kCorrupt,
                                  "corrupt struct: nesting depth exceeded");
        return 0;
      }
      struct DepthGuard {
        DepthGuard(const DepthGuard&) = delete;
        DepthGuard(DepthGuard&&) = delete;
        DepthGuard& operator=(const DepthGuard&) = delete;
        DepthGuard& operator=(DepthGuard&&) = delete;
        DepthGuard() { ++skip_depth; }
        ~DepthGuard() { --skip_depth; }
      } guard;
      const char* cursor = src;
      uint32_t count = 0;
      cursor += DeserializeU32(cursor, &count);
      constexpr uint32_t kMaxEncodedStructFields = 1U << 20;
      if (count > kMaxEncodedStructFields) {
        *out_status =
            StatusError(StatusCode::kCorrupt, "corrupt struct field count");
        return 0;
      }
      for (uint32_t i = 0; i < count; ++i) {
        std::string_view name;
        cursor += DeserializeStringView(cursor, &name);
        const bool present = *cursor++ != 0;
        if (!present) {
          continue;
        }
        const auto encoded_type = static_cast<uint8_t>(*cursor++);
        ValueType field_type = ValueType::kNull;
        uint8_t field_collation = 0;
        if (!DecodeValueTag(encoded_type, &field_type, &field_collation)) {
          *out_status = Status::kCorrupt;
          return 0;
        }
        const size_t consumed =
            SkipSerializedInto(cursor, field_type, out_status);
        if (*out_status != Status::kSuccess) {
          return 0;
        }
        cursor += consumed;
      }
      return static_cast<size_t>(cursor - src);
    }
  }
  *out_status = StatusError(StatusCode::kCorrupt, "undefined type");
  return 0;
}

StatusOr<size_t> Value::TrySkipSerialized(const char* src, ValueType as_type) {
  Status status = Status::kSuccess;
  const size_t skipped = SkipSerializedInto(src, as_type, &status);
  if (status != Status::kSuccess) {
    return status;
  }
  return skipped;
}

std::string FormatDoubleShortest(double value) {
  if (std::isnan(value)) {
    return "nan";
  }
  if (std::isinf(value)) {
    return value > 0 ? "inf" : "-inf";
  }
  std::array<char, 64> buffer{};
  auto [ptr, ec] =
      std::to_chars(buffer.data(), buffer.data() + buffer.size(), value);
  if (ec != std::errc()) {
    return std::to_string(value);
  }
  return {buffer.data(), static_cast<size_t>(ptr - buffer.data())};
}

[[nodiscard]] std::string Value::AsString() const {
  switch (type) {
    case ValueType::kNull:
      return "NULL";
    case ValueType::kInt64:
      if (IsUnsigned()) {
        return std::to_string(static_cast<uint64_t>(value.int_value));
      }
      return std::to_string(value.int_value);
    case ValueType::kDate:
      return FormatDateDaysForDisplay(value.int_value);
    case ValueType::kVarChar: {
      std::string escaped;
      escaped.reserve(value.varchar_value.size() + 2);
      json_text::AppendJsonString(escaped, value.varchar_value);
      return escaped;
    }
    case ValueType::kBytes: {
      if (IsVector()) {
        auto formatted = FormatVectorText(value.varchar_value);
        if (formatted.HasValue()) {
          return formatted.MoveValue();
        }
      }
      static constexpr std::string_view kHex = "0123456789abcdef";
      std::string out;
      out.reserve(value.varchar_value.size() + 3);
      out += "b\"";
      for (unsigned char byte : value.varchar_value) {
        if (byte == '\\') {
          out += "\\\\";
        } else if (byte == '"') {
          out += "\\\"";
        } else if (byte >= 0x20 && byte <= 0x7E) {
          out.push_back(static_cast<char>(byte));
        } else {
          out += "\\x";
          out.push_back(kHex[byte >> 4]);
          out.push_back(kHex[byte & 0x0F]);
        }
      }
      out.push_back('"');
      return out;
    }
    case ValueType::kDouble: {
      if (std::isnan(value.double_value)) {
        return "nan";
      }
      if (std::isinf(value.double_value)) {
        return value.double_value > 0 ? "inf" : "-inf";
      }
      std::array<char, 64> buffer{};
      auto [ptr, ec] = std::to_chars(
          buffer.data(), buffer.data() + buffer.size(), value.double_value);
      if (ec != std::errc()) {
        return std::to_string(value.double_value);
      }
      return {buffer.data(), static_cast<size_t>(ptr - buffer.data())};
    }
    case ValueType::kNumeric:
      return value.numeric_value.ToString();

    case ValueType::kArray: {
      const std::string prefix = "ARRAY<" + ArrayElementSqlType() + ">[";
      const auto& elements = ArrayElements();
      std::string out;
      out.reserve(prefix.size() + (elements.size() * 8) + 2);
      out.append(prefix);
      for (size_t i = 0; i < elements.size(); ++i) {
        if (i != 0) {
          out += ", ";
        }
        if (elements[i].type == ValueType::kVarChar) {
          json_text::AppendJsonString(out, elements[i].AsStringView());
        } else {
          out += elements[i].IsNull() ? "NULL" : elements[i].AsString();
        }
      }
      out += "]";
      return out;
    }
    case ValueType::kStruct: {
      std::string out = "{";
      const auto& fields = StructFields();
      for (size_t i = 0; i < fields.size(); ++i) {
        if (i != 0) {
          out += ",";
        }
        json_text::AppendJsonString(out, fields[i].first);
        out.push_back(':');
        const Value& field = fields[i].second;
        if (field.IsNull()) {
          out += "null";
        } else if (field.type == ValueType::kVarChar) {
          json_text::AppendJsonString(out, field.AsStringView());
        } else if (field.type == ValueType::kDate) {
          json_text::AppendJsonString(
              out, FormatDateDaysForDisplay(field.value.int_value));
        } else if (field.type == ValueType::kBytes) {
          if (field.IsVector()) {
            auto formatted = FormatVectorText(field.AsBytesView());
            if (formatted.HasValue()) {
              out += formatted.MoveValue();
            } else {
              json_text::AppendJsonString(out, field.AsBytesView());
            }
          } else {
            json_text::AppendJsonString(out, field.AsBytesView());
          }
        } else if (field.type == ValueType::kDouble) {
          const double d = field.value.double_value;
          if (std::isnan(d)) {
            out += "\"NaN\"";
          } else if (std::isinf(d)) {
            out += d > 0 ? "\"Infinity\"" : "\"-Infinity\"";
          } else {
            out += FormatDoubleShortest(d);
          }
        } else {
          out += field.AsString();
        }
      }
      out.push_back('}');
      return out;
    }
  }
  CHECK_MSG(false, "undefined type");
  return "";
}

namespace {
std::optional<IntervalValue> ParseAsInterval(std::string_view s) {
  if (auto parsed = IntervalValue::TryParse(s); parsed.HasValue()) {
    return parsed.MoveValue();
  }
  {
    return std::nullopt;
  }
}

uint64_t HashStringView(std::string_view text) {
  // 8-byte loads. Borrowed dictionary views are hashed on every probe, so
  // this stays branch-light. Equal byte strings still share one hash.
  constexpr uint64_t kMul = 0x100000001b3ULL;
  uint64_t h = 0xcbf29ce484222325ULL ^ (text.size() * kMul);
  const auto* bytes = reinterpret_cast<const unsigned char*>(text.data());
  size_t n = text.size();
  while (n >= 8) {
    uint64_t word = 0;
    std::memcpy(&word, bytes, sizeof(word));
    h = (h ^ word) * kMul;
    bytes += 8;
    n -= 8;
  }
  if (n >= 4) {
    uint32_t word = 0;
    std::memcpy(&word, bytes, sizeof(word));
    h = (h ^ word) * kMul;
    bytes += 4;
    n -= 4;
  }
  while (n != 0) {
    h = (h ^ bytes[0]) * kMul;
    ++bytes;
    --n;
  }
  h ^= h >> 33;
  h *= 0xff51afd7ed558ccdULL;
  h ^= h >> 33;
  // Zero is the "hash not computed" sentinel in StringPayload, so it must
  // never escape as a cached hash. Remap it to a high, well-mixed pattern
  // that is also distinct from the kNull hash (0x9e3779b97f4a7c15ULL); the
  // old remap collided with NULL even though the two values are never equal.
  return h == 0 ? 0xD1B54A32D192ED03ULL : h;
}

std::string_view TrimAsciiWhitespace(std::string_view s) {
  while (!s.empty() && (s.front() == ' ' || s.front() == '\t' ||
                        s.front() == '\n' || s.front() == '\r')) {
    s.remove_prefix(1);
  }
  while (!s.empty() && (s.back() == ' ' || s.back() == '\t' ||
                        s.back() == '\n' || s.back() == '\r')) {
    s.remove_suffix(1);
  }
  return s;
}

std::string UpperAscii(std::string_view s) {
  std::string out(s);
  for (char& c : out) {
    if (c >= 'a' && c <= 'z') {
      c = static_cast<char>(c - ('a' - 'A'));
    }
  }
  return out;
}

bool StartsWithAsciiIgnoreCase(std::string_view s, std::string_view prefix) {
  if (s.size() < prefix.size()) {
    return false;
  }
  for (size_t i = 0; i < prefix.size(); ++i) {
    char a = s[i];
    if (a >= 'a' && a <= 'z') {
      a = static_cast<char>(a - ('a' - 'A'));
    }
    if (a != prefix[i]) {
      return false;
    }
  }
  return true;
}

// Canonical element-type spelling for array comparison, ordering, hashing, and
// memcomparable keys. Documented SQL synonyms (DOUBLE/FLOAT/REAL,
// BIGINT/INTEGER/INT, VARCHAR/TEXT and parameterized STRING(n)) collapse to one
// spelling, and composite STRUCT<...>/ARRAY<...> types normalize recursively
// with struct field names stripped so ARRAY<STRUCT<x INT64>> and
// ARRAY<STRUCT<y INT64>> agree with bare STRUCT's name-blind equality.
std::string CanonicalArrayElementTypeImpl(std::string_view raw, size_t depth) {
  const std::string_view type = TrimAsciiWhitespace(raw);
  if (type.empty() || depth >= Value::kMaxArrayNestingDepth) {
    return std::string(type);
  }
  if (StartsWithAsciiIgnoreCase(type, "ARRAY<") && type.back() == '>') {
    const std::string_view inner = type.substr(6, type.size() - 7);
    return "ARRAY<" + CanonicalArrayElementTypeImpl(inner, depth + 1) + ">";
  }
  if (StartsWithAsciiIgnoreCase(type, "STRUCT<") && type.back() == '>') {
    const std::string_view inner =
        TrimAsciiWhitespace(type.substr(7, type.size() - 8));
    if (inner.empty()) {
      return "STRUCT<>";
    }
    std::string out = "STRUCT<";
    size_t start = 0;
    int bracket_depth = 0;
    bool in_backtick = false;
    bool first = true;
    auto emit_field = [&](std::string_view field_raw) {
      const std::string_view field = TrimAsciiWhitespace(field_raw);
      if (field.empty()) {
        return;
      }
      // Split optional leading field name from the field's SQL type.
      std::string_view field_type = field;
      if (field.front() == '`') {
        size_t close = 1;
        while (close < field.size() && field[close] != '`') {
          ++close;
        }
        if (close + 1 < field.size()) {
          const std::string_view rest =
              TrimAsciiWhitespace(field.substr(close + 1));
          if (!rest.empty()) {
            field_type = rest;
          }
        }
      } else {
        int fdepth = 0;
        size_t space = std::string_view::npos;
        for (size_t i = 0; i < field.size(); ++i) {
          const char ch = field[i];
          if (ch == '<' || ch == '(') {
            ++fdepth;
          } else if ((ch == '>' || ch == ')') && fdepth > 0) {
            --fdepth;
          } else if (fdepth == 0 &&
                     (ch == ' ' || ch == '\t' || ch == '\n' || ch == '\r')) {
            space = i;
            break;
          }
        }
        if (space != std::string_view::npos) {
          const std::string_view head = field.substr(0, space);
          const std::string_view rest =
              TrimAsciiWhitespace(field.substr(space + 1));
          // Keep anonymous "DOUBLE PRECISION" as a single type name.
          if (!(UpperAscii(head) == "DOUBLE" &&
                UpperAscii(rest) == "PRECISION") &&
              !rest.empty()) {
            field_type = rest;
          }
        }
      }
      if (!first) {
        out += ", ";
      }
      first = false;
      out += CanonicalArrayElementTypeImpl(field_type, depth + 1);
    };
    for (size_t i = 0; i < inner.size(); ++i) {
      const char ch = inner[i];
      if (ch == '`') {
        in_backtick = !in_backtick;
      } else if (!in_backtick) {
        if (ch == '<' || ch == '(') {
          ++bracket_depth;
        } else if ((ch == '>' || ch == ')') && bracket_depth > 0) {
          --bracket_depth;
        } else if (ch == ',' && bracket_depth == 0) {
          emit_field(inner.substr(start, i - start));
          start = i + 1;
        }
      }
    }
    emit_field(inner.substr(start));
    out.push_back('>');
    return out;
  }

  const size_t paren = type.find('(');
  const std::string bare = UpperAscii(TrimAsciiWhitespace(
      paren == std::string_view::npos ? type : type.substr(0, paren)));
  if (bare == "DOUBLE" || bare == "DOUBLE PRECISION" || bare == "FLOAT" ||
      bare == "FLOAT64" || bare == "REAL") {
    return "FLOAT64";
  }
  if (bare == "BIGINT" || bare == "INTEGER" || bare == "INT" ||
      bare == "INT64") {
    return "INT64";
  }
  if (bare == "VARCHAR" || bare == "TEXT" ||
      (bare == "STRING" && paren != std::string_view::npos)) {
    return "STRING";
  }
  if (bare == "STRING") {
    return "STRING";
  }
  return UpperAscii(type);
}

std::string CanonicalArrayElementType(std::string_view type) {
  return CanonicalArrayElementTypeImpl(type, 0);
}
}  // namespace

uint64_t OwnedValuePayload::StringHash(std::string_view text) const {
  StringPayload* owned =
      payload_ != nullptr && payload_->kind == ValuePayload::Kind::kString
          ? static_cast<StringPayload*>(
                payload_)  // NOLINT(cppcoreguidelines-pro-type-static-cast-downcast)
          : nullptr;
  // Values can carry borrowed views (including slices of another value).
  // Only cache a hash when the view denotes this owner's complete string.
  if (owned != nullptr && (owned->text.data() != text.data() ||
                           owned->text.size() != text.size())) {
    owned = nullptr;
  }
  if (owned != nullptr) {
    const uint64_t cached = owned->hash.load(std::memory_order_relaxed);
    if (cached == UINT64_MAX) {
      owned = nullptr;
    } else if (cached != 0) {
      return cached;
    }
  }
  const uint64_t hash = HashStringView(text);
  if (owned != nullptr && hash != UINT64_MAX) {
    owned->hash.store(hash, std::memory_order_relaxed);
  }
  return hash;
}
// NOLINTEND(cppcoreguidelines-pro-type-static-cast-downcast)

bool Value::EqualsSlow(const Value& rhs) const {
  if (type != rhs.type) {
    if (type == ValueType::kNumeric && rhs.type == ValueType::kInt64) {
      return rhs.IsUnsigned()
                 ? value.numeric_value.CompareWithUint64(
                       static_cast<uint64_t>(rhs.value.int_value)) == 0
                 : value.numeric_value.CompareWithInt64(rhs.value.int_value) ==
                       0;
    }
    if (type == ValueType::kInt64 && rhs.type == ValueType::kNumeric) {
      return IsUnsigned()
                 ? rhs.value.numeric_value.CompareWithUint64(
                       static_cast<uint64_t>(value.int_value)) == 0
                 : rhs.value.numeric_value.CompareWithInt64(value.int_value) ==
                       0;
    }
    if (type == ValueType::kNumeric && rhs.type == ValueType::kDouble) {
      if (std::isnan(rhs.value.double_value)) {
        return false;
      }
      return value.numeric_value.CompareWithDouble(rhs.value.double_value) == 0;
    }
    if (type == ValueType::kDouble && rhs.type == ValueType::kNumeric) {
      if (std::isnan(value.double_value)) {
        return false;
      }
      return rhs.value.numeric_value.CompareWithDouble(value.double_value) == 0;
    }
    if (type == ValueType::kInt64 && rhs.type == ValueType::kDouble) {
      if (std::isnan(rhs.value.double_value)) {
        return false;
      }
      const Numeric128 iv_num =
          IsUnsigned() ? Numeric128::FromUint64(
                             static_cast<uint64_t>(value.int_value), 0)
                       : Numeric128::FromInt64(value.int_value, 0);
      return iv_num.CompareWithDouble(rhs.value.double_value) == 0;
    }
    if (type == ValueType::kDouble && rhs.type == ValueType::kInt64) {
      if (std::isnan(value.double_value)) {
        return false;
      }
      const Numeric128 iv_num =
          rhs.IsUnsigned() ? Numeric128::FromUint64(
                                 static_cast<uint64_t>(rhs.value.int_value), 0)
                           : Numeric128::FromInt64(rhs.value.int_value, 0);
      return iv_num.CompareWithDouble(value.double_value) == 0;
    }
    return false;
  }
  switch (type) {
    case ValueType::kNull:
      return true;
    case ValueType::kInt64:
      if (IsUnsigned() != rhs.IsUnsigned()) {
        if (value.int_value < 0 || rhs.value.int_value < 0) {
          return false;
        }
      }
      return value.int_value == rhs.value.int_value;
    case ValueType::kDate:
      return value.int_value == rhs.value.int_value;
    case ValueType::kVarChar: {
      std::string_view sv1 = value.varchar_value;
      std::string_view sv2 = rhs.value.varchar_value;
      if (IsInterval() != rhs.IsInterval()) {
        return false;
      }
      if (sv1 == sv2) {
        return true;
      }
      // Only tagged INTERVAL values use interval equivalence. Canonical
      // renderings contain a space; ordinary strings retain byte equality.
      if (!ViewContainsSpace(sv1) || !ViewContainsSpace(sv2)) {
        return false;
      }
      if (IsInterval() && rhs.IsInterval()) {
        const auto iv1 = ParseAsInterval(sv1);
        const auto iv2 = ParseAsInterval(sv2);
        if (iv1 && iv2) {
          return *iv1 == *iv2;
        }
      }
      return false;
    }
    case ValueType::kBytes:
      if (IsVector() != rhs.IsVector()) {
        return false;
      }
      return value.varchar_value == rhs.value.varchar_value;
    case ValueType::kDouble: {
      const double lhs = value.double_value;
      const double rhs_double = rhs.value.double_value;
      // Exact equality, canonicalized like std::hash<Value>: every NaN
      // compares equal to every other NaN (all NaNs fold into one hash
      // bucket) and -0.0 equals +0.0.  The previous 1e-9 epsilon made
      // equality non-transitive, contradicted operator< and std::hash, and
      // merged distinct group keys; comparison sites that need fuzzy
      // matching (e.g. accumulated sums) must opt in explicitly.
      if (std::isnan(lhs) && std::isnan(rhs_double)) {
        return true;
      }
      return lhs == rhs_double;
    }
    case ValueType::kNumeric:
      return Numeric128::Compare(value.numeric_value,
                                 rhs.value.numeric_value) == 0;
    case ValueType::kArray:
      return CanonicalArrayElementType(ArrayElementSqlType()) ==
                 CanonicalArrayElementType(rhs.ArrayElementSqlType()) &&
             ArrayElements() == rhs.ArrayElements();
    case ValueType::kStruct: {
      const auto& lhs_fields = StructFields();
      const auto& rhs_fields = rhs.StructFields();
      if (lhs_fields.size() != rhs_fields.size()) {
        return false;
      }
      for (size_t i = 0; i < lhs_fields.size(); ++i) {
        if (lhs_fields[i].second != rhs_fields[i].second) {
          return false;
        }
      }
      return true;
    }
  }
  CHECK_MSG(false, "undefined type");
  return false;
}

namespace {
std::string EncodeMemcomparableFormatInteger(int64_t in) {
  std::string ret(1 + 8, '\0');
  ret[0] = static_cast<char>(ValueType::kInt64);  // Embeds prefix.
  const uint64_t be = htobe64(static_cast<uint64_t>(in));
  ::memcpy(ret.data() + 1, &be, 8);
  ret[1] ^= static_cast<char>(0x80);  // plus/minus sign.
  return ret;
}

constexpr uint8_t kMemcomparableUint64 = 6;
constexpr uint8_t kMemcomparableInterval = 7;
constexpr uint8_t kMemcomparableBytes = 8;
constexpr uint8_t kMemcomparableVector = 9;
constexpr uint8_t kMemcomparableStruct = 10;
constexpr uint8_t kMemcomparableNumeric = 11;

std::string EncodeMemcomparableFormatUint64(int64_t in) {
  std::string ret(1 + 8, '\0');
  ret[0] = static_cast<char>(kMemcomparableUint64);  // Embeds UINT64 prefix.
  const uint64_t be = htobe64(static_cast<uint64_t>(in));
  ::memcpy(ret.data() + 1, &be, 8);
  return ret;
}

StatusOr<size_t> DecodeMemcomparableFormatInteger(const char* src,
                                                  const char* end,
                                                  int64_t* dst) {
  if (static_cast<size_t>(end - src) < sizeof(uint64_t)) {
    return StatusError(StatusCode::kCorrupt,
                       "corrupt memcomparable integer: truncated");
  }
  uint64_t loaded = 0;
  ::memcpy(&loaded, src, sizeof(loaded));
  // Undo the sign flip the encoder applied to the top bit of the big-endian
  // image. XOR must happen after byte-swap so the fix lands on bit 63 on any
  // host endianness (XORing before the swap only works on little-endian).
  *dst = static_cast<int64_t>(be64toh(loaded) ^ (uint64_t{1} << 63));
  return sizeof(int64_t);
}

std::string EncodeMemcomparableFormatVarchar(std::string_view in) {
  if (in.empty()) {
    return {'\x02', '\0', '\0', '\0', '\0', '\0', '\0', '\0', '\0', '\0'};
  }
  std::string ret(1 + ((in.size() + 7) / 8 * 9), '\0');
  ret[0] = static_cast<char>(ValueType::kVarChar);  // Embeds prefix.
  char* dst = ret.data() + 1;
  const char* src = in.data();
  const size_t size = in.size();
  for (size_t i = 0;; i += 8) {
    if (9 <= size - i) {
      ::memcpy(dst, src, 8);
      dst += 8;
      src += 8;
      *dst++ = 9;
    } else {
      // Final 1~8 bytes.
      ::memcpy(dst, src, size - i);
      dst += 8;
      *dst++ = static_cast<char>((size % 8) + (size % 8 == 0 ? 8 : 0));
      return ret;
    }
  }
}

StatusOr<size_t> DecodeMemcomparableFormatVarchar(const char* src,
                                                  const char* end,
                                                  std::string* dst) {
  dst->clear();
  const char* buffer = nullptr;
  const char* const initial_offset = src;
  for (size_t size = 0;;) {
    if (static_cast<size_t>(end - src) < 9) {
      return StatusError(StatusCode::kCorrupt,
                         "corrupt memcomparable varchar: truncated");
    }
    buffer = src;
    const size_t offset = dst->size();
    // The flag byte is unsigned; reading it as signed char would turn a
    // corrupt 0x80..0xFF image into a negative length and an underflowing
    // size_t accumulator.
    const auto flag = static_cast<unsigned char>(buffer[8]);
    if (flag == 9) {
      // Continuation group: eight payload bytes follow.
      size += 8;
      dst->resize(size);
      ::memcpy(dst->data() + offset, buffer, 8);
      src += 9;
    } else if (flag == 0) {
      // Empty-string encoding: the encoder emits a single all-zero group for
      // "". Consume the group and leave dst empty.
      if (src != initial_offset ||
          !std::all_of(buffer, buffer + 8, [](char c) { return c == '\0'; })) {
        return StatusError(StatusCode::kCorrupt,
                           "corrupt memcomparable varchar length");
      }
      src += 9;
      break;
    } else if (8 < flag) {
      return StatusError(StatusCode::kCorrupt,
                         "corrupt memcomparable varchar length");
    } else {
      if (!std::all_of(buffer + flag, buffer + 8,
                       [](char c) { return c == '\0'; })) {
        return StatusError(StatusCode::kCorrupt,
                           "corrupt memcomparable varchar padding");
      }
      size += flag;
      src += 9;
      dst->resize(size);
      ::memcpy(dst->data() + offset, buffer, flag);
      break;
    }
  }
  return static_cast<size_t>(src - initial_offset);
}

std::string EncodeMemcomparableFormatDouble(double in) {
  // Single source of truth: the pointer-taking encoder used by index keys.
  // Keeping the byte-order/NaN transform in two places let them drift apart
  // between index-key encoding and string-based encoding.
  std::string ret(1 + 8, '\0');
  [[maybe_unused]] const size_t written =
      EncodeMemcomparableFormatDoubleTo(ret.data(), in);
  assert(written == ret.size());
  return ret;
}

StatusOr<size_t> DecodeMemcomparableFormatDouble(const char* src,
                                                 const char* end, double* dst) {
  if (static_cast<size_t>(end - src) < sizeof(int64_t)) {
    return StatusError(StatusCode::kCorrupt,
                       "corrupt memcomparable double: truncated");
  }
  int64_t loaded = 0;
  std::memcpy(&loaded, src, sizeof(int64_t));
  uint64_t code = be64toh(static_cast<uint64_t>(loaded));
  if (0 < (src[0] & 0x80)) {
    code ^= 1LLU << 63;
  } else {
    code = ~code;
  }
  std::memcpy(dst, &code, sizeof(*dst));
  return sizeof(double);
}

StatusOr<size_t> DecodeMemcomparableFormatNumeric(const char* src,
                                                  const char* end,
                                                  Numeric128* dst) {
  if (src == end) {
    return StatusError(StatusCode::kCorrupt,
                       "corrupt memcomparable numeric: truncated");
  }
  const char* cursor = src;
  const auto sign = static_cast<uint8_t>(*cursor++);
  if (sign == 0x80U) {
    *dst = Numeric128::Zero(0);
    return 1;
  }
  if (sign != 0xFFU && sign != 0x00U) {
    return StatusError(StatusCode::kCorrupt,
                       "corrupt memcomparable numeric: invalid sign byte");
  }
  const bool neg = (sign == 0x00U);
  if (cursor == end) {
    return StatusError(StatusCode::kCorrupt,
                       "corrupt memcomparable numeric: missing exponent");
  }
  const auto raw_exp = static_cast<uint8_t>(*cursor++);
  const uint8_t exp_byte = neg ? static_cast<uint8_t>(~raw_exp) : raw_exp;
  const int exponent = static_cast<int>(exp_byte) - 64;
  if (exponent < -37 || exponent > 38) {
    return StatusError(StatusCode::kCorrupt,
                       "corrupt memcomparable numeric: exponent out of range");
  }
  const uint8_t term = neg ? uint8_t{0xFF} : uint8_t{0x00};
  std::string digits;
  digits.reserve(Numeric128::kMaxPrecision);
  bool found_term = false;
  while (cursor < end) {
    const auto raw = static_cast<uint8_t>(*cursor++);
    if (raw == term) {
      found_term = true;
      break;
    }
    const uint8_t d = neg ? static_cast<uint8_t>(~raw) : raw;
    if (d < 1 || d > 10 || digits.size() >= Numeric128::kMaxPrecision) {
      return StatusError(StatusCode::kCorrupt,
                         "corrupt memcomparable numeric: invalid digit");
    }
    digits.push_back(static_cast<char>('0' + (d - 1)));
  }
  if (!found_term || digits.empty() || digits.front() == '0') {
    return StatusError(StatusCode::kCorrupt,
                       "corrupt memcomparable numeric: malformed mantissa");
  }
  int scale = static_cast<int>(digits.size()) - exponent;
  scale = std::max(scale, 0);
  if (std::cmp_greater(scale, Numeric128::kMaxScale)) {
    return StatusError(StatusCode::kCorrupt,
                       "corrupt memcomparable numeric: scale out of range");
  }
  std::string decimal;
  decimal.reserve(digits.size() + 12);
  if (neg) {
    decimal.push_back('-');
  }
  decimal.append("0.");
  decimal.append(digits);
  decimal.push_back('e');
  decimal.append(std::to_string(exponent));
  auto parsed = Numeric128::Parse(decimal, Numeric128::kMaxPrecision,
                                  static_cast<uint8_t>(scale));
  if (!parsed.HasValue()) {
    return StatusError(
        StatusCode::kCorrupt,
        "corrupt memcomparable numeric: " + parsed.GetStatus().GetMessage());
  }
  *dst = parsed.Value();
  return static_cast<size_t>(cursor - src);
}
}  // anonymous namespace

StatusOr<std::string> Value::TryEncodeMemcomparableFormat() const {
  switch (type) {
    case ValueType::kNull:
      // NULL keys are real index keys (the table has one row per NULL that
      // indexes the column): encode as the bare type tag.  kNull is the
      // smallest tag, so NULL entries sort below every encoded value,
      // matching SQL's "NULLS FIRST" scan order.  Callers that must reject
      // NULL keys (unique-collision checks) test the Value directly.
      return std::string(1, static_cast<char>(ValueType::kNull));
    case ValueType::kInt64:
      if (IsUnsigned()) {
        return EncodeMemcomparableFormatUint64(value.int_value);
      }
      return EncodeMemcomparableFormatInteger(value.int_value);
    case ValueType::kDate: {
      std::string encoded = EncodeMemcomparableFormatInteger(value.int_value);
      encoded[0] = static_cast<char>(ValueType::kDate);
      return encoded;
    }
    case ValueType::kVarChar:
      if (IsInterval()) {
        ASSIGN_OR_RETURN(IntervalValue, interval,
                         IntervalValue::TryParse(value.varchar_value));
        std::string encoded(1, static_cast<char>(kMemcomparableInterval));
        for (int64_t part : {interval.months, interval.days, interval.nanos}) {
          encoded += EncodeMemcomparableFormatInteger(part).substr(1);
        }
        return encoded;
      }
      return EncodeMemcomparableFormatVarchar(value.varchar_value);
    case ValueType::kBytes: {
      std::string encoded =
          EncodeMemcomparableFormatVarchar(value.varchar_value);
      encoded[0] = static_cast<char>(IsVector() ? kMemcomparableVector
                                                : kMemcomparableBytes);
      return encoded;
    }
    case ValueType::kDouble:
      return EncodeMemcomparableFormatDouble(value.double_value);
    case ValueType::kNumeric: {
      std::string encoded(1, static_cast<char>(kMemcomparableNumeric));
      value.numeric_value.AppendMemcomparable(&encoded);
      return encoded;
    }
    case ValueType::kArray: {
      std::string encoded(1, static_cast<char>(ValueType::kArray));
      const auto& elements = ArrayElements();
      constexpr size_t kMaxEncodedArrayElements = 1U << 20;
      if (elements.size() > kMaxEncodedArrayElements) {
        return StatusError(StatusCode::kTooBigData,
                           "array has too many elements to encode");
      }
      const auto count = static_cast<uint32_t>(elements.size());
      const uint32_t be = htobe32(count);
      encoded.append(reinterpret_cast<const char*>(&be), sizeof(be));
      const std::string element_type =
          CanonicalArrayElementType(ArrayElementSqlType());
      if (element_type.size() > std::numeric_limits<bin_size_t>::max()) {
        return StatusError(StatusCode::kTooBigData,
                           "array type name too long to encode");
      }
      encoded.append(element_type);
      encoded.push_back('\0');
      for (const Value& element : elements) {
        if (element.IsNull()) {
          encoded.push_back(0);
          continue;
        }
        encoded.push_back(1);
        ASSIGN_OR_RETURN(std::string, element_encoded,
                         element.TryEncodeMemcomparableFormat());
        encoded += element_encoded;
      }
      return encoded;
    }
    case ValueType::kStruct: {
      std::string encoded(1, static_cast<char>(kMemcomparableStruct));
      const auto& fields = StructFields();
      constexpr size_t kMaxEncodedStructFields = 1U << 20;
      if (fields.size() > kMaxEncodedStructFields) {
        return StatusError(StatusCode::kTooBigData,
                           "struct has too many fields to encode");
      }
      const uint32_t be_count = htobe32(static_cast<uint32_t>(fields.size()));
      encoded.append(reinterpret_cast<const char*>(&be_count),
                     sizeof(be_count));
      for (const auto& [name, field] : fields) {
        if (name.size() > std::numeric_limits<bin_size_t>::max()) {
          return StatusError(StatusCode::kTooBigData,
                             "struct field name too long to encode");
        }
        const uint16_t be_len = htobe16(static_cast<uint16_t>(name.size()));
        encoded.append(reinterpret_cast<const char*>(&be_len), sizeof(be_len));
        encoded.append(name);
        if (field.IsNull()) {
          encoded.push_back(0);
          continue;
        }
        encoded.push_back(1);
        ASSIGN_OR_RETURN(std::string, field_encoded,
                         field.TryEncodeMemcomparableFormat());
        encoded += field_encoded;
      }
      return encoded;
    }
  }
  CHECK_MSG(false, "undefined type");
  return std::string();
}

void Value::ThrowAsInt64() {
  throw std::runtime_error("AsInt64 called on non-int64 value");
}

void Value::ThrowAsDouble() {
  throw std::runtime_error("AsDouble called on non-double value");
}

void Value::ThrowAsNumeric() {
  throw std::runtime_error("AsNumeric called on non-numeric value");
}

void Value::ThrowAsStringView() {
  throw std::runtime_error("AsStringView called on non-varchar value");
}

namespace {
size_t EncodeMemcomparableFormatVarcharTo(char* dst, std::string_view in) {
  if (in.empty()) {
    dst[0] = '\x02';
    std::memset(dst + 1, 0, 9);
    return 10;
  }
  dst[0] = static_cast<char>(ValueType::kVarChar);
  char* d = dst + 1;
  const char* src = in.data();
  const size_t size = in.size();
  for (size_t i = 0;; i += 8) {
    if (9 <= size - i) {
      std::memcpy(d, src, 8);
      d += 8;
      src += 8;
      *d++ = 9;
    } else {
      std::memcpy(d, src, size - i);
      std::memset(d + (size - i), 0, 8 - (size - i));
      d += 8;
      *d++ = static_cast<char>((size % 8) + (size % 8 == 0 ? 8 : 0));
      return static_cast<size_t>(d - dst);
    }
  }
}

}  // namespace

size_t Value::EncodeMemcomparableFormatTo(char* dst) const {
  switch (type) {
    case ValueType::kNull:
      dst[0] = static_cast<char>(ValueType::kNull);
      return 1;
    case ValueType::kInt64:
      if (IsUnsigned()) {
        return EncodeMemcomparableFormatUint64To(dst, value.int_value);
      }
      return EncodeMemcomparableFormatIntegerTo(dst, value.int_value);
    case ValueType::kDate: {
      const size_t n = EncodeMemcomparableFormatIntegerTo(dst, value.int_value);
      dst[0] = static_cast<char>(ValueType::kDate);
      return n;
    }
    case ValueType::kVarChar:
      if (IsInterval()) {
        const auto encoded = EncodeMemcomparableFormat();
        std::copy(encoded.begin(), encoded.end(), dst);
        return encoded.size();
      }
      return EncodeMemcomparableFormatVarcharTo(dst, value.varchar_value);
    case ValueType::kBytes: {
      const size_t n =
          EncodeMemcomparableFormatVarcharTo(dst, value.varchar_value);
      dst[0] = static_cast<char>(IsVector() ? kMemcomparableVector
                                            : kMemcomparableBytes);
      return n;
    }
    case ValueType::kDouble:
      return EncodeMemcomparableFormatDoubleTo(dst, value.double_value);
    case ValueType::kNumeric: {
      std::string encoded(1, static_cast<char>(kMemcomparableNumeric));
      value.numeric_value.AppendMemcomparable(&encoded);
      std::ranges::copy(encoded, dst);
      return encoded.size();
    }
    case ValueType::kArray: {
      const auto& elements = ArrayElements();
      constexpr size_t kMaxEncodedArrayElements = 1U << 20;
      if (elements.size() > kMaxEncodedArrayElements) {
        throw std::runtime_error("array has too many elements to encode");
      }
      char* cursor = dst;
      *cursor++ = static_cast<char>(ValueType::kArray);
      const uint32_t count = htobe32(static_cast<uint32_t>(elements.size()));
      std::memcpy(cursor, &count, sizeof(count));
      cursor += sizeof(count);
      const std::string sql_type =
          CanonicalArrayElementType(ArrayElementSqlType());
      std::memcpy(cursor, sql_type.data(), sql_type.size());
      cursor += sql_type.size();
      *cursor++ = '\0';
      for (const Value& element : elements) {
        *cursor++ = element.IsNull() ? 0 : 1;
        if (!element.IsNull()) {
          cursor += element.EncodeMemcomparableFormatTo(cursor);
        }
      }
      return static_cast<size_t>(cursor - dst);
    }
    case ValueType::kStruct: {
      const auto& fields = StructFields();
      constexpr size_t kMaxEncodedStructFields = 1U << 20;
      if (fields.size() > kMaxEncodedStructFields) {
        throw std::runtime_error("struct has too many fields to encode");
      }
      char* cursor = dst;
      *cursor++ = static_cast<char>(kMemcomparableStruct);
      const uint32_t be_count = htobe32(static_cast<uint32_t>(fields.size()));
      std::memcpy(cursor, &be_count, sizeof(be_count));
      cursor += sizeof(be_count);
      for (const auto& [name, field] : fields) {
        if (name.size() > std::numeric_limits<bin_size_t>::max()) {
          throw std::runtime_error("struct field name too long to encode");
        }
        const uint16_t be_len = htobe16(static_cast<uint16_t>(name.size()));
        std::memcpy(cursor, &be_len, sizeof(be_len));
        cursor += sizeof(be_len);
        cursor = std::ranges::copy(name, cursor).out;
        *cursor++ = field.IsNull() ? 0 : 1;
        if (!field.IsNull()) {
          cursor += field.EncodeMemcomparableFormatTo(cursor);
        }
      }
      return static_cast<size_t>(cursor - dst);
    }
  }
  throw std::runtime_error("undefined type");
}

size_t Value::DecodeMemcomparableFormatBounded(const char* src, size_t avail) {
  // Legacy throwing entry point: every malformed-key condition is detected
  // by the Status-returning decoder and converted at this one boundary via
  // the exc shim.  Keeping the ad-hoc throw sites here had let errors escape
  // as raw exceptions instead of the engine's Status vocabulary.
  return ExcShimUnwrap<size_t>(
      Value().TryDecodeMemcomparableFormat(std::string_view(src, avail)),
      "Value::DecodeMemcomparableFormatBounded");
}

StatusOr<size_t> Value::TryDecodeMemcomparableFormat(std::string_view src) try {
  // Decode into a local Value and commit via noexcept move-assignment only on
  // success so failures (including bad_alloc) never leave `*this` half-written
  // and never allocate inside a destructor.
  Value decoded;
  const auto publish = [this, &decoded](size_t bytes) -> StatusOr<size_t> {
    *this = std::move(decoded);
    return bytes;
  };

  const char* cursor = src.data();
  const char* const end = src.data() + src.size();
  if (cursor == end) {
    return StatusError(StatusCode::kCorrupt,
                       "corrupt memcomparable value: empty buffer");
  }
  const auto prefix = static_cast<uint8_t>(*cursor++);
  decoded.collation_ = 0;
  static thread_local size_t memcmp_decode_depth = 0;
  switch (prefix) {
    case static_cast<uint8_t>(ValueType::kNull):
      // Mirror of the 1-byte NULL encoding above: an index key carrying a
      // NULL component decodes back to a NULL value consuming exactly one
      // byte (key-only reads never dereference `value` further).
      return publish(1);
    case static_cast<uint8_t>(ValueType::kInt64): {
      decoded.type = ValueType::kInt64;
      ASSIGN_OR_RETURN(size_t, len,
                       DecodeMemcomparableFormatInteger(
                           cursor, end, &decoded.value.int_value));
      return publish(len + 1);
    }
    case kMemcomparableInterval: {
      IntervalValue interval;
      for (int64_t* part :
           {&interval.months, &interval.days, &interval.nanos}) {
        ASSIGN_OR_RETURN(size_t, consumed,
                         DecodeMemcomparableFormatInteger(cursor, end, part));
        cursor += consumed;
      }
      ASSIGN_OR_RETURN(std::string, text, interval.TryToString());
      decoded = Value(std::move(text)).WithInterval();
      return publish(static_cast<size_t>(cursor - src.data()));
    }
    case kMemcomparableUint64: {
      decoded.type = ValueType::kInt64;
      decoded.collation_ = 3;
      if (static_cast<size_t>(end - cursor) < sizeof(uint64_t)) {
        return StatusError(StatusCode::kCorrupt,
                           "corrupt memcomparable uint64: truncated");
      }
      uint64_t loaded = 0;
      ::memcpy(&loaded, cursor, sizeof(loaded));
      decoded.value.int_value = static_cast<int64_t>(be64toh(loaded));
      return publish(sizeof(uint64_t) + 1);
    }
    case static_cast<uint8_t>(ValueType::kDate): {
      decoded.type = ValueType::kDate;
      int64_t days = 0;
      ASSIGN_OR_RETURN(size_t, len,
                       DecodeMemcomparableFormatInteger(cursor, end, &days));
      if (days < kDateMinDays || days > kDateMaxDays) {
        return StatusError(
            StatusCode::kCorrupt,
            "corrupt memcomparable date: day count out of range");
      }
      decoded.value.int_value = days;
      return publish(len + 1);
    }
    case static_cast<uint8_t>(ValueType::kVarChar): {
      decoded.type = ValueType::kVarChar;
      ASSIGN_OR_RETURN(size_t, len,
                       DecodeMemcomparableFormatVarchar(
                           cursor, end, &decoded.owned_data.Mutable()));
      decoded.value.varchar_value = decoded.owned_data;
      return publish(len + 1);
    }
    case kMemcomparableBytes:
    case kMemcomparableVector: {
      decoded.type = ValueType::kBytes;
      if (prefix == kMemcomparableVector) {
        decoded.collation_ = kVectorCollationTag;
      }
      ASSIGN_OR_RETURN(size_t, len,
                       DecodeMemcomparableFormatVarchar(
                           cursor, end, &decoded.owned_data.Mutable()));
      decoded.value.varchar_value = decoded.owned_data;
      return publish(len + 1);
    }
    case static_cast<uint8_t>(ValueType::kDouble): {
      decoded.type = ValueType::kDouble;
      ASSIGN_OR_RETURN(size_t, len,
                       DecodeMemcomparableFormatDouble(
                           cursor, end, &decoded.value.double_value));
      return publish(len + 1);
    }
    case kMemcomparableNumeric: {
      decoded.type = ValueType::kNumeric;
      Numeric128 num;
      ASSIGN_OR_RETURN(size_t, len,
                       DecodeMemcomparableFormatNumeric(cursor, end, &num));
      decoded.value.numeric_value = num;
      return publish(len + 1);
    }
    case static_cast<uint8_t>(ValueType::kArray): {
      if (memcmp_decode_depth >= kMaxArrayNestingDepth) {
        return StatusError(
            StatusCode::kCorrupt,
            "corrupt memcomparable array: nesting depth exceeded");
      }
      struct DepthGuard {
        DepthGuard(const DepthGuard&) = delete;
        DepthGuard(DepthGuard&&) = delete;
        DepthGuard& operator=(const DepthGuard&) = delete;
        DepthGuard& operator=(DepthGuard&&) = delete;
        DepthGuard() { ++memcmp_decode_depth; }
        ~DepthGuard() { --memcmp_decode_depth; }
      } guard;
      decoded.type = ValueType::kArray;
      const char* p = cursor;
      uint32_t be = 0;
      if (static_cast<size_t>(end - p) < sizeof(be)) {
        return StatusError(StatusCode::kCorrupt,
                           "corrupt memcomparable array: truncated");
      }
      std::memcpy(&be, p, sizeof(be));
      p += sizeof(be);
      const uint32_t count = be32toh(be);
      const char* type_begin = p;
      // Bounded scan: a corrupt image without a terminator must not walk off
      // the key buffer, and the cap matches CheckSerializable / encode.
      while (p != end && *p != '\0') {
        if (std::cmp_greater_equal(p - type_begin,
                                   std::numeric_limits<bin_size_t>::max())) {
          return StatusError(StatusCode::kCorrupt,
                             "corrupt memcomparable array type name");
        }
        ++p;
      }
      if (p == end) {
        return StatusError(StatusCode::kCorrupt,
                           "corrupt memcomparable array type name");
      }
      // Canonicalize legacy or synonym element type spellings (e.g. "DOUBLE",
      // "BIGINT", "STRING(10)") written by older encoders or in-tree producers
      // rather than rejecting persisted index keys as corrupt.
      std::string sql_type(
          CanonicalArrayElementType(std::string_view(type_begin, p)));
      ++p;
      // The count comes from the encoded image; a corrupt key may carry an
      // absurd value, so reject reservations beyond any real page-sized
      // array or beyond the remaining byte budget (each element consumes at
      // least one presence byte) instead of attempting a multi-megabyte
      // allocation per nested frame.
      constexpr uint32_t kMaxEncodedArrayElements = 1U << 20;
      if (count > kMaxEncodedArrayElements ||
          std::cmp_greater(count, end - p)) {
        return StatusError(StatusCode::kCorrupt,
                           "corrupt memcomparable array element count");
      }
      std::vector<Value> elements;
      elements.reserve(count);
      for (uint32_t i = 0; i < count; ++i) {
        if (p == end) {
          return StatusError(StatusCode::kCorrupt,
                             "corrupt memcomparable array: truncated");
        }
        const auto present = static_cast<uint8_t>(*p++);
        if (present == 0) {
          elements.emplace_back();
          continue;
        }
        if (present != 1) {
          return StatusError(StatusCode::kCorrupt,
                             "corrupt memcomparable array element presence");
        }
        Value element;
        std::string_view rest(p, static_cast<size_t>(end - p));
        ASSIGN_OR_RETURN(size_t, advanced,
                         element.TryDecodeMemcomparableFormat(rest));
        if (element.IsNull()) {
          return StatusError(
              StatusCode::kCorrupt,
              "corrupt memcomparable array non-null element is null");
        }
        p += advanced;
        elements.push_back(std::move(element));
      }
      decoded.owned_data.SetArray(std::make_unique<ArrayPayload>());
      decoded.owned_data.Array()->element_sql_type = std::move(sql_type);
      decoded.owned_data.Array()->elements = std::move(elements);
      return publish(static_cast<size_t>(p - cursor) + 1);
    }
    case kMemcomparableStruct: {
      if (memcmp_decode_depth >= kMaxArrayNestingDepth) {
        return StatusError(
            StatusCode::kCorrupt,
            "corrupt memcomparable struct: nesting depth exceeded");
      }
      struct DepthGuard {
        DepthGuard(const DepthGuard&) = delete;
        DepthGuard(DepthGuard&&) = delete;
        DepthGuard& operator=(const DepthGuard&) = delete;
        DepthGuard& operator=(DepthGuard&&) = delete;
        DepthGuard() { ++memcmp_decode_depth; }
        ~DepthGuard() { --memcmp_decode_depth; }
      } guard;
      decoded.type = ValueType::kStruct;
      const char* p = cursor;
      uint32_t be_count = 0;
      if (static_cast<size_t>(end - p) < sizeof(be_count)) {
        return StatusError(StatusCode::kCorrupt,
                           "corrupt memcomparable struct: truncated");
      }
      std::memcpy(&be_count, p, sizeof(be_count));
      p += sizeof(be_count);
      const uint32_t count = be32toh(be_count);
      constexpr uint32_t kMaxEncodedStructFields = 1U << 20;
      if (count > kMaxEncodedStructFields || std::cmp_greater(count, end - p)) {
        return StatusError(StatusCode::kCorrupt,
                           "corrupt memcomparable struct field count");
      }
      std::vector<std::pair<std::string, Value>> fields;
      fields.reserve(count);
      for (uint32_t i = 0; i < count; ++i) {
        uint16_t be_len = 0;
        if (static_cast<size_t>(end - p) < sizeof(be_len)) {
          return StatusError(StatusCode::kCorrupt,
                             "corrupt memcomparable struct: truncated");
        }
        std::memcpy(&be_len, p, sizeof(be_len));
        p += sizeof(be_len);
        const uint16_t name_len = be16toh(be_len);
        if (static_cast<size_t>(end - p) < (size_t{name_len} + 1)) {
          return StatusError(StatusCode::kCorrupt,
                             "corrupt memcomparable struct: truncated");
        }
        std::string name(p, name_len);
        p += name_len;
        const auto present = static_cast<uint8_t>(*p++);
        if (present == 0) {
          fields.emplace_back(std::move(name), Value{});
          continue;
        }
        if (present != 1) {
          return StatusError(StatusCode::kCorrupt,
                             "corrupt memcomparable struct field presence");
        }
        Value field_val;
        std::string_view rest(p, static_cast<size_t>(end - p));
        ASSIGN_OR_RETURN(size_t, advanced,
                         field_val.TryDecodeMemcomparableFormat(rest));
        if (field_val.IsNull()) {
          return StatusError(
              StatusCode::kCorrupt,
              "corrupt memcomparable struct non-null field is null");
        }
        p += advanced;
        fields.emplace_back(std::move(name), std::move(field_val));
      }
      decoded.owned_data.SetStruct(std::make_unique<StructPayload>());
      decoded.owned_data.Struct()->fields = std::move(fields);
      return publish(static_cast<size_t>(p - cursor) + 1);
    }
    default:
      break;
  }
  return StatusError(StatusCode::kCorrupt, "broken data");
} catch (const std::bad_alloc&) {
  return StatusError(StatusCode::kMemoryLimitExceeded,
                     "out of memory decoding memcomparable value");
}

bool Value::LessSlow(const Value& rhs) const {
  return ExcShimUnwrap(TryLess(rhs), "Value::operator<");
}

int Value::CompareCollatedString(const Value& rhs) const {
  return CompareWithCollation(*this, rhs);
}

StatusOr<bool> Value::TryLess(const Value& rhs) const {
  if (type != rhs.type) {
    if (type == ValueType::kNumeric && rhs.type == ValueType::kInt64) {
      const int cmp =
          rhs.IsUnsigned()
              ? value.numeric_value.CompareWithUint64(
                    static_cast<uint64_t>(rhs.value.int_value))
              : value.numeric_value.CompareWithInt64(rhs.value.int_value);
      return cmp < 0;
    }
    if (type == ValueType::kInt64 && rhs.type == ValueType::kNumeric) {
      const int cmp =
          IsUnsigned()
              ? rhs.value.numeric_value.CompareWithUint64(
                    static_cast<uint64_t>(value.int_value))
              : rhs.value.numeric_value.CompareWithInt64(value.int_value);
      return cmp > 0;
    }
    if (type == ValueType::kNumeric && rhs.type == ValueType::kDouble) {
      if (std::isnan(rhs.value.double_value)) {
        return false;  // GoogleSQL: NaN < numbers
      }
      return value.numeric_value.CompareWithDouble(rhs.value.double_value) < 0;
    }
    if (type == ValueType::kDouble && rhs.type == ValueType::kNumeric) {
      if (std::isnan(value.double_value)) {
        return true;  // GoogleSQL: NaN < numbers
      }
      return rhs.value.numeric_value.CompareWithDouble(value.double_value) > 0;
    }
    return StatusError(StatusCode::kInvalidArgument,
                       "Different type cannot be compared.");
  }
  switch (type) {
    case ValueType::kNull:
      return StatusError(StatusCode::kInvalidArgument,
                         "Unknown type cannot be compared.");
    case ValueType::kInt64: {
      if (IsUnsigned() || rhs.IsUnsigned()) {
        const bool mixed = IsUnsigned() != rhs.IsUnsigned();
        const auto lhs_u = static_cast<uint64_t>(value.int_value);
        const auto rhs_u = static_cast<uint64_t>(rhs.value.int_value);
        const bool lhs_neg = !IsUnsigned() && value.int_value < 0;
        const bool rhs_neg = !rhs.IsUnsigned() && rhs.value.int_value < 0;
        if (!mixed) {
          return lhs_u < rhs_u;
        }
        if (lhs_neg) {
          return true;
        }
        if (rhs_neg) {
          return false;
        }
        return lhs_u < rhs_u;
      }
      return value.int_value < rhs.value.int_value;
    }
    case ValueType::kDate:
      return value.int_value < rhs.value.int_value;
    case ValueType::kVarChar: {
      if (IsInterval() != rhs.IsInterval()) {
        return !IsInterval();
      }
      std::string_view sv1 = value.varchar_value;
      std::string_view sv2 = rhs.value.varchar_value;
      if (IsInterval() && rhs.IsInterval() && ViewContainsSpace(sv1) &&
          ViewContainsSpace(sv2)) {
        const auto iv1 = ParseAsInterval(sv1);
        const auto iv2 = ParseAsInterval(sv2);
        if (iv1 && iv2) {
          return *iv1 < *iv2;
        }
      }
      // Respect the collation tag (CI / ENUM rank) using the same helper the
      // ORDER BY path uses; a raw byte compare ignored it.
      return CompareWithCollation(*this, rhs) < 0;
    }
    case ValueType::kBytes:
      if (IsVector() != rhs.IsVector()) {
        return !IsVector();
      }
      return value.varchar_value < rhs.value.varchar_value;
    case ValueType::kDouble: {
      // Match CompareForOrderBy's canonical order: NULL < NaN < numbers.
      const bool l_nan = std::isnan(value.double_value);
      const bool r_nan = std::isnan(rhs.value.double_value);
      if (l_nan || r_nan) {
        return l_nan && !r_nan;
      }
      return value.double_value < rhs.value.double_value;
    }
    case ValueType::kNumeric:
      return Numeric128::Compare(value.numeric_value, rhs.value.numeric_value) <
             0;
    case ValueType::kArray: {
      // Equality requires matching element_sql_type; ordering must agree or
      // the same pair yields all five comparisons FALSE (breaking HAVING /
      // group-by sort paths). Synonym spellings compare through the same
      // canonical form as operator==. For distinct element types break the
      // tie by canonical type name, mirroring CompareForOrderBy, so < and >
      // cannot both be false for the same pair.
      const auto lhs_type = CanonicalArrayElementType(ArrayElementSqlType());
      const auto rhs_type =
          CanonicalArrayElementType(rhs.ArrayElementSqlType());
      if (lhs_type != rhs_type) {
        return lhs_type < rhs_type;
      }
      // Lexicographic compare through the StatusOr path: std::vector::operator<
      // would call the throwing Value::operator< (ExcShimUnwrap) and let a C++
      // exception escape the Try* contract on incomparable elements (NULL or
      // mixed element types).
      const auto& lhs_elements = ArrayElements();
      const auto& rhs_elements = rhs.ArrayElements();
      const size_t common = std::min(lhs_elements.size(), rhs_elements.size());
      for (size_t i = 0; i < common; ++i) {
        if (lhs_elements[i] == rhs_elements[i]) {
          continue;
        }
        // Align NULL-element ordering with CompareForOrderBy (NULLS FIRST) so
        // scalar array comparisons do not fail with a type-mismatch error on
        // arrays that ORDER BY sorts cleanly.
        if (lhs_elements[i].IsNull() || rhs_elements[i].IsNull()) {
          return lhs_elements[i].IsNull();
        }
        return lhs_elements[i].TryLess(rhs_elements[i]);
      }
      return lhs_elements.size() < rhs_elements.size();
    }
    case ValueType::kStruct: {
      const auto& lhs_fields = StructFields();
      const auto& rhs_fields = rhs.StructFields();
      const size_t common = std::min(lhs_fields.size(), rhs_fields.size());
      for (size_t i = 0; i < common; ++i) {
        const Value& lf = lhs_fields[i].second;
        const Value& rf = rhs_fields[i].second;
        if (lf == rf) {
          continue;
        }
        if (lf.IsNull() || rf.IsNull()) {
          return lf.IsNull();
        }
        if ((lf.type == ValueType::kInt64 && rf.type == ValueType::kDouble) ||
            (lf.type == ValueType::kDouble && rf.type == ValueType::kInt64)) {
          const auto compare_int_double = [](const Value& iv, double d) -> int {
            if (std::isnan(d)) {
              return 1;  // GoogleSQL: NaN < all non-NaN numbers
            }
            const Numeric128 iv_num =
                iv.IsUnsigned()
                    ? Numeric128::FromUint64(
                          static_cast<uint64_t>(iv.value.int_value), 0)
                    : Numeric128::FromInt64(iv.value.int_value, 0);
            return iv_num.CompareWithDouble(d);
          };
          const int cmp = lf.type == ValueType::kInt64
                              ? compare_int_double(lf, rf.value.double_value)
                              : -compare_int_double(rf, lf.value.double_value);
          if (cmp != 0) {
            return cmp < 0;
          }
          continue;
        }
        return lf.TryLess(rf);
      }
      return lhs_fields.size() < rhs_fields.size();
    }
  }
  return StatusError(StatusCode::kInvalidArgument, "undefined type");
}

StatusOr<bool> Value::TryGreater(const Value& rhs) const {
  if (type != rhs.type) {
    if (type == ValueType::kNumeric && rhs.type == ValueType::kInt64) {
      const int cmp =
          rhs.IsUnsigned()
              ? value.numeric_value.CompareWithUint64(
                    static_cast<uint64_t>(rhs.value.int_value))
              : value.numeric_value.CompareWithInt64(rhs.value.int_value);
      return cmp > 0;
    }
    if (type == ValueType::kInt64 && rhs.type == ValueType::kNumeric) {
      const int cmp =
          IsUnsigned()
              ? rhs.value.numeric_value.CompareWithUint64(
                    static_cast<uint64_t>(value.int_value))
              : rhs.value.numeric_value.CompareWithInt64(value.int_value);
      return cmp < 0;
    }
    if (type == ValueType::kNumeric && rhs.type == ValueType::kDouble) {
      if (std::isnan(rhs.value.double_value)) {
        return true;  // GoogleSQL: numbers > NaN
      }
      return value.numeric_value.CompareWithDouble(rhs.value.double_value) > 0;
    }
    if (type == ValueType::kDouble && rhs.type == ValueType::kNumeric) {
      if (std::isnan(value.double_value)) {
        return false;  // GoogleSQL: NaN < numbers
      }
      return rhs.value.numeric_value.CompareWithDouble(value.double_value) < 0;
    }
    return StatusError(StatusCode::kInvalidArgument,
                       "Different type cannot be compared.");
  }
  switch (type) {
    case ValueType::kNull:
      return StatusError(StatusCode::kInvalidArgument,
                         "Unknown type cannot be compared.");
    case ValueType::kInt64: {
      if (IsUnsigned() || rhs.IsUnsigned()) {
        const bool mixed = IsUnsigned() != rhs.IsUnsigned();
        const auto lhs_u = static_cast<uint64_t>(value.int_value);
        const auto rhs_u = static_cast<uint64_t>(rhs.value.int_value);
        const bool lhs_neg = !IsUnsigned() && value.int_value < 0;
        const bool rhs_neg = !rhs.IsUnsigned() && rhs.value.int_value < 0;
        if (!mixed) {
          return lhs_u > rhs_u;
        }
        if (lhs_neg) {
          return false;
        }
        if (rhs_neg) {
          return true;
        }
        return lhs_u > rhs_u;
      }
      return value.int_value > rhs.value.int_value;
    }
    case ValueType::kDate:
      return value.int_value > rhs.value.int_value;
    case ValueType::kVarChar: {
      if (IsInterval() != rhs.IsInterval()) {
        return IsInterval();
      }
      std::string_view sv1 = value.varchar_value;
      std::string_view sv2 = rhs.value.varchar_value;
      if (IsInterval() && rhs.IsInterval() && ViewContainsSpace(sv1) &&
          ViewContainsSpace(sv2)) {
        const auto iv1 = ParseAsInterval(sv1);
        const auto iv2 = ParseAsInterval(sv2);
        if (iv1 && iv2) {
          return *iv1 > *iv2;
        }
      }
      // Respect the collation tag (CI / ENUM rank) using the shared helper.
      return CompareWithCollation(*this, rhs) > 0;
    }
    case ValueType::kBytes:
      if (IsVector() != rhs.IsVector()) {
        return IsVector();
      }
      return value.varchar_value > rhs.value.varchar_value;
    case ValueType::kDouble: {
      const bool l_nan = std::isnan(value.double_value);
      const bool r_nan = std::isnan(rhs.value.double_value);
      if (l_nan || r_nan) {
        return !l_nan && r_nan;  // any number > NaN
      }
      return value.double_value > rhs.value.double_value;
    }
    case ValueType::kNumeric:
      return Numeric128::Compare(value.numeric_value, rhs.value.numeric_value) >
             0;
    case ValueType::kArray: {
      const auto lhs_type = CanonicalArrayElementType(ArrayElementSqlType());
      const auto rhs_type =
          CanonicalArrayElementType(rhs.ArrayElementSqlType());
      if (lhs_type != rhs_type) {
        return lhs_type > rhs_type;
      }
      const auto& lhs_elements = ArrayElements();
      const auto& rhs_elements = rhs.ArrayElements();
      const size_t common = std::min(lhs_elements.size(), rhs_elements.size());
      for (size_t i = 0; i < common; ++i) {
        if (lhs_elements[i] == rhs_elements[i]) {
          continue;
        }
        if (lhs_elements[i].IsNull() || rhs_elements[i].IsNull()) {
          return rhs_elements[i].IsNull();
        }
        return lhs_elements[i].TryGreater(rhs_elements[i]);
      }
      return lhs_elements.size() > rhs_elements.size();
    }
    case ValueType::kStruct: {
      const auto& lhs_fields = StructFields();
      const auto& rhs_fields = rhs.StructFields();
      const size_t common = std::min(lhs_fields.size(), rhs_fields.size());
      for (size_t i = 0; i < common; ++i) {
        const Value& lf = lhs_fields[i].second;
        const Value& rf = rhs_fields[i].second;
        if (lf == rf) {
          continue;
        }
        if (lf.IsNull() || rf.IsNull()) {
          return rf.IsNull();
        }
        if ((lf.type == ValueType::kInt64 && rf.type == ValueType::kDouble) ||
            (lf.type == ValueType::kDouble && rf.type == ValueType::kInt64)) {
          const auto compare_int_double = [](const Value& iv, double d) -> int {
            if (std::isnan(d)) {
              return 1;  // GoogleSQL: NaN < all non-NaN numbers
            }
            const Numeric128 iv_num =
                iv.IsUnsigned()
                    ? Numeric128::FromUint64(
                          static_cast<uint64_t>(iv.value.int_value), 0)
                    : Numeric128::FromInt64(iv.value.int_value, 0);
            return iv_num.CompareWithDouble(d);
          };
          const int cmp = lf.type == ValueType::kInt64
                              ? compare_int_double(lf, rf.value.double_value)
                              : -compare_int_double(rf, lf.value.double_value);
          if (cmp != 0) {
            return cmp > 0;
          }
          continue;
        }
        return lf.TryGreater(rf);
      }
      return lhs_fields.size() > rhs_fields.size();
    }
  }
  return StatusError(StatusCode::kInvalidArgument, "undefined type");
}

StatusOr<Value> Value::TryArithmetic(const Value& rhs,
                                     BinaryOperation op) const {
  const auto invalid = [](std::string_view message) -> Status {
    return StatusError(StatusCode::kInvalidArgument, std::string(message));
  };
  // Mixed signed/unsigned division uses mathematical signs, not a cast of
  // the negative operand to UINT64. Magnitudes avoid INT64_MIN negation and
  // keep the full UINT64 range without a floating-point conversion.
  if (type == ValueType::kInt64 && rhs.type == ValueType::kInt64 &&
      IsUnsigned() != rhs.IsUnsigned() &&
      (op == BinaryOperation::kDivide || op == BinaryOperation::kModulo)) {
    const bool left_negative = !IsUnsigned() && value.int_value < 0;
    const bool right_negative = !rhs.IsUnsigned() && rhs.value.int_value < 0;
    // A UINT64 dividend with a signed negative divisor is an error (project
    // decision, 2026-11-20): the same rule as DIV/MOD, so `u % -2` and
    // MOD(u, -2) agree on every evaluation path.
    if (IsUnsigned() && right_negative) {
      return invalid(op == BinaryOperation::kDivide
                         ? "DIV with a negative divisor and UINT64 is invalid"
                         : "MOD with a negative divisor and UINT64 is invalid");
    }
    const auto left_bits = static_cast<uint64_t>(value.int_value);
    const auto right_bits = static_cast<uint64_t>(rhs.value.int_value);
    const uint64_t left = left_negative ? uint64_t{0} - left_bits : left_bits;
    const uint64_t right =
        right_negative ? uint64_t{0} - right_bits : right_bits;
    if (right == 0) {
      return StatusError(StatusCode::kIsInfinity, "division by zero");
    }
    const bool divide = op == BinaryOperation::kDivide;
    const uint64_t magnitude = divide ? left / right : left % right;
    const bool negative =
        divide ? left_negative != right_negative : left_negative;
    if (negative && magnitude != 0) {
      if (magnitude > (uint64_t{1} << 63)) {
        return StatusError(
            StatusCode::kIsInfinity,
            "integer overflow on mixed signed/unsigned division");
      }
      return Value(std::bit_cast<int64_t>(uint64_t{0} - magnitude));
    }
    return Value(std::bit_cast<int64_t>(magnitude)).WithUnsigned();
  }
  // Mixed signed/unsigned +, -, *: same mathematical-sign policy as the
  // division above (and as the mixed comparisons). The exact result is
  // computed in 128 bits; a negative result is an INT64, a non-negative one
  // a UINT64, and only a result outside both ranges overflows. The raw
  // uint64 bit arithmetic used to wrap -5 + 2 to 18446744073709551613 and
  // reject the representable -2 * 3 as an overflow.
  if (type == ValueType::kInt64 && rhs.type == ValueType::kInt64 &&
      IsUnsigned() != rhs.IsUnsigned() &&
      (op == BinaryOperation::kAdd || op == BinaryOperation::kSubtract ||
       op == BinaryOperation::kMultiply)) {
    __extension__ using Int128 = __int128;
    __extension__ using UInt128 = unsigned __int128;
    const auto exact = [](const Value& v) -> Int128 {
      return v.IsUnsigned()
                 ? static_cast<Int128>(static_cast<uint64_t>(v.value.int_value))
                 : static_cast<Int128>(v.value.int_value);
    };
    const Int128 a = exact(*this);
    const Int128 b = exact(rhs);
    Int128 r = 0;
    const char* symbol = "+";
    if (op == BinaryOperation::kAdd) {
      r = a + b;  // |a|,|b| < 2^64: no 128-bit overflow
    } else if (op == BinaryOperation::kSubtract) {
      r = a - b;
      symbol = "-";
    } else {
      symbol = "*";
#ifdef __clang_analyzer__
      r = a * b;
#else
      if (__builtin_mul_overflow(a, b, &r)) {
        return StatusError(StatusCode::kIsInfinity,
                           std::string("integer overflow on '") + symbol + "'");
      }
#endif
    }
    if (r < 0) {
      if (r < static_cast<Int128>(std::numeric_limits<int64_t>::min())) {
        return StatusError(StatusCode::kIsInfinity,
                           std::string("integer overflow on '") + symbol + "'");
      }
      return Value(static_cast<int64_t>(r));
    }
    if (static_cast<uint64_t>(static_cast<UInt128>(r) >> 64) != 0U) {
      return StatusError(StatusCode::kIsInfinity,
                         std::string("integer overflow on '") + symbol + "'");
    }
    return Value(std::bit_cast<int64_t>(static_cast<uint64_t>(r)))
        .WithUnsigned();
  }
  switch (op) {
    case BinaryOperation::kAdd:
      if (type != rhs.type) {
        return invalid("Different types cannot be added.");
      }
      if (type == ValueType::kInt64) {
        if (IsUnsigned() || rhs.IsUnsigned()) {
          uint64_t result = 0;
          if (__builtin_add_overflow(static_cast<uint64_t>(value.int_value),
                                     static_cast<uint64_t>(rhs.value.int_value),
                                     &result)) {
            return StatusError(StatusCode::kIsInfinity,
                               "integer overflow on '+'");
          }
          return Value(static_cast<int64_t>(result)).WithUnsigned();
        }
        int64_t result = 0;
        if (__builtin_add_overflow(value.int_value, rhs.value.int_value,
                                   &result)) {
          return StatusError(StatusCode::kIsInfinity,
                             "integer overflow on '+'");
        }
        return Value(result);
      }
      if (type == ValueType::kDouble) {
        const double res = value.double_value + rhs.value.double_value;
        if (std::isfinite(value.double_value) &&
            std::isfinite(rhs.value.double_value) && std::isinf(res)) {
          return StatusError(StatusCode::kIsInfinity, "double overflow");
        }
        return Value(res);
      }
      if (type == ValueType::kNumeric) {
        ASSIGN_OR_RETURN(
            Numeric128, sum,
            Numeric128::Add(value.numeric_value, rhs.value.numeric_value));
        return Value::Numeric(sum);
      }
      if (type == ValueType::kVarChar) {
        std::string new_string(value.varchar_value);
        new_string += rhs.value.varchar_value;
        return Value(std::move(new_string));
      }
      return invalid("Cannot do '+' against this type");
    case BinaryOperation::kSubtract:
      if (type != rhs.type) {
        return invalid("Different types cannot be subtracted.");
      }
      if (type == ValueType::kInt64) {
        if (IsUnsigned() || rhs.IsUnsigned()) {
          uint64_t result = 0;
          if (__builtin_sub_overflow(static_cast<uint64_t>(value.int_value),
                                     static_cast<uint64_t>(rhs.value.int_value),
                                     &result)) {
            return StatusError(StatusCode::kIsInfinity,
                               "integer overflow on '-'");
          }
          return Value(static_cast<int64_t>(result)).WithUnsigned();
        }
        int64_t result = 0;
        if (__builtin_sub_overflow(value.int_value, rhs.value.int_value,
                                   &result)) {
          return StatusError(StatusCode::kIsInfinity,
                             "integer overflow on '-'");
        }
        return Value(result);
      }
      if (type == ValueType::kDouble) {
        const double res = value.double_value - rhs.value.double_value;
        if (std::isfinite(value.double_value) &&
            std::isfinite(rhs.value.double_value) && std::isinf(res)) {
          return StatusError(StatusCode::kIsInfinity, "double overflow");
        }
        return Value(res);
      }
      if (type == ValueType::kNumeric) {
        ASSIGN_OR_RETURN(
            Numeric128, diff,
            Numeric128::Subtract(value.numeric_value, rhs.value.numeric_value));
        return Value::Numeric(diff);
      }
      return invalid("Cannot do '-' against this type");
    case BinaryOperation::kMultiply:
      if (type != rhs.type) {
        return invalid("Different types cannot be multiplied.");
      }
      if (type == ValueType::kInt64) {
        if (IsUnsigned() || rhs.IsUnsigned()) {
          uint64_t result = 0;
          if (__builtin_mul_overflow(static_cast<uint64_t>(value.int_value),
                                     static_cast<uint64_t>(rhs.value.int_value),
                                     &result)) {
            return StatusError(StatusCode::kIsInfinity,
                               "integer overflow on '*'");
          }
          return Value(static_cast<int64_t>(result)).WithUnsigned();
        }
        int64_t result = 0;
        if (__builtin_mul_overflow(value.int_value, rhs.value.int_value,
                                   &result)) {
          return StatusError(StatusCode::kIsInfinity,
                             "integer overflow on '*'");
        }
        return Value(result);
      }
      if (type == ValueType::kDouble) {
        const double res = value.double_value * rhs.value.double_value;
        if (std::isfinite(value.double_value) &&
            std::isfinite(rhs.value.double_value) && std::isinf(res)) {
          return StatusError(StatusCode::kIsInfinity, "double overflow");
        }
        return Value(res);
      }
      if (type == ValueType::kNumeric) {
        ASSIGN_OR_RETURN(
            Numeric128, prod,
            Numeric128::Multiply(value.numeric_value, rhs.value.numeric_value));
        return Value::Numeric(prod);
      }
      return invalid("Cannot do '*' against this type");
    case BinaryOperation::kDivide:
      if (type != rhs.type) {
        return invalid("Different types cannot be divided.");
      }
      if (type == ValueType::kInt64) {
        if (IsUnsigned() || rhs.IsUnsigned()) {
          const auto u_rhs = static_cast<uint64_t>(rhs.value.int_value);
          if (u_rhs == 0) {
            return StatusError(StatusCode::kIsInfinity, "division by zero");
          }
          const auto u_lhs = static_cast<uint64_t>(value.int_value);
          return Value(static_cast<int64_t>(u_lhs / u_rhs)).WithUnsigned();
        }
        if (rhs.value.int_value == 0) {
          return StatusError(StatusCode::kIsInfinity, "division by zero");
        }
        // INT64_MIN / -1 overflows int64 and would raise SIGFPE.
        if (value.int_value == std::numeric_limits<int64_t>::min() &&
            rhs.value.int_value == -1) {
          return StatusError(StatusCode::kIsInfinity,
                             "integer overflow on '/'");
        }
        return Value(value.int_value / rhs.value.int_value);
      }
      if (type == ValueType::kDouble) {
        if (rhs.value.double_value == 0.0) {
          return StatusError(StatusCode::kIsInfinity, "division by zero");
        }
        const double res = value.double_value / rhs.value.double_value;
        if (std::isfinite(value.double_value) &&
            std::isfinite(rhs.value.double_value) && std::isinf(res)) {
          return StatusError(StatusCode::kIsInfinity, "double overflow");
        }
        return Value(res);
      }
      if (type == ValueType::kNumeric) {
        ASSIGN_OR_RETURN(
            Numeric128, quot,
            Numeric128::Divide(value.numeric_value, rhs.value.numeric_value));
        return Value::Numeric(quot);
      }
      return invalid("Cannot do '/' against this type");
    case BinaryOperation::kModulo:
      if (type != rhs.type) {
        return invalid("Different types cannot do modulo.");
      }
      if (type == ValueType::kInt64) {
        if (IsUnsigned() || rhs.IsUnsigned()) {
          const auto u_rhs = static_cast<uint64_t>(rhs.value.int_value);
          if (u_rhs == 0) {
            return StatusError(StatusCode::kIsInfinity, "modulo by zero");
          }
          const auto u_lhs = static_cast<uint64_t>(value.int_value);
          return Value(static_cast<int64_t>(u_lhs % u_rhs)).WithUnsigned();
        }
        if (rhs.value.int_value == 0) {
          return StatusError(StatusCode::kIsInfinity, "modulo by zero");
        }
        // INT64_MIN % -1 would raise SIGFPE on x86 despite the mathematical
        // result (0) being representable.
        if (value.int_value == std::numeric_limits<int64_t>::min() &&
            rhs.value.int_value == -1) {
          return StatusError(StatusCode::kIsInfinity,
                             "integer overflow on '%'");
        }
        return Value(value.int_value % rhs.value.int_value);
      }
      if (type == ValueType::kNumeric) {
        if (rhs.value.numeric_value.IsZero()) {
          return StatusError(StatusCode::kIsInfinity, "modulo by zero");
        }
        ASSIGN_OR_RETURN(
            Numeric128, rem,
            Numeric128::Mod(value.numeric_value, rhs.value.numeric_value));
        return Value::Numeric(rem);
      }
      return invalid("Cannot do '%' against this type");
    case BinaryOperation::kAnd:
      if (type != rhs.type) {
        return invalid("Different types cannot do AND.");
      }
      if (type == ValueType::kInt64) {
        Value res(value.int_value & rhs.value.int_value);
        if (IsUnsigned() || rhs.IsUnsigned()) {
          return res.WithUnsigned();
        }
        return res;
      }
      return invalid("Cannot do '&' against this type");
    case BinaryOperation::kOr:
      if (type != rhs.type) {
        return invalid("Different types cannot do OR.");
      }
      if (type == ValueType::kInt64) {
        Value res(value.int_value | rhs.value.int_value);
        if (IsUnsigned() || rhs.IsUnsigned()) {
          return res.WithUnsigned();
        }
        return res;
      }
      return invalid("Cannot do '|' against this type");
    case BinaryOperation::kXor:
      if (type != rhs.type) {
        return invalid("Different types cannot do XOR.");
      }
      if (type == ValueType::kInt64) {
        Value res(value.int_value ^ rhs.value.int_value);
        if (IsUnsigned() || rhs.IsUnsigned()) {
          return res.WithUnsigned();
        }
        return res;
      }
      return invalid("Cannot do '^' against this type");
    default:
      return invalid("Cannot do arithmetic against this type");
  }
}

int CompareForOrderBy(const Value& a, const Value& b) {
  // Type rank keeps cross-type keys in a deterministic total order. Numeric
  // types (INT64, DOUBLE, NUMERIC) share rank 1 so cross-type equal values
  // (e.g. INT64(5) == NUMERIC(5)) compare 0 under the exact extended real
  // order NULL < NaN < -Inf < finite reals < +Inf.
  static constexpr std::array<int, 9> kRank = {
      0, 1, 4, 1, 5,
      6, 7, 8, 1};  // null,int,string,double,date,array,bytes,struct,numeric
  auto rank_of = [](const Value& v) {
    return v.type == ValueType::kNull
               ? 0
               : (static_cast<int>(v.type) < 9
                      ? kRank[static_cast<size_t>(v.type)]
                      : 10);
  };
  if (a.IsNull() || b.IsNull()) {
    // NULLs compare equal here; NULLS FIRST/LAST is the caller's decision.
    if (a.IsNull() && b.IsNull()) {
      return 0;
    }
    return a.IsNull() ? -1 : 1;
  }
  const int ra = rank_of(a);
  const int rb = rank_of(b);
  if (ra != rb) {
    return ra < rb ? -1 : 1;
  }
  if (a.type != b.type) {
    auto compare_numeric_double = [](const Numeric128& num, double d) -> int {
      if (std::isnan(d)) {
        return 1;  // NaN < all non-NaN numbers.
      }
      return num.CompareWithDouble(d);
    };
    auto compare_int_numeric = [](const Value& iv,
                                  const Numeric128& num) -> int {
      return iv.IsUnsigned() ? -num.CompareWithUint64(
                                   static_cast<uint64_t>(iv.value.int_value))
                             : -num.CompareWithInt64(iv.value.int_value);
    };
    auto compare_int_double = [&compare_numeric_double](const Value& iv,
                                                        double d) -> int {
      const Numeric128 iv_num =
          iv.IsUnsigned() ? Numeric128::FromUint64(
                                static_cast<uint64_t>(iv.value.int_value), 0)
                          : Numeric128::FromInt64(iv.value.int_value, 0);
      return compare_numeric_double(iv_num, d);
    };
    if (a.type == ValueType::kInt64 && b.type == ValueType::kNumeric) {
      return compare_int_numeric(a, b.value.numeric_value);
    }
    if (a.type == ValueType::kNumeric && b.type == ValueType::kInt64) {
      return -compare_int_numeric(b, a.value.numeric_value);
    }
    if (a.type == ValueType::kNumeric && b.type == ValueType::kDouble) {
      return compare_numeric_double(a.value.numeric_value,
                                    b.value.double_value);
    }
    if (a.type == ValueType::kDouble && b.type == ValueType::kNumeric) {
      return -compare_numeric_double(b.value.numeric_value,
                                     a.value.double_value);
    }
    if (a.type == ValueType::kInt64 && b.type == ValueType::kDouble) {
      return compare_int_double(a, b.value.double_value);
    }
    if (a.type == ValueType::kDouble && b.type == ValueType::kInt64) {
      return -compare_int_double(b, a.value.double_value);
    }
  }
  switch (a.type) {
    case ValueType::kInt64: {
      if (a.IsUnsigned() || b.IsUnsigned()) {
        const bool mixed = a.IsUnsigned() != b.IsUnsigned();
        const auto ua = static_cast<uint64_t>(a.value.int_value);
        const auto ub = static_cast<uint64_t>(b.value.int_value);
        const bool a_neg = !a.IsUnsigned() && a.value.int_value < 0;
        const bool b_neg = !b.IsUnsigned() && b.value.int_value < 0;
        if (!mixed) {
          return ua < ub ? -1 : (ub < ua ? 1 : 0);
        }
        if (a_neg) {
          return -1;
        }
        if (b_neg) {
          return 1;
        }
        return ua < ub ? -1 : (ub < ua ? 1 : 0);
      }
      return a.value.int_value < b.value.int_value
                 ? -1
                 : (b.value.int_value < a.value.int_value ? 1 : 0);
    }
    case ValueType::kDate:
      return a.value.int_value < b.value.int_value
                 ? -1
                 : (b.value.int_value < a.value.int_value ? 1 : 0);
    case ValueType::kDouble: {
      const double x = a.value.double_value;
      const double y = b.value.double_value;
      // GoogleSQL ordering: NULL < NaN < every other value; all NaNs are
      // equal under the ordering (DESC is the exact reverse).
      const bool nx = std::isnan(x);
      const bool ny = std::isnan(y);
      if (nx || ny) {
        return nx && ny ? 0 : (nx ? -1 : 1);
      }
      return x < y ? -1 : (y < x ? 1 : 0);
    }
    case ValueType::kNumeric:
      return Numeric128::Compare(a.value.numeric_value, b.value.numeric_value);
    case ValueType::kVarChar:
      if (a.IsInterval() != b.IsInterval()) {
        return a.IsInterval() ? 1 : -1;
      }
      if (a.IsInterval()) {
        const auto lhs = ParseAsInterval(a.value.varchar_value);
        const auto rhs = ParseAsInterval(b.value.varchar_value);
        if (lhs && rhs) {
          return *lhs < *rhs ? -1 : (*rhs < *lhs ? 1 : 0);
        }
      }
      // Binary (engine default) VARCHAR order. The case-insensitive variant
      // and the shared ENUM ranking live in type/collation.hpp so ORDER BY,
      // filtering and grouping cannot disagree about the ordering.
      return CompareVarCharForOrderBy(a.value.varchar_value,
                                      b.value.varchar_value,
                                      /*case_insensitive=*/false);
    case ValueType::kBytes: {
      if (a.IsVector() != b.IsVector()) {
        return a.IsVector() ? 1 : -1;
      }
      const int cmp = a.value.varchar_value.compare(b.value.varchar_value);
      return static_cast<int>(cmp > 0) - static_cast<int>(cmp < 0);
    }
    case ValueType::kArray: {
      const std::string a_type =
          CanonicalArrayElementType(a.ArrayElementSqlType());
      const std::string b_type =
          CanonicalArrayElementType(b.ArrayElementSqlType());
      if (a_type != b_type) {
        // A constant 1 in both directions makes the comparator claim A==B
        // while operator== rejects the pair (strict-weak-ordering violation).
        // Break the tie by canonical element type name so the order is total.
        return a_type < b_type ? -1 : 1;
      }
      const auto& xs = a.ArrayElements();
      const auto& ys = b.ArrayElements();
      const size_t n = std::min(xs.size(), ys.size());
      for (size_t i = 0; i < n; ++i) {
        const int c = CompareForOrderBy(xs[i], ys[i]);
        if (c != 0) {
          return c;
        }
      }
      return xs.size() < ys.size() ? -1 : (ys.size() < xs.size() ? 1 : 0);
    }
    case ValueType::kStruct: {
      const auto& xs = a.StructFields();
      const auto& ys = b.StructFields();
      const size_t n = std::min(xs.size(), ys.size());
      for (size_t i = 0; i < n; ++i) {
        const int c = CompareForOrderBy(xs[i].second, ys[i].second);
        if (c != 0) {
          return c;
        }
      }
      return xs.size() < ys.size() ? -1 : (ys.size() < xs.size() ? 1 : 0);
    }
    default:
      return 0;
  }
}

std::ostream& operator<<(std::ostream& o, const Value& v) {
  o << v.AsString();
  return o;
}

Encoder& operator<<(Encoder& a, const Value& v) {
  if (v.type == tinylamb::ValueType::kArray ||
      v.type == tinylamb::ValueType::kStruct) {
    static thread_local size_t encoder_depth = 0;
    if (encoder_depth >= Value::kMaxArrayNestingDepth) {
      a.SetFormatError("container nesting depth exceeds maximum");
      return a;
    }
    struct DepthGuard {
      DepthGuard(const DepthGuard&) = delete;
      DepthGuard(DepthGuard&&) = delete;
      DepthGuard& operator=(const DepthGuard&) = delete;
      DepthGuard& operator=(DepthGuard&&) = delete;
      DepthGuard() { ++encoder_depth; }
      ~DepthGuard() { --encoder_depth; }
    } guard;
    a << EncodeValueTag(v.type, v.Collation());
    if (v.type == tinylamb::ValueType::kArray) {
      a << v.ArrayElementSqlType() << v.ArrayElements();
    } else {
      const auto& fields = v.StructFields();
      a << static_cast<uint32_t>(fields.size());
      for (const auto& [name, field] : fields) {
        a << name << field;
      }
    }
    return a;
  }
  a << EncodeValueTag(v.type, v.Collation());
  switch (v.type) {
    case tinylamb::ValueType::kNull:
      break;
    case tinylamb::ValueType::kInt64:
    case tinylamb::ValueType::kDate:
      a << v.value.int_value;
      break;
    case tinylamb::ValueType::kVarChar:
    case tinylamb::ValueType::kBytes:
      a << v.value.varchar_value;
      break;
    case tinylamb::ValueType::kDouble:
      a << v.value.double_value;
      break;
    case tinylamb::ValueType::kNumeric:
      a << v.value.numeric_value.RawHi() << v.value.numeric_value.RawLo()
        << v.value.numeric_value.Scale();
      break;
    case tinylamb::ValueType::kArray:
    case tinylamb::ValueType::kStruct:
      break;
  }
  return a;
}

Decoder& operator>>(Decoder& e, Value& v) {
  uint8_t encoded_type = 0;
  e >> encoded_type;
  if (e.Failed()) {
    v = Value{};
    return e;
  }
  ValueType decoded_type = ValueType::kNull;
  uint8_t collation = 0;
  // Reject a corrupt type/collation tag before touching `v`: leaving an
  // invalid ValueType installed makes a later Size()/hash CHECK-fail.
  if (!DecodeValueTag(encoded_type, &decoded_type, &collation)) {
    v = Value{};
    e.Fail();
    return e;
  }
  v.type = decoded_type;
  v.collation_ = collation;
  static thread_local size_t decoder_depth = 0;
  switch (v.type) {
    case tinylamb::ValueType::kNull:
      // Keep the stream's tag: the Encoder writes Collation()<<3 for every
      // type and the spill codec preserves it on NULL as well, so all decode
      // paths agree. IsUnsigned()/CollationOf() already ignore tags on NULL.
      break;
    case tinylamb::ValueType::kInt64:
      e >> v.value.int_value;
      break;
    case tinylamb::ValueType::kDate: {
      int64_t days = 0;
      e >> days;
      if (e.Failed() || days < kDateMinDays || days > kDateMaxDays) {
        v = Value{};
        e.Fail();
        return e;
      }
      v.value.int_value = days;
      break;
    }
    case tinylamb::ValueType::kVarChar:
    case tinylamb::ValueType::kBytes:
      e >> v.owned_data.Mutable();
      v.value.varchar_value = v.owned_data;
      break;
    case tinylamb::ValueType::kDouble:
      e >> v.value.double_value;
      break;
    case tinylamb::ValueType::kNumeric: {
      int64_t hi = 0;
      uint64_t lo = 0;
      uint8_t scale = 0;
      e >> hi >> lo >> scale;
      if (e.Failed() || scale > Numeric128::kMaxScale) {
        v = Value{};
        e.Fail();
        return e;
      }
      std::array<char, Numeric128::kSerializedSize> buf{};
      Numeric128::FromRaw(hi, lo, scale).SerializeTo(buf.data());
      auto validated =
          Numeric128::TryDeserialize(std::string_view(buf.data(), buf.size()));
      if (!validated.HasValue()) {
        v = Value{};
        e.Fail();
        return e;
      }
      v.value.numeric_value = validated.Value();
      break;
    }
    case tinylamb::ValueType::kArray: {
      if (decoder_depth >= Value::kMaxArrayNestingDepth) {
        e.Fail();
        return e;
      }
      struct DepthGuard {
        DepthGuard(const DepthGuard&) = delete;
        DepthGuard(DepthGuard&&) = delete;
        DepthGuard& operator=(const DepthGuard&) = delete;
        DepthGuard& operator=(DepthGuard&&) = delete;
        DepthGuard() { ++decoder_depth; }
        ~DepthGuard() { --decoder_depth; }
      } guard;
      std::string sql_type;
      std::vector<Value> elements;
      e >> sql_type >> elements;
      if (e.Failed()) {
        return e;
      }
      // Value::Array produces a fresh value with collation 0; move-assigning
      // it would overwrite the tag decoded above. Keep it so ARRAY round-trips
      // through Encoder/Decoder without losing its collation.
      const uint8_t saved_collation = v.collation_;
      v = Value::Array(std::move(elements), std::move(sql_type));
      if (!v.SetCollation(saved_collation)) {
        e.Fail();
      }
      break;
    }
    case tinylamb::ValueType::kStruct: {
      if (decoder_depth >= Value::kMaxArrayNestingDepth) {
        e.Fail();
        return e;
      }
      struct DepthGuard {
        DepthGuard(const DepthGuard&) = delete;
        DepthGuard(DepthGuard&&) = delete;
        DepthGuard& operator=(const DepthGuard&) = delete;
        DepthGuard& operator=(DepthGuard&&) = delete;
        DepthGuard() { ++decoder_depth; }
        ~DepthGuard() { --decoder_depth; }
      } guard;
      uint32_t count = 0;
      e >> count;
      constexpr uint32_t kMaxEncodedStructFields = 1U << 20;
      if (e.Failed() || count > kMaxEncodedStructFields) {
        e.Fail();
        return e;
      }
      std::vector<std::pair<std::string, Value>> fields;
      fields.reserve(std::min<uint32_t>(count, 1024));
      for (uint32_t i = 0; i < count; ++i) {
        std::string name;
        Value field_val;
        e >> name >> field_val;
        if (e.Failed()) {
          return e;
        }
        fields.emplace_back(std::move(name), std::move(field_val));
      }
      const uint8_t saved_collation = v.collation_;
      v = Value::Struct(std::move(fields));
      if (!v.SetCollation(saved_collation)) {
        e.Fail();
      }
      break;
    }
    default:
      // Corrupted stream: the raw byte read into v.type was not a ValueType.
      // Sticky decoder failure so callers that check Decoder::Failed() can
      // reject the stream; callers must check Failed().
      e.Fail();
      break;
  }
  return e;
}
}  // namespace tinylamb

namespace {
constexpr uint64_t HashInt64Bits(uint64_t bits) noexcept {
  bits ^= bits >> 33;
  bits *= 0xff51afd7ed558ccdULL;
  bits ^= bits >> 33;
  return bits;
}

uint64_t HashDoubleCanonical(double d) noexcept {
  if (std::isnan(d)) {
    return std::hash<int64_t>()(0x7ff8000000000000LL);
  }
  if (d == 0.0) {
    return HashInt64Bits(0);
  }
  if (std::isfinite(d) && std::trunc(d) == d) {
    if (d >= -9223372036854775808.0 && d < 9223372036854775808.0) {
      return HashInt64Bits(static_cast<uint64_t>(static_cast<int64_t>(d)));
    }
    if (d >= 9223372036854775808.0 && d < 18446744073709551616.0) {
      return HashInt64Bits(static_cast<uint64_t>(d));
    }
  }
  return std::hash<double>()(d);
}
}  // namespace

uint64_t std::hash<tinylamb::Value>::operator()(
    const tinylamb::Value& v) const {
  switch (v.type) {
    case tinylamb::ValueType::kNull:
      return 0x9e3779b97f4a7c15ULL;
    case tinylamb::ValueType::kInt64:
    case tinylamb::ValueType::kDate: {
      // Mix integer keys so power-of-2 hash tables do not suffer from
      // libstdc++'s identity std::hash<int64_t> on strided keys.
      return HashInt64Bits(static_cast<uint64_t>(v.value.int_value));
    }
    case tinylamb::ValueType::kVarChar:
      if (v.IsInterval()) {
        const auto interval =
            tinylamb::IntervalValue::TryParse(v.value.varchar_value);
        if (interval.HasValue()) {
          const auto& iv = interval.Value();
          return std::hash<int64_t>()(iv.nanos) ^
                 (std::hash<int64_t>()(iv.days) * 0x9e3779b97f4a7c15ULL) ^
                 (std::hash<int64_t>()(iv.months) << 1);
        }
      }
      // Match Value::operator== (raw-byte comparison for non-interval VARCHARs,
      // ignoring collation tag) so equal Values always hash equally in standard
      // unordered containers. Collation-aware callers fold or canonicalize
      // explicitly (HashFoldedForCollation / CanonicalDistinctValue).
      return v.owned_data.StringHash(v.value.varchar_value);
    case tinylamb::ValueType::kBytes: {
      const uint64_t h = v.owned_data.StringHash(v.value.varchar_value);
      return v.IsVector() ? (h ^ 0x564543544f525631ULL) : h;
    }
    case tinylamb::ValueType::kDouble: {
      // Canonicalize before hashing so group-key buckets agree with SQL
      // equality: every NaN folds to one pattern, -0/+0 share a bucket, and
      // exact integer/double values match kInt64/kNumeric hashes.
      return HashDoubleCanonical(v.value.double_value);
    }
    case tinylamb::ValueType::kNumeric: {
      const tinylamb::Numeric128& num = v.value.numeric_value;
      if (const auto exact_i64 = num.TryToExactInt64(); exact_i64.has_value()) {
        return HashInt64Bits(static_cast<uint64_t>(*exact_i64));
      }
      if (const auto exact_u64 = num.TryToExactUint64();
          exact_u64.has_value()) {
        return HashInt64Bits(*exact_u64);
      }
      const double d = num.ToDouble();
      if (std::isfinite(d) && num.CompareWithDouble(d) == 0) {
        return HashDoubleCanonical(d);
      }
      return num.Hash();
    }
    case tinylamb::ValueType::kArray: {
      // Hash the canonical element-type spelling so group-key buckets agree
      // with operator== across synonym spellings (DOUBLE vs FLOAT64, ...).
      uint64_t h = std::hash<std::string_view>()(
          tinylamb::CanonicalArrayElementType(v.ArrayElementSqlType()));
      for (const tinylamb::Value& element : v.ArrayElements()) {
        h ^= std::hash<tinylamb::Value>()(element) + 0x9e3779b97f4a7c15ULL +
             (h << 6) + (h >> 2);
      }
      return h;
    }
    case tinylamb::ValueType::kStruct: {
      uint64_t h = 0x517cc1b727220a95ULL ^ v.StructFields().size();
      for (const auto& [_, field] : v.StructFields()) {
        h ^= std::hash<tinylamb::Value>()(field) + 0x9e3779b97f4a7c15ULL +
             (h << 6) + (h >> 2);
      }
      return h;
    }
  }
  CHECK_MSG(false, "undefined type");
  return 0;
}
