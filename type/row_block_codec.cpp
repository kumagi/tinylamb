/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "type/row_block_codec.hpp"

#include <algorithm>
#include <array>
#include <cstring>
#include <limits>
#include <new>
#include <stdexcept>
#include <utility>

#include "type/value_type.hpp"

namespace tinylamb {
namespace {

// Heap-owned VARCHAR/BYTES/ARRAY payload bookkeeping (the StringPayload/
// ArrayPayload headers and allocator overhead). Those structs are private to
// value.cpp, so use a conservative bound rather than undercounting: the OOC
// memory budget relies on this estimate.
constexpr size_t kHeapPayloadOverhead = 96;

// Cap upfront vector::reserve() calls so a corrupt or huge count never triggers
// a single giant allocation before elements are actually decoded.
constexpr uint32_t kUpfrontReserveCap = 4096;

struct DecodeBudget {
  size_t used{0};
  size_t limit{0};  // 0 = unlimited

  [[nodiscard]] Status Charge(size_t bytes) noexcept {
    if (limit == 0) {
      return Status::kSuccess;
    }
    if (bytes > limit || used > limit - bytes) {
      return StatusError(StatusCode::kMemoryLimitExceeded,
                         "spill row decode exceeded memory budget");
    }
    used += bytes;
    return Status::kSuccess;
  }

  [[nodiscard]] size_t Remaining() const noexcept {
    if (limit == 0) {
      return std::numeric_limits<size_t>::max();
    }
    return used < limit ? (limit - used) : 0;
  }
};

class SpanByteSource {
 public:
  explicit SpanByteSource(std::string_view* src) noexcept : src_(src) {}

  [[nodiscard]] uint64_t Remaining() const noexcept { return src_->size(); }

  template <typename T>
  [[nodiscard]] Status ReadPod(T* out) noexcept {
    if (src_->size() < sizeof(T)) {
      return StatusError(StatusCode::kCorrupt, "truncated row block stream");
    }
    src_->copy(reinterpret_cast<char*>(out), sizeof(T));
    src_->remove_prefix(sizeof(T));
    return Status::kSuccess;
  }

  [[nodiscard]] Status ReadString(size_t len, std::string* out) {
    if (src_->size() < len) {
      return StatusError(StatusCode::kCorrupt, "truncated row block stream");
    }
    out->assign(src_->substr(0, len));
    src_->remove_prefix(len);
    return Status::kSuccess;
  }

  [[nodiscard]] Status ReadVarCharValue(size_t len, Value* out) {
    if (src_->size() < len) {
      return StatusError(StatusCode::kCorrupt,
                         "truncated varchar in row spill stream");
    }
    out->CopyFromStringView(src_->substr(0, len));
    src_->remove_prefix(len);
    return Status::kSuccess;
  }

  [[nodiscard]] Status ReadBytesValue(size_t len, Value* out) {
    if (src_->size() < len) {
      return StatusError(StatusCode::kCorrupt,
                         "truncated bytes in row spill stream");
    }
    out->CopyFromBytesView(src_->substr(0, len));
    src_->remove_prefix(len);
    return Status::kSuccess;
  }

 private:
  std::string_view* src_;
};

class BoundedSegmentByteSource {
 public:
  BoundedSegmentByteSource(SpillSegmentReader* reader,
                           uint64_t* bytes_remaining) noexcept
      : reader_(reader), bytes_remaining_(bytes_remaining) {}

  [[nodiscard]] uint64_t Remaining() const noexcept {
    return *bytes_remaining_;
  }

  template <typename T>
  [[nodiscard]] Status ReadPod(T* out) {
    if (*bytes_remaining_ < sizeof(T)) {
      return StatusError(StatusCode::kCorrupt, "truncated row block stream");
    }
    RETURN_IF_FAIL(reader_->ReadExact(out, sizeof(T)));
    *bytes_remaining_ -= sizeof(T);
    return Status::kSuccess;
  }

  [[nodiscard]] Status ReadString(size_t len, std::string* out) {
    if (*bytes_remaining_ < len) {
      return StatusError(StatusCode::kCorrupt, "truncated row block stream");
    }
    out->resize(len);
    if (len > 0) {
      const Status st = reader_->ReadExact(out->data(), len);
      if (st != Status::kSuccess) {
        out->clear();
        return st;
      }
      *bytes_remaining_ -= len;
    }
    return Status::kSuccess;
  }

  [[nodiscard]] Status ReadVarCharValue(size_t len, Value* out) {
    if (*bytes_remaining_ < len) {
      return StatusError(StatusCode::kCorrupt,
                         "truncated varchar in row spill stream");
    }
    if (len == 0) {
      out->CopyFromStringView(std::string_view());
      return Status::kSuccess;
    }
    std::string tmp(len, '\0');
    RETURN_IF_FAIL(reader_->ReadExact(tmp.data(), len));
    *bytes_remaining_ -= len;
    // Move directly into Value's owned StringPayload (1x peak memory, no
    // second allocation/memcpy).
    out->SetString(std::move(tmp));
    return Status::kSuccess;
  }

  [[nodiscard]] Status ReadBytesValue(size_t len, Value* out) {
    if (*bytes_remaining_ < len) {
      return StatusError(StatusCode::kCorrupt,
                         "truncated bytes in row spill stream");
    }
    if (len == 0) {
      out->CopyFromBytesView(std::string_view());
      return Status::kSuccess;
    }
    std::string tmp(len, '\0');
    RETURN_IF_FAIL(reader_->ReadExact(tmp.data(), len));
    *bytes_remaining_ -= len;
    out->SetBytes(std::move(tmp));
    return Status::kSuccess;
  }

 private:
  SpillSegmentReader* reader_;
  uint64_t* bytes_remaining_;
};

template <typename T>
void AppendPod(T val, std::string* dst) {
  // append() writes the bytes once; resize() would zero-fill then memcpy.
  const char* bytes = reinterpret_cast<const char*>(&val);
  dst->append(bytes, sizeof(T));
}

Status EncodeValueImpl(const Value& val, std::string* dst, int depth) {
  // Only arrays/structs consume a nesting level. A scalar at depth 0 is valid
  // and matches Value::CheckSerializableWithDepth / DecodeSpillValue, so a very
  // deeply nested container's scalar elements are not rejected at the boundary.
  if ((val.type == ValueType::kArray || val.type == ValueType::kStruct) &&
      depth <= 0) {
    return StatusError(StatusCode::kTooBigData,
                       "value nesting depth exceeds spill codec limit");
  }
  const auto raw_type = static_cast<uint8_t>(val.type);
  const auto tag = static_cast<uint8_t>((raw_type & 0x07U) |
                                        ((val.Collation() & 0x07U) << 3U) |
                                        ((raw_type & 0x08U) << 3U));
  AppendPod(tag, dst);
  switch (val.type) {
    case ValueType::kNull:
      return Status::kSuccess;
    case ValueType::kInt64:
    case ValueType::kDate:
      AppendPod(val.value.int_value, dst);
      return Status::kSuccess;
    case ValueType::kDouble:
      AppendPod(val.value.double_value, dst);
      return Status::kSuccess;
    case ValueType::kNumeric: {
      std::array<char, Numeric128::kSerializedSize> buf{};
      val.value.numeric_value.SerializeTo(buf.data());
      dst->append(buf.data(), buf.size());
      return Status::kSuccess;
    }
    case ValueType::kVarChar:
    case ValueType::kBytes: {
      if (val.value.varchar_value.size() >
          std::numeric_limits<uint32_t>::max()) {
        return StatusError(StatusCode::kTooBigData,
                           "varchar value exceeds 4GiB spill limit");
      }
      const auto len = static_cast<uint32_t>(val.value.varchar_value.size());
      AppendPod(len, dst);
      if (len > 0) {
        dst->append(val.value.varchar_value);
      }
      return Status::kSuccess;
    }
    case ValueType::kArray: {
      const std::string_view sql_type = val.ArrayElementSqlType();
      if (sql_type.size() > std::numeric_limits<uint32_t>::max()) {
        return StatusError(StatusCode::kTooBigData,
                           "array SQL type exceeds 4GiB spill limit");
      }
      const auto type_len = static_cast<uint32_t>(sql_type.size());
      AppendPod(type_len, dst);
      if (type_len > 0) {
        dst->append(sql_type);
      }
      const auto& elems = val.ArrayElements();
      if (elems.size() > std::numeric_limits<uint32_t>::max()) {
        return StatusError(StatusCode::kTooBigData,
                           "array element count exceeds spill limit");
      }
      const auto count = static_cast<uint32_t>(elems.size());
      AppendPod(count, dst);
      for (const Value& elem : elems) {
        RETURN_IF_FAIL(EncodeValueImpl(elem, dst, depth - 1));
      }
      return Status::kSuccess;
    }
    case ValueType::kStruct: {
      const auto& fields = val.StructFields();
      if (fields.size() > std::numeric_limits<uint32_t>::max()) {
        return StatusError(StatusCode::kTooBigData,
                           "struct field count exceeds spill limit");
      }
      AppendPod(static_cast<uint32_t>(fields.size()), dst);
      for (const auto& [name, field] : fields) {
        if (name.size() > std::numeric_limits<uint32_t>::max()) {
          return StatusError(StatusCode::kTooBigData,
                             "struct field name exceeds 4GiB spill limit");
        }
        const auto name_len = static_cast<uint32_t>(name.size());
        AppendPod(name_len, dst);
        if (name_len > 0) {
          dst->append(name);
        }
        RETURN_IF_FAIL(EncodeValueImpl(field, dst, depth - 1));
      }
      return Status::kSuccess;
    }
  }
  return StatusError(StatusCode::kUnknownType,
                     "unsupported ValueType in row spill codec");
}

template <typename ByteSource>
StatusOr<Value> DecodeValueImpl(ByteSource* src, int max_depth,
                                DecodeBudget* budget) {
  // The depth budget is consumed by arrays only: read the tag first so a
  // scalar element at max_depth == 0 is still accepted (same boundary as
  // EncodeValueImpl and Value::CheckSerializableWithDepth).
  uint8_t tag = 0;
  RETURN_IF_FAIL(src->ReadPod(&tag));
  if ((tag & 0x80U) != 0U) {
    return StatusError(StatusCode::kCorrupt,
                       "invalid tag byte in row spill stream");
  }
  const auto raw_vt =
      static_cast<uint8_t>((tag & 0x07U) | ((tag & 0x40U) >> 3U));
  const auto vt = static_cast<ValueType>(raw_vt);
  const uint8_t collation = (tag >> 3U) & 0x07U;
  if (collation > 5) {
    return StatusError(StatusCode::kCorrupt,
                       "corrupt collation tag in row spill stream");
  }
  switch (vt) {
    case ValueType::kNull:
    case ValueType::kInt64:
    case ValueType::kDate:
    case ValueType::kDouble:
    case ValueType::kNumeric:
    case ValueType::kVarChar:
    case ValueType::kBytes:
      break;
    case ValueType::kArray:
    case ValueType::kStruct:
      if (max_depth <= 0) {
        return StatusError(StatusCode::kCorrupt,
                           "array nesting depth exceeded during spill decode");
      }
      break;
    default:
      return StatusError(StatusCode::kCorrupt,
                         "invalid ValueType in row spill stream");
  }
  RETURN_IF_FAIL(budget->Charge(sizeof(Value)));
  switch (vt) {
    case ValueType::kNull: {
      Value out;
      // Keep the tag exactly as Value::operator>> (Decoder) does. Tag 3 is
      // the unsigned marker rather than a collation, but Value::IsUnsigned()
      // already requires a non-NULL payload, so preserving it here cannot
      // turn a NULL into an unsigned value; special-casing it would make the
      // spill and Encoder/Decoder paths disagree about Collation()/LIKE.
      out.SetCollation(collation);
      return out;
    }
    case ValueType::kInt64: {
      int64_t v = 0;
      RETURN_IF_FAIL(src->ReadPod(&v));
      Value out(v);
      out.SetCollation(collation);
      return out;
    }
    case ValueType::kDate: {
      int64_t v = 0;
      RETURN_IF_FAIL(src->ReadPod(&v));
      Value out = Value::DateFromDays(v);
      if (out.DateDays() != v) {
        return StatusError(StatusCode::kCorrupt,
                           "out-of-range DATE in row spill stream");
      }
      out.SetCollation(collation);
      return out;
    }
    case ValueType::kDouble: {
      double d = 0.0;
      RETURN_IF_FAIL(src->ReadPod(&d));
      Value out(d);
      out.SetCollation(collation);
      return out;
    }
    case ValueType::kNumeric: {
      std::array<char, Numeric128::kSerializedSize> buf{};
      RETURN_IF_FAIL(src->ReadPod(&buf));
      ASSIGN_OR_RETURN(
          Numeric128, num,
          Numeric128::TryDeserialize(std::string_view(buf.data(), buf.size())));
      Value out = Value::Numeric(num);
      out.SetCollation(collation);
      return out;
    }
    case ValueType::kVarChar: {
      uint32_t len = 0;
      RETURN_IF_FAIL(src->ReadPod(&len));
      if (src->Remaining() < len) {
        return StatusError(StatusCode::kCorrupt,
                           "truncated varchar in row spill stream");
      }
      if (len > 0) {
        RETURN_IF_FAIL(budget->Charge(kHeapPayloadOverhead + len));
      }
      Value out;
      RETURN_IF_FAIL(src->ReadVarCharValue(len, &out));
      out.SetCollation(collation);
      return out;
    }
    case ValueType::kBytes: {
      uint32_t len = 0;
      RETURN_IF_FAIL(src->ReadPod(&len));
      if (src->Remaining() < len) {
        return StatusError(StatusCode::kCorrupt,
                           "truncated bytes in row spill stream");
      }
      if (len > 0) {
        RETURN_IF_FAIL(budget->Charge(kHeapPayloadOverhead + len));
      }
      Value out;
      RETURN_IF_FAIL(src->ReadBytesValue(len, &out));
      out.SetCollation(collation);
      return out;
    }
    case ValueType::kArray: {
      if (max_depth <= 0) {
        return StatusError(StatusCode::kCorrupt,
                           "array nesting depth exceeded during spill decode");
      }
      uint32_t type_len = 0;
      RETURN_IF_FAIL(src->ReadPod(&type_len));
      if (src->Remaining() < type_len) {
        return StatusError(StatusCode::kCorrupt,
                           "truncated array SQL type in row spill stream");
      }
      RETURN_IF_FAIL(budget->Charge(kHeapPayloadOverhead + type_len));
      std::string sql_type;
      RETURN_IF_FAIL(src->ReadString(type_len, &sql_type));
      uint32_t count = 0;
      RETURN_IF_FAIL(src->ReadPod(&count));
      if (src->Remaining() < count) {
        // Each element consumes at least 1 byte tag, so this is the tightest
        // format-level validity bound: do not add an arbitrary smaller cap
        // that would reject valid arrays.
        return StatusError(StatusCode::kCorrupt,
                           "corrupt array count in row spill stream");
      }
      const auto reserve_n =
          std::min<size_t>({count, kUpfrontReserveCap,
                            (budget->Remaining() / sizeof(Value)) + 1});
      std::vector<Value> elems;
      elems.reserve(reserve_n);
      for (uint32_t i = 0; i < count; ++i) {
        if (src->Remaining() < count - i) {
          return StatusError(StatusCode::kCorrupt,
                             "truncated array in row spill stream");
        }
        ASSIGN_OR_RETURN(Value, elem,
                         DecodeValueImpl(src, max_depth - 1, budget));
        elems.push_back(std::move(elem));
      }
      Value out = Value::Array(std::move(elems), std::move(sql_type));
      out.SetCollation(collation);
      return out;
    }
    case ValueType::kStruct: {
      if (max_depth <= 0) {
        return StatusError(StatusCode::kCorrupt,
                           "struct nesting depth exceeded during spill decode");
      }
      uint32_t count = 0;
      RETURN_IF_FAIL(src->ReadPod(&count));
      if (src->Remaining() < count) {
        return StatusError(StatusCode::kCorrupt,
                           "corrupt struct count in row spill stream");
      }
      RETURN_IF_FAIL(budget->Charge(kHeapPayloadOverhead));
      const auto reserve_n = std::min<size_t>(
          {count, kUpfrontReserveCap,
           (budget->Remaining() / sizeof(std::pair<std::string, Value>)) + 1});
      std::vector<std::pair<std::string, Value>> fields;
      fields.reserve(reserve_n);
      for (uint32_t i = 0; i < count; ++i) {
        uint32_t name_len = 0;
        RETURN_IF_FAIL(src->ReadPod(&name_len));
        if (src->Remaining() < name_len) {
          return StatusError(StatusCode::kCorrupt,
                             "truncated struct field name in row spill stream");
        }
        if (name_len > 0) {
          RETURN_IF_FAIL(budget->Charge(name_len));
        }
        std::string name;
        RETURN_IF_FAIL(src->ReadString(name_len, &name));
        ASSIGN_OR_RETURN(Value, field_val,
                         DecodeValueImpl(src, max_depth - 1, budget));
        fields.emplace_back(std::move(name), std::move(field_val));
      }
      Value out = Value::Struct(std::move(fields));
      out.SetCollation(collation);
      return out;
    }
  }
  return StatusError(StatusCode::kCorrupt,
                     "invalid ValueType in row spill stream");
}

template <typename ByteSource>
Status DecodeRowInto(ByteSource* src, DecodeBudget* budget, Row& row) {
  uint32_t col_count = 0;
  RETURN_IF_FAIL(src->ReadPod(&col_count));
  if (src->Remaining() < col_count) {
    return StatusError(StatusCode::kCorrupt,
                       "corrupt column count in row spill stream");
  }
  RETURN_IF_FAIL(budget->Charge(sizeof(Row)));
  const auto reserve_n =
      std::min<size_t>({col_count, kUpfrontReserveCap,
                        (budget->Remaining() / sizeof(Value)) + 1});
  auto& vals = row.values_;
  vals.clear();
  vals.reserve(reserve_n);
  for (uint32_t i = 0; i < col_count; ++i) {
    ASSIGN_OR_RETURN(
        Value, v,
        DecodeValueImpl(src, static_cast<int>(Value::kMaxArrayNestingDepth),
                        budget));
    vals.push_back(std::move(v));
  }
  return Status::kSuccess;
}

template <typename ByteSource>
StatusOr<Row> DecodeRowImpl(ByteSource* src, DecodeBudget* budget) {
  Row row;
  RETURN_IF_FAIL(DecodeRowInto(src, budget, row));
  return row;
}

template <typename ByteSource>
Status DecodeRowBlockStreamImpl(uint32_t row_count, ByteSource* src,
                                std::vector<Row>* rows_out,
                                DecodeBudget* budget) {
  // Every encoded row begins with a uint32_t column count, so row_count cannot
  // exceed payload_bytes / sizeof(uint32_t). Validate before reserve() to
  // guard against OOM on corrupt headers.
  if (static_cast<uint64_t>(row_count) > src->Remaining() / sizeof(uint32_t)) {
    return StatusError(StatusCode::kCorrupt, "corrupt row count in row block");
  }
  const size_t initial_size = rows_out->size();
  // Cap upfront reserve to match DecodeRowImpl/DecodeValueImpl so a huge
  // row_count with tiny rows never performs a single giant allocation, while
  // using geometric growth across multi-block appends to avoid O(N^2) copies.
  const auto reserve_n = std::min<size_t>(
      {row_count, kUpfrontReserveCap, (budget->Remaining() / sizeof(Row)) + 1});
  if (reserve_n <= std::numeric_limits<size_t>::max() - initial_size) {
    const size_t needed = initial_size + reserve_n;
    if (needed > rows_out->capacity()) {
      const size_t cap = rows_out->capacity();
      const size_t doubled = cap <= std::numeric_limits<size_t>::max() / 2
                                 ? cap * 2U
                                 : std::numeric_limits<size_t>::max();
      rows_out->reserve(std::max(needed, doubled));
    }
  }
  for (uint32_t i = 0; i < row_count; ++i) {
    StatusOr<Row> row = DecodeRowImpl(src, budget);
    if (!row.HasValue()) {
      rows_out->resize(initial_size);
      return row.GetStatus();
    }
    rows_out->push_back(row.MoveValue());
  }
  if (src->Remaining() != 0) {
    rows_out->resize(initial_size);
    return StatusError(StatusCode::kCorrupt,
                       "trailing unconsumed bytes in row block");
  }
  return Status::kSuccess;
}

}  // namespace

size_t EstimateValueMemoryBytes(const Value& val) noexcept {
  size_t total = sizeof(Value);
  switch (val.type) {
    case ValueType::kNull:
    case ValueType::kInt64:
    case ValueType::kDate:
    case ValueType::kDouble:
    case ValueType::kNumeric:
      // Scalar overwrites intentionally retain any prior OwnedValuePayload
      // behind the type tag; include its heap footprint so OOC memory
      // accounting never undercounts reused Value slots.
      total += val.owned_data.RetainedHeapBytes();
      break;
    case ValueType::kVarChar:
    case ValueType::kBytes: {
      // OwnedValuePayload only allocates a StringPayload for a non-empty
      // string; an empty VARCHAR/BYTES owns no heap header at all unless a
      // reused slot still retains a prior StringPayload buffer. Charge the
      // larger of the retained capacity footprint and the live string_view
      // footprint so both reused shrunk slots and borrowed views are accounted
      // accurately.
      const size_t retained = val.owned_data.RetainedHeapBytes();
      const size_t live =
          val.value.varchar_value.empty()
              ? size_t{0}
              : kHeapPayloadOverhead + val.value.varchar_value.size();
      total += std::max(retained, live);
      break;
    }
    case ValueType::kArray: {
      const auto& elements = val.ArrayElements();
      total += kHeapPayloadOverhead + val.ArrayElementSqlType().size();
      // Live elements are counted recursively below; only the vector's spare
      // capacity is extra heap memory that would otherwise be missed.
      if (elements.capacity() > elements.size()) {
        total += (elements.capacity() - elements.size()) * sizeof(Value);
      }
      for (const Value& elem : elements) {
        total += EstimateValueMemoryBytes(elem);
      }
      break;
    }
    case ValueType::kStruct: {
      const auto& fields = val.StructFields();
      total += kHeapPayloadOverhead;
      if (fields.capacity() > fields.size()) {
        total += (fields.capacity() - fields.size()) *
                 sizeof(std::pair<std::string, Value>);
      }
      for (const auto& [name, field] : fields) {
        total += sizeof(std::string) + std::max(name.size(), name.capacity()) +
                 EstimateValueMemoryBytes(field);
      }
      break;
    }
  }
  return total;
}

size_t EstimateRowMemoryBytes(const Row& row) noexcept {
  size_t total = sizeof(Row);
  if (row.values_.capacity() > row.values_.size()) {
    total += (row.values_.capacity() - row.values_.size()) * sizeof(Value);
  }
  for (const Value& v : row.values_) {
    total += EstimateValueMemoryBytes(v);
  }
  return total;
}

Status EncodeSpillValue(const Value& val, std::string* dst, int max_depth) {
  if (dst == nullptr) {
    return StatusError(StatusCode::kInvalidArgument,
                       "null dst in EncodeSpillValue");
  }
  const size_t saved_size = dst->size();
  try {
    const Status st = EncodeValueImpl(val, dst, max_depth);
    if (st != Status::kSuccess) {
      dst->resize(saved_size);
    }
    return st;
  } catch (const std::bad_alloc&) {
    dst->resize(saved_size);
    return StatusError(StatusCode::kMemoryLimitExceeded,
                       "out of memory in EncodeSpillValue");
  } catch (const std::length_error&) {
    dst->resize(saved_size);
    return StatusError(StatusCode::kMemoryLimitExceeded,
                       "allocation too large in EncodeSpillValue");
  }
}

StatusOr<Value> DecodeSpillValue(std::string_view* src, int max_depth,
                                 RowDecodeLimits limits) {
  if (src == nullptr) {
    return StatusError(StatusCode::kInvalidArgument,
                       "null src in DecodeSpillValue");
  }
  try {
    SpanByteSource byte_src(src);
    DecodeBudget budget{.used = 0, .limit = limits.max_memory_bytes};
    return DecodeValueImpl(&byte_src, max_depth, &budget);
  } catch (const std::bad_alloc&) {
    return StatusError(StatusCode::kMemoryLimitExceeded,
                       "out of memory in DecodeSpillValue");
  } catch (const std::length_error&) {
    return StatusError(StatusCode::kMemoryLimitExceeded,
                       "allocation too large in DecodeSpillValue");
  }
}

Status EncodeSpillRow(const Row& row, std::string* dst) {
  if (dst == nullptr) {
    return StatusError(StatusCode::kInvalidArgument,
                       "null dst in EncodeSpillRow");
  }
  if (row.values_.size() > std::numeric_limits<uint32_t>::max()) {
    return StatusError(StatusCode::kTooBigData,
                       "row column count exceeds spill limit");
  }
  const size_t saved_size = dst->size();
  try {
    AppendPod(static_cast<uint32_t>(row.values_.size()), dst);
    for (const Value& v : row.values_) {
      const Status st = EncodeValueImpl(
          v, dst, static_cast<int>(Value::kMaxArrayNestingDepth));
      if (st != Status::kSuccess) {
        dst->resize(saved_size);
        return st;
      }
    }
    return Status::kSuccess;
  } catch (const std::bad_alloc&) {
    dst->resize(saved_size);
    return StatusError(StatusCode::kMemoryLimitExceeded,
                       "out of memory in EncodeSpillRow");
  } catch (const std::length_error&) {
    dst->resize(saved_size);
    return StatusError(StatusCode::kMemoryLimitExceeded,
                       "allocation too large in EncodeSpillRow");
  }
}

StatusOr<Row> DecodeSpillRow(std::string_view* src, RowDecodeLimits limits) {
  if (src == nullptr) {
    return StatusError(StatusCode::kInvalidArgument,
                       "null src in DecodeSpillRow");
  }
  try {
    SpanByteSource byte_src(src);
    DecodeBudget budget{.used = 0, .limit = limits.max_memory_bytes};
    return DecodeRowImpl(&byte_src, &budget);
  } catch (const std::bad_alloc&) {
    return StatusError(StatusCode::kMemoryLimitExceeded,
                       "out of memory in DecodeSpillRow");
  } catch (const std::length_error&) {
    return StatusError(StatusCode::kMemoryLimitExceeded,
                       "allocation too large in DecodeSpillRow");
  }
}

Status EncodeRowBlock(std::span<const Row> rows, std::string* dst) {
  if (dst == nullptr) {
    return StatusError(StatusCode::kInvalidArgument,
                       "null dst in EncodeRowBlock");
  }
  if (rows.size() > std::numeric_limits<uint32_t>::max()) {
    return StatusError(StatusCode::kTooBigData,
                       "row block count exceeds uint32_t");
  }
  // [row_count, payload_bytes] only: no magic/version, as with OOC spill
  // frames (temporary storage, never shared across binary versions).
  const size_t header_off = dst->size();
  try {
    AppendPod(static_cast<uint32_t>(rows.size()), dst);
    AppendPod(uint32_t{0}, dst);  // placeholder for payload_bytes
    const size_t payload_start = dst->size();
    for (const Row& row : rows) {
      const Status status = EncodeSpillRow(row, dst);
      if (status != Status::kSuccess) {
        dst->resize(header_off);
        return status;
      }
    }
    const size_t payload_bytes = dst->size() - payload_start;
    if (payload_bytes > std::numeric_limits<uint32_t>::max()) {
      dst->resize(header_off);
      return StatusError(StatusCode::kTooBigData,
                         "row block payload exceeds uint32_t");
    }
    const auto pbytes = static_cast<uint32_t>(payload_bytes);
    std::memcpy(dst->data() + header_off + sizeof(uint32_t), &pbytes,
                sizeof(uint32_t));
    return Status::kSuccess;
  } catch (const std::bad_alloc&) {
    dst->resize(header_off);
    return StatusError(StatusCode::kMemoryLimitExceeded,
                       "out of memory in EncodeRowBlock");
  } catch (const std::length_error&) {
    dst->resize(header_off);
    return StatusError(StatusCode::kMemoryLimitExceeded,
                       "allocation too large in EncodeRowBlock");
  }
}

Status RowBlockCursor::Open(std::string_view frame) {
  payload_ = {};
  remaining_ = 0;
  SpanByteSource header(&frame);
  uint32_t rows = 0;
  uint32_t bytes = 0;
  RETURN_IF_FAIL(header.ReadPod(&rows));
  RETURN_IF_FAIL(header.ReadPod(&bytes));
  if (bytes != frame.size() || rows > bytes / sizeof(uint32_t) ||
      (rows == 0 && bytes != 0)) {
    return Status::kCorrupt;
  }
  remaining_ = rows;
  payload_ = frame;
  return Status::kSuccess;
}

StatusOr<bool> RowBlockCursor::Next(Row& out, RowDecodeLimits limits) {
  if (remaining_ == 0) {
    return false;
  }
  try {
    auto input = payload_;
    SpanByteSource src(&input);
    DecodeBudget budget{.used = 0, .limit = limits.max_memory_bytes};
    RETURN_IF_FAIL(DecodeRowInto(&src, &budget, out));
    if (remaining_ == 1 && !input.empty()) {
      return Status::kCorrupt;
    }
    payload_ = input;
    --remaining_;
    return true;
  } catch (const std::bad_alloc&) {
    return Status::kMemoryLimitExceeded;
  } catch (const std::length_error&) {
    return Status::kMemoryLimitExceeded;
  }
}

Status DecodeRowBlock(std::string_view* src, std::vector<Row>* rows_out,
                      RowDecodeLimits limits) {
  if (src == nullptr || rows_out == nullptr) {
    return StatusError(StatusCode::kInvalidArgument,
                       "null argument in DecodeRowBlock");
  }
  const size_t initial_size = rows_out->size();
  try {
    SpanByteSource header_src(src);
    uint32_t row_count = 0;
    uint32_t payload_bytes = 0;
    RETURN_IF_FAIL(header_src.ReadPod(&row_count));
    RETURN_IF_FAIL(header_src.ReadPod(&payload_bytes));
    if (src->size() < payload_bytes) {
      return StatusError(StatusCode::kCorrupt, "truncated row block payload");
    }
    std::string_view payload = src->substr(0, payload_bytes);
    src->remove_prefix(payload_bytes);
    SpanByteSource payload_src(&payload);
    DecodeBudget budget{.used = 0, .limit = limits.max_memory_bytes};
    return DecodeRowBlockStreamImpl(row_count, &payload_src, rows_out, &budget);
  } catch (const std::bad_alloc&) {
    rows_out->resize(initial_size);
    return StatusError(StatusCode::kMemoryLimitExceeded,
                       "out of memory in DecodeRowBlock");
  } catch (const std::length_error&) {
    rows_out->resize(initial_size);
    return StatusError(StatusCode::kMemoryLimitExceeded,
                       "allocation too large in DecodeRowBlock");
  }
}

Status WriteRowBlock(SpillSegmentWriter* writer, std::span<const Row> rows,
                     std::string* scratch_buffer) {
  if (writer == nullptr) {
    return StatusError(StatusCode::kInvalidArgument,
                       "null writer in WriteRowBlock");
  }
  try {
    std::string local;
    std::string* buf = (scratch_buffer != nullptr) ? scratch_buffer : &local;
    buf->clear();
    Status encoded = EncodeRowBlock(rows, buf);
    if (encoded != Status::kSuccess) {
      buf->clear();
      return encoded;
    }
    const Status written = writer->Write(buf->data(), buf->size());
    if (written != Status::kSuccess) {
      buf->clear();
    }
    return written;
  } catch (const std::bad_alloc&) {
    if (scratch_buffer != nullptr) {
      scratch_buffer->clear();
    }
    return StatusError(StatusCode::kMemoryLimitExceeded,
                       "out of memory in WriteRowBlock");
  } catch (const std::length_error&) {
    if (scratch_buffer != nullptr) {
      scratch_buffer->clear();
    }
    return StatusError(StatusCode::kMemoryLimitExceeded,
                       "allocation too large in WriteRowBlock");
  }
}

StatusOr<bool> ReadRowBlock(SpillSegmentReader* reader,
                            std::vector<Row>* rows_out,
                            std::string* scratch_buffer,
                            RowDecodeLimits limits) {
  // Always clear scratch_buffer up front; streaming directly from
  // SpillSegmentReader eliminates the full-block raw staging copy altogether.
  if (scratch_buffer != nullptr) {
    scratch_buffer->clear();
  }
  if (reader == nullptr || rows_out == nullptr) {
    return StatusError(StatusCode::kInvalidArgument,
                       "null argument in ReadRowBlock");
  }
  const size_t initial_size = rows_out->size();
  try {
    RETURN_IF_FAIL(reader->Open());
    if (reader->Eof()) {
      return false;
    }
    std::array<uint32_t, 2> header = {0, 0};
    RETURN_IF_FAIL(reader->ReadExact(header.data(), sizeof(header)));
    const uint32_t row_count = header[0];
    const uint32_t payload_bytes = header[1];
    if (payload_bytes > reader->Remaining()) {
      return StatusError(StatusCode::kCorrupt, "truncated row block payload");
    }
    uint64_t remaining = payload_bytes;
    BoundedSegmentByteSource src(reader, &remaining);
    DecodeBudget budget{.used = 0, .limit = limits.max_memory_bytes};
    RETURN_IF_FAIL(
        DecodeRowBlockStreamImpl(row_count, &src, rows_out, &budget));
    return true;
  } catch (const std::bad_alloc&) {
    rows_out->resize(initial_size);
    return StatusError(StatusCode::kMemoryLimitExceeded,
                       "out of memory in ReadRowBlock");
  } catch (const std::length_error&) {
    rows_out->resize(initial_size);
    return StatusError(StatusCode::kMemoryLimitExceeded,
                       "allocation too large in ReadRowBlock");
  }
}

RowBlockStreamReader::RowBlockStreamReader(SpillSegmentReader* reader,
                                           RowDecodeLimits limits) noexcept
    : reader_(reader), limits_(limits) {}

void RowBlockStreamReader::Reset() noexcept {
  block_rows_remaining_ = 0;
  block_bytes_remaining_ = 0;
  in_block_ = false;
}

StatusOr<bool> RowBlockStreamReader::NextRow(Row* row_out) {
  if (reader_ == nullptr || row_out == nullptr) {
    return StatusError(StatusCode::kInvalidArgument,
                       "null argument in RowBlockStreamReader::NextRow");
  }
  try {
    while (block_rows_remaining_ == 0) {
      if (in_block_) {
        if (block_bytes_remaining_ != 0) {
          return StatusError(StatusCode::kCorrupt,
                             "trailing unconsumed bytes in row block");
        }
        in_block_ = false;
      }
      RETURN_IF_FAIL(reader_->Open());
      if (reader_->Eof()) {
        return false;
      }
      std::array<uint32_t, 2> header = {0, 0};
      RETURN_IF_FAIL(reader_->ReadExact(header.data(), sizeof(header)));
      const uint32_t row_count = header[0];
      const uint32_t payload_bytes = header[1];
      if (payload_bytes > reader_->Remaining()) {
        return StatusError(StatusCode::kCorrupt, "truncated row block payload");
      }
      if (static_cast<uint64_t>(row_count) > payload_bytes / sizeof(uint32_t)) {
        return StatusError(StatusCode::kCorrupt,
                           "corrupt row count in row block");
      }
      if (row_count == 0) {
        if (payload_bytes != 0) {
          return StatusError(StatusCode::kCorrupt,
                             "trailing unconsumed bytes in row block");
        }
        continue;
      }
      block_rows_remaining_ = row_count;
      block_bytes_remaining_ = payload_bytes;
      in_block_ = true;
    }

    BoundedSegmentByteSource src(reader_, &block_bytes_remaining_);
    DecodeBudget budget{.used = 0, .limit = limits_.max_memory_bytes};
    ASSIGN_OR_RETURN(Row, row, DecodeRowImpl(&src, &budget));
    --block_rows_remaining_;
    if (block_rows_remaining_ == 0) {
      if (block_bytes_remaining_ != 0) {
        return StatusError(StatusCode::kCorrupt,
                           "trailing unconsumed bytes in row block");
      }
      in_block_ = false;
    }
    *row_out = std::move(row);
    return true;
  } catch (const std::bad_alloc&) {
    return StatusError(StatusCode::kMemoryLimitExceeded,
                       "out of memory in RowBlockStreamReader::NextRow");
  } catch (const std::length_error&) {
    return StatusError(StatusCode::kMemoryLimitExceeded,
                       "allocation too large in RowBlockStreamReader::NextRow");
  }
}

}  // namespace tinylamb
