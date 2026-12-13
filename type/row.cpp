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

#include "type/row.hpp"

#include <algorithm>
#include <array>
#include <bit>
#include <cstdint>
#include <cstring>
#include <functional>
#include <iostream>
#include <optional>
#include <sstream>
#include <stdexcept>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#if (defined(__x86_64__) || defined(__i386__)) && \
    (defined(__GNUC__) || defined(__clang__))
#include <immintrin.h>
#define TINYLAMB_ROW_BSWAP_X86 1
#endif

#include "common/constants.hpp"
#include "common/decoder.hpp"
#include "common/encoder.hpp"
#include "common/exc_shim.hpp"
#include "common/log_message.hpp"
#include "common/serdes.hpp"
#include "type/date.hpp"
#include "type/schema.hpp"
#include "type/value.hpp"
#include "type/value_type.hpp"

namespace tinylamb {

namespace {
bool AssignFixed(Value& dst, ValueType type, uint64_t bits) {
  if (type == ValueType::kDouble) {
    dst.value.double_value = std::bit_cast<double>(bits);
  } else {
    const auto value = static_cast<int64_t>(bits);
    if (type == ValueType::kDate &&
        (value < kDateMinDays || value > kDateMaxDays)) [[unlikely]] {
      return false;
    }
    dst.value.int_value = value;
  }
  dst.type = type;
  dst.SetCollation(0);
  return true;
}

#ifdef TINYLAMB_ROW_BSWAP_X86
bool HasAvx2RowBswap() noexcept {
  static const bool supported = __builtin_cpu_supports("avx2");
  return supported;
}

__attribute__((target("avx2"))) slot_t DecodeFixedNoNullAvx2(
    const char* src, slot_t count, const ValueType* types, Value* out) {
  const __m256i swap64 =
      _mm256_setr_epi8(7, 6, 5, 4, 3, 2, 1, 0, 15, 14, 13, 12, 11, 10, 9, 8, 7,
                       6, 5, 4, 3, 2, 1, 0, 15, 14, 13, 12, 11, 10, 9, 8);
  slot_t i = 0;
  const auto vec_end = static_cast<slot_t>(count & ~slot_t{3});
  for (; i < vec_end; i = static_cast<slot_t>(i + 4)) {
    const __m256i raw = _mm256_loadu_si256(
        reinterpret_cast<const __m256i*>(src + (i * sizeof(uint64_t))));
    const __m256i swapped = _mm256_shuffle_epi8(raw, swap64);
    alignas(32) std::array<uint64_t, 4> lanes{};
    _mm256_store_si256(reinterpret_cast<__m256i*>(lanes.data()), swapped);
    for (slot_t k = 0; k < 4; ++k) {
      if (!AssignFixed(out[i + k], types[i + k], lanes[k])) [[unlikely]] {
        // Leave the invalid lane to the scalar tail for the error report.
        return i + k;
      }
    }
  }
  return i;
}
#endif

bool IsOutOfLineEligible(ValueType vt, bool is_interval) noexcept {
  return vt == ValueType::kBytes || (vt == ValueType::kVarChar && !is_interval);
}

// Parses and validates the versioned out-of-line extended row header starting
// at byte 0 of `src[0..max_len)` (caller has verified first u16 ==
// kRowExtHeaderSentinel). Extracts column count, null bitmap pointer, and the
// validated reference table.
Status ParseExtendedRowHeaderBounded(
    const char* src, size_t max_len, const Schema* sc,
    const RowDecodePlan* plan, slot_t* out_col_count, const char** out_bitmap,
    std::vector<OutOfLineRef>* out_refs, size_t* next_offset) {
  // Minimum: 2B sentinel + 1B version + 2B encoded_count + 2B ref_count.
  if (max_len < sizeof(slot_t) + 1 + sizeof(slot_t) + sizeof(slot_t)) {
    return StatusError(StatusCode::kCorrupt,
                       "truncated out-of-line row extension header");
  }
  size_t offset = sizeof(slot_t);  // skip 0x8000 sentinel
  const auto ext_version = static_cast<uint8_t>(src[offset++]);
  if (ext_version != kRowOutOfLineFormatVersion) {
    return StatusError(StatusCode::kCorrupt,
                       "unsupported out-of-line row extension version");
  }
  slot_t encoded_count = 0;
  offset += DeserializeSlot(src + offset, &encoded_count);
  const bool has_null = (encoded_count & kRowNullBitmapFlag) != 0;
  const auto col_count =
      static_cast<slot_t>(encoded_count & kRowColumnCountMask);
  if (sc != nullptr && col_count != sc->ColumnCount()) {
    return StatusError(StatusCode::kCorrupt, "row image column count mismatch");
  }
  if (plan != nullptr && col_count != plan->stored_count) {
    return StatusError(StatusCode::kCorrupt, "row image column count mismatch");
  }
  const char* bitmap = nullptr;
  if (has_null) {
    const size_t bmp_bytes = (static_cast<size_t>(col_count) + 7) / 8;
    if (max_len - offset < bmp_bytes) {
      return StatusError(StatusCode::kCorrupt, "truncated row nullmap");
    }
    bitmap = src + offset;
    offset += bmp_bytes;
  }
  if (max_len - offset < sizeof(slot_t)) {
    return StatusError(StatusCode::kCorrupt,
                       "truncated out-of-line reference count");
  }
  slot_t ref_count = 0;
  offset += DeserializeSlot(src + offset, &ref_count);
  if (ref_count == 0 || ref_count > col_count) {
    return StatusError(StatusCode::kCorrupt,
                       "invalid out-of-line reference count in row image");
  }
  const size_t table_bytes =
      static_cast<size_t>(ref_count) * OutOfLineRef::kWireBytes;
  if (max_len - offset < table_bytes) {
    return StatusError(StatusCode::kCorrupt,
                       "truncated out-of-line reference table in row image");
  }
  out_refs->clear();
  out_refs->reserve(ref_count);
  bool has_prev = false;
  slot_t prev_col = 0;
  for (slot_t i = 0; i < ref_count; ++i) {
    OutOfLineRef ref;
    offset += DeserializeSlot(src + offset, &ref.column);
    std::memcpy(ref.id.bytes.data(), src + offset, OutOfLineValueId::kByteSize);
    offset += OutOfLineValueId::kByteSize;
    offset += DeserializeU64(src + offset, &ref.logical_length);
    if (ref.column >= col_count) {
      return StatusError(StatusCode::kCorrupt,
                         "out-of-line reference column out of range");
    }
    if (has_prev && ref.column <= prev_col) {
      return StatusError(
          StatusCode::kCorrupt,
          "out-of-line reference columns not strictly ascending");
    }
    if (bitmap != nullptr && (bitmap[ref.column / 8] &
                              static_cast<char>(1U << (ref.column % 8))) != 0) {
      return StatusError(StatusCode::kCorrupt,
                         "out-of-line reference overlaps NULL column");
    }
    if (ref.id.IsZero() || ref.logical_length == 0) {
      return StatusError(StatusCode::kCorrupt,
                         "invalid zero out-of-line value id or length");
    }
    if (sc != nullptr) {
      const Column& col = sc->GetColumn(ref.column);
      if (!IsOutOfLineEligible(col.Type(), col.IsInterval())) {
        return StatusError(StatusCode::kCorrupt,
                           "out-of-line reference on non-eligible column type");
      }
    } else if (plan != nullptr) {
      const ValueType vt = plan->stored_types[ref.column];
      bool is_interval = false;
      if (ref.column < plan->column_is_interval.size()) {
        is_interval = plan->column_is_interval[ref.column] != 0;
      } else {
        const size_t kept_slot = plan->stored_slot[ref.column];
        is_interval = kept_slot != RowDecodePlan::kNoSlot &&
                      kept_slot < plan->slot_interval.size() &&
                      plan->slot_interval[kept_slot] != 0;
      }
      if (!IsOutOfLineEligible(vt, is_interval)) {
        return StatusError(StatusCode::kCorrupt,
                           "out-of-line reference on non-eligible column type");
      }
    }
    has_prev = true;
    prev_col = ref.column;
    out_refs->push_back(ref);
  }
  *out_col_count = col_count;
  *out_bitmap = bitmap;
  *next_offset = offset;
  return Status::kSuccess;
}

Status ResolveOutOfLineValue(const OutOfLineRef& ref, ValueType vt,
                             uint8_t collation, bool is_vector,
                             const OutOfLineResolver* resolver, Value* dst) {
  if (resolver == nullptr) {
    return StatusError(
        StatusCode::kCorrupt,
        "out-of-line column requires an OutOfLineResolver to materialize");
  }
  ASSIGN_OR_RETURN(std::string, payload,
                   resolver->ReadFull(ref.id, ref.logical_length));
  if (payload.size() != ref.logical_length) {
    return StatusError(StatusCode::kCorrupt,
                       "out-of-line payload length mismatch");
  }
  if (vt == ValueType::kBytes) {
    dst->CopyFromBytesView(payload);
    if (is_vector) {
      dst->SetVector();
    }
  } else {
    dst->CopyFromStringView(payload);
    if (collation != 0) {
      dst->SetCollation(collation);
    }
  }
  return Status::kSuccess;
}

StatusOr<size_t> TryPeekValueSerializedSize(  // NOLINT(misc-no-recursion)
    const char* src, size_t max_len, size_t need, ValueType vt,
    size_t depth = 0) {
  if (need > max_len) {
    return StatusError(StatusCode::kCorrupt, "row exceeds available bytes");
  }
  // Use the same limit (and the same >= boundary on kArray / kStruct) as the
  // other decode paths in value.cpp: 32 nested levels (depths 0..31) are valid
  // and their scalar leaves at depth 32 are allowed, while a 33rd nested array
  // or struct (depth == 32) is rejected.
  if ((vt == ValueType::kArray || vt == ValueType::kStruct) &&
      depth >= Value::kMaxArrayNestingDepth) {
    return StatusError(StatusCode::kCorrupt,
                       vt == ValueType::kArray
                           ? "array nesting depth exceeded"
                           : "struct nesting depth exceeded");
  }
  switch (vt) {
    case ValueType::kInt64:
    case ValueType::kDate:
    case ValueType::kDouble:
      if (max_len - need < sizeof(int64_t)) {
        return StatusError(StatusCode::kCorrupt, "row exceeds available bytes");
      }
      return need + sizeof(int64_t);
    case ValueType::kNumeric:
      if (max_len - need < Numeric128::kSerializedSize) {
        return StatusError(StatusCode::kCorrupt, "row exceeds available bytes");
      }
      return need + Numeric128::kSerializedSize;
    case ValueType::kVarChar:
    case ValueType::kBytes: {
      if (max_len - need < sizeof(bin_size_t)) {
        return StatusError(StatusCode::kCorrupt, "truncated varchar header");
      }
      bin_size_t len = 0;
      DeserializeSlot(src + need, &len);
      if (max_len - need < sizeof(bin_size_t) + len) {
        return StatusError(StatusCode::kCorrupt, "row exceeds available bytes");
      }
      return need + sizeof(bin_size_t) + len;
    }
    case ValueType::kArray: {
      if (max_len - need < sizeof(uint32_t) + sizeof(bin_size_t)) {
        return StatusError(StatusCode::kCorrupt, "truncated array header");
      }
      uint32_t elem_count = 0;
      need += DeserializeU32(src + need, &elem_count);
      constexpr uint32_t kMaxEncodedArrayElements = 1U << 20;
      if (elem_count > kMaxEncodedArrayElements) {
        return StatusError(StatusCode::kCorrupt, "corrupt array element count");
      }
      bin_size_t type_len = 0;
      DeserializeSlot(src + need, &type_len);
      if (max_len - need < sizeof(bin_size_t) + type_len) {
        return StatusError(StatusCode::kCorrupt, "truncated array type header");
      }
      need += sizeof(bin_size_t) + type_len;
      if (elem_count > max_len - need) {
        return StatusError(StatusCode::kCorrupt,
                           "truncated array element presence byte");
      }
      for (uint32_t i = 0; i < elem_count; ++i) {
        if (max_len - need < 1) {
          return StatusError(StatusCode::kCorrupt,
                             "truncated array element presence byte");
        }
        const bool present = src[need++] != 0;
        if (!present) {
          continue;
        }
        if (max_len - need < 1) {
          return StatusError(StatusCode::kCorrupt,
                             "truncated array element type byte");
        }
        const auto encoded_type = static_cast<uint8_t>(src[need++]);
        if ((encoded_type & 0x80U) != 0U) {
          return StatusError(StatusCode::kCorrupt, "invalid array element tag");
        }
        const auto elem_coll =
            static_cast<uint8_t>((encoded_type >> 3U) & 0x07U);
        const auto raw_elem_vt = static_cast<uint8_t>(
            (encoded_type & 0x07U) | ((encoded_type & 0x40U) >> 3U));
        if (elem_coll > 5 ||
            raw_elem_vt > static_cast<uint8_t>(ValueType::kNumeric)) {
          return StatusError(StatusCode::kCorrupt, "invalid array element tag");
        }
        const auto elem_vt = static_cast<ValueType>(raw_elem_vt);
        ASSIGN_OR_RETURN(
            size_t, next_need,
            TryPeekValueSerializedSize(src, max_len, need, elem_vt, depth + 1));
        need = next_need;
      }
      return need;
    }
    case ValueType::kStruct: {
      if (max_len - need < sizeof(uint32_t)) {
        return StatusError(StatusCode::kCorrupt, "truncated struct header");
      }
      uint32_t field_count = 0;
      need += DeserializeU32(src + need, &field_count);
      constexpr uint32_t kMaxEncodedStructFields = 1U << 20;
      if (field_count > kMaxEncodedStructFields) {
        return StatusError(StatusCode::kCorrupt, "corrupt struct field count");
      }
      if (field_count > max_len - need) {
        return StatusError(StatusCode::kCorrupt,
                           "truncated struct field header");
      }
      for (uint32_t i = 0; i < field_count; ++i) {
        if (max_len - need < sizeof(bin_size_t)) {
          return StatusError(StatusCode::kCorrupt,
                             "truncated struct field name length");
        }
        bin_size_t name_len = 0;
        DeserializeSlot(src + need, &name_len);
        if (max_len - need < sizeof(bin_size_t) + name_len) {
          return StatusError(StatusCode::kCorrupt,
                             "truncated struct field name");
        }
        need += sizeof(bin_size_t) + name_len;
        if (max_len - need < 1) {
          return StatusError(StatusCode::kCorrupt,
                             "truncated struct field presence byte");
        }
        const bool present = src[need++] != 0;
        if (!present) {
          continue;
        }
        if (max_len - need < 1) {
          return StatusError(StatusCode::kCorrupt,
                             "truncated struct field type byte");
        }
        const auto encoded_type = static_cast<uint8_t>(src[need++]);
        if ((encoded_type & 0x80U) != 0U) {
          return StatusError(StatusCode::kCorrupt, "invalid struct field tag");
        }
        const auto field_coll =
            static_cast<uint8_t>((encoded_type >> 3U) & 0x07U);
        const auto raw_field_vt = static_cast<uint8_t>(
            (encoded_type & 0x07U) | ((encoded_type & 0x40U) >> 3U));
        if (field_coll > 5 ||
            raw_field_vt > static_cast<uint8_t>(ValueType::kNumeric)) {
          return StatusError(StatusCode::kCorrupt, "invalid struct field tag");
        }
        const auto field_vt = static_cast<ValueType>(raw_field_vt);
        ASSIGN_OR_RETURN(size_t, next_need,
                         TryPeekValueSerializedSize(src, max_len, need,
                                                    field_vt, depth + 1));
        need = next_need;
      }
      return need;
    }
    default:
      return StatusError(StatusCode::kCorrupt,
                         "null column cannot be deserialized");
  }
}

}  // namespace

StatusOr<RowDecodePlan> RowDecodePlan::Build(const Schema& schema,
                                             const std::vector<slot_t>& kept) {
  const slot_t stored_count = schema.ColumnCount();
  for (size_t k = 0; k < kept.size(); ++k) {
    if (kept[k] >= stored_count) {
      return StatusError(StatusCode::kInvalidArgument,
                         "row decode plan column is out of range");
    }
    if (k > 0 && kept[k - 1] >= kept[k]) {
      return StatusError(StatusCode::kInvalidArgument,
                         "row decode plan columns must be strictly ascending");
    }
  }
  RowDecodePlan plan;
  plan.stored_count = stored_count;
  plan.kept_count = kept.size();
  plan.stored_types.reserve(stored_count);
  plan.stored_slot.assign(stored_count, kNoSlot);
  plan.column_is_interval.resize(stored_count, uint8_t{0});
  bool all_fixed = true;
  for (slot_t i = 0; i < stored_count; ++i) {
    const Column& col = schema.GetColumn(i);
    plan.stored_types.push_back(col.Type());
    plan.column_is_interval[i] = col.IsInterval() ? uint8_t{1} : uint8_t{0};
    if (FixedSerializedSize(col.Type()) == 0) {
      all_fixed = false;
    }
  }
  plan.all_fixed = all_fixed;
  plan.slot_unsigned.resize(kept.size(), uint8_t{0});
  plan.slot_interval.resize(kept.size(), uint8_t{0});
  plan.slot_collation.resize(kept.size(), uint8_t{0});
  plan.slot_vector.resize(kept.size(), uint8_t{0});
  for (size_t k = 0; k < kept.size(); ++k) {
    const slot_t col_idx = kept[k];
    const Column& col = schema.GetColumn(col_idx);
    plan.stored_slot[col_idx] = k;
    if (col.IsUnsigned() && col.Type() == ValueType::kInt64) {
      plan.slot_unsigned[k] = 1;
      plan.has_unsigned = true;
    }
    if (col.IsInterval()) {
      plan.slot_interval[k] = 1;
      plan.has_interval = true;
    }
    if (col.GetCollation() != 0 && col.Type() == ValueType::kVarChar) {
      plan.slot_collation[k] = col.GetCollation();
      plan.has_collation = true;
    }
    if (col.IsVector() && col.Type() == ValueType::kBytes) {
      plan.slot_vector[k] = 1;
      plan.has_vector = true;
    }
  }
  return plan;
}

size_t Row::Serialize(char* dst) const {
  const char* const original_offset = dst;
  const bool has_null = std::ranges::any_of(
      values_, [](const Value& value) { return value.IsNull(); });
  // Slot width is 16 bits; bit 15 (kRowNullBitmapFlag = 0x8000) is the null
  // bitmap flag, so a row holds at most kRowColumnCountMask (32,767) columns.
  // A 0-column row cannot have a NULL value, so encoded != 0x8000
  // (kRowExtHeaderSentinel) always holds for v1 inline rows.
  CHECK_MSG(values_.size() <= kRowColumnCountMask,
            "too many columns to serialize a row");
  const auto count = static_cast<slot_t>(values_.size());
  const slot_t encoded =
      has_null ? static_cast<slot_t>(count | kRowNullBitmapFlag) : count;
  CHECK_MSG(encoded != kRowExtHeaderSentinel,
            "inline row header collided with extended-row sentinel");
  dst += SerializeSlot(dst, encoded);
  if (has_null) {
    const size_t bitmap_size = (values_.size() + 7) / 8;
    memset(dst, 0, bitmap_size);
    for (size_t i = 0; i < values_.size(); ++i) {
      if (values_[i].IsNull()) {
        dst[i / 8] = static_cast<char>(static_cast<unsigned char>(dst[i / 8]) |
                                       (1U << (i % 8)));
      }
    }
    dst += bitmap_size;
  }
  for (const Value& value : values_) {
    if (!value.IsNull()) {
      dst += value.Serialize(dst);
    }
  }
  return static_cast<size_t>(dst - original_offset);
}

Status Row::CheckSerializable() const {
  if (values_.size() > kRowColumnCountMask) {
    return StatusError(StatusCode::kTooBigData,
                       "too many columns to serialize a row");
  }
  for (const Value& value : values_) {
    RETURN_IF_FAIL(value.CheckSerializable());
  }
  return Status::kSuccess;
}

Status Row::CheckLogicalSerializable(const Schema& sc) const {
  if (values_.size() > kRowColumnCountMask) {
    return StatusError(StatusCode::kTooBigData,
                       "too many columns to serialize a row");
  }
  for (size_t i = 0; i < values_.size(); ++i) {
    const Value& value = values_[i];
    const bool offload_eligible =
        i < sc.ColumnCount() &&
        IsOutOfLineEligible(sc.GetColumn(i).Type(),
                            sc.GetColumn(i).IsInterval()) &&
        value.type == sc.GetColumn(i).Type() &&
        IsOutOfLineEligible(value.type, value.IsInterval());
    if (offload_eligible) {
      RETURN_IF_FAIL(value.CheckLogicalSerializable());
    } else {
      RETURN_IF_FAIL(value.CheckSerializable());
    }
  }
  return Status::kSuccess;
}

bool Row::HasOutOfLineRefs(std::string_view image) noexcept {
  if (image.size() < sizeof(slot_t)) {
    return false;
  }
  slot_t encoded_count = 0;
  const char* encoded = image.data();
  DeserializeSlot(encoded, &encoded_count);
  return encoded_count == kRowExtHeaderSentinel;
}

StatusOr<std::vector<OutOfLineRef>> Row::ExtractOutOfLineRefs(
    std::string_view image, const Schema& sc) {
  if (image.size() < sizeof(slot_t)) {
    return StatusError(StatusCode::kCorrupt, "truncated row header");
  }
  if (!HasOutOfLineRefs(image)) {
    slot_t encoded_count = 0;
    const char* encoded = image.data();
    DeserializeSlot(encoded, &encoded_count);
    const auto count = static_cast<slot_t>(encoded_count & kRowColumnCountMask);
    if (count != sc.ColumnCount()) {
      return StatusError(StatusCode::kCorrupt,
                         "row image column count mismatch");
    }
    return std::vector<OutOfLineRef>{};
  }
  slot_t count = 0;
  const char* bitmap = nullptr;
  std::vector<OutOfLineRef> refs;
  size_t next_offset = 0;
  RETURN_IF_FAIL(ParseExtendedRowHeaderBounded(image.data(), image.size(), &sc,
                                               nullptr, &count, &bitmap, &refs,
                                               &next_offset));
  return refs;
}

size_t Row::SizeWithOutOfLine(const std::vector<OutOfLineRef>& refs) const {
  if (refs.empty()) {
    return Size();
  }
  // 2B sentinel (0x8000) + 1B version + 2B encoded_count + optional nullmap
  // + 2B ref_count + ref_count * 26B + inline payloads.
  size_t total = sizeof(slot_t) + 1 + sizeof(slot_t);
  const bool has_null = std::ranges::any_of(
      values_, [](const Value& value) { return value.IsNull(); });
  if (has_null) {
    total += (values_.size() + 7) / 8;
  }
  total += sizeof(slot_t) + (refs.size() * OutOfLineRef::kWireBytes);
  size_t ref_idx = 0;
  for (size_t i = 0; i < values_.size(); ++i) {
    if (ref_idx < refs.size() && refs[ref_idx].column == i) {
      ++ref_idx;
      continue;
    }
    if (!values_[i].IsNull()) {
      total += values_[i].Size();
    }
  }
  return total;
}

size_t Row::SerializeWithOutOfLine(const std::vector<OutOfLineRef>& refs,
                                   char* dst) const {
  if (refs.empty()) {
    return Serialize(dst);
  }
  const char* const original_offset = dst;
  const bool has_null = std::ranges::any_of(
      values_, [](const Value& value) { return value.IsNull(); });
  if (values_.empty() || values_.size() > kRowColumnCountMask) {
    LOG(FATAL) << "invalid column count to serialize an extended row";
  }
  const auto count = static_cast<slot_t>(values_.size());
  dst += SerializeSlot(dst, kRowExtHeaderSentinel);
  *dst++ = static_cast<char>(kRowOutOfLineFormatVersion);
  dst += SerializeSlot(dst, has_null ? count | kRowNullBitmapFlag : count);
  if (has_null) {
    const size_t bitmap_size = (values_.size() + 7) / 8;
    memset(dst, 0, bitmap_size);
    for (size_t i = 0; i < values_.size(); ++i) {
      if (values_[i].IsNull()) {
        dst[i / 8] = static_cast<char>(static_cast<unsigned char>(dst[i / 8]) |
                                       (1U << (i % 8)));
      }
    }
    dst += bitmap_size;
  }
  dst += SerializeSlot(dst, static_cast<slot_t>(refs.size()));
  for (const OutOfLineRef& ref : refs) {
    dst += SerializeSlot(dst, ref.column);
    std::memcpy(dst, ref.id.bytes.data(), OutOfLineValueId::kByteSize);
    dst += OutOfLineValueId::kByteSize;
    dst += SerializeU64(dst, ref.logical_length);
  }
  size_t ref_idx = 0;
  for (size_t i = 0; i < values_.size(); ++i) {
    if (ref_idx < refs.size() && refs[ref_idx].column == i) {
      ++ref_idx;
      continue;
    }
    if (!values_[i].IsNull()) {
      dst += values_[i].Serialize(dst);
    }
  }
  return static_cast<size_t>(dst - original_offset);
}

StatusOr<size_t> Row::TryDeserializeWithResolver(
    std::string_view src_view, const Schema& sc,
    const OutOfLineResolver* resolver) {
  const char* const base = src_view.data();
  if (src_view.size() < sizeof(slot_t)) {
    return StatusError(StatusCode::kCorrupt, "truncated row header");
  }
  if (!HasOutOfLineRefs(src_view)) {
    return TryDeserialize(base, sc);
  }
  slot_t count = 0;
  const char* bitmap = nullptr;
  std::vector<OutOfLineRef> refs;
  size_t offset = 0;
  RETURN_IF_FAIL(ParseExtendedRowHeaderBounded(
      base, src_view.size(), &sc, nullptr, &count, &bitmap, &refs, &offset));
  const bool has_null = (bitmap != nullptr);
  const Column* const columns = count != 0 ? &sc.GetColumn(0) : nullptr;
  if (values_.size() != count) {
    if (values_.size() < count) {
      values_.reserve(count);
    }
    values_.resize(count);
  }
  const char* src = base + offset;
  size_t ref_idx = 0;
  Status error = Status::kSuccess;
  for (slot_t i = 0; i < count; ++i) {
    if (has_null && (bitmap[i / 8] & static_cast<char>(1U << (i % 8))) != 0) {
      values_[i] = Value{};
      continue;
    }
    if (ref_idx < refs.size() && refs[ref_idx].column == i) {
      RETURN_IF_FAIL(ResolveOutOfLineValue(
          refs[ref_idx], columns[i].Type(), columns[i].GetCollation(),
          columns[i].IsVector(), resolver, &values_[i]));
      ++ref_idx;
      continue;
    }
    RETURN_IF_FAIL(TryPeekValueSerializedSize(base, src_view.size(),
                                              static_cast<size_t>(src - base),
                                              columns[i].Type())
                       .GetStatus());
    const size_t consumed =
        values_[i].DeserializeInto(src, columns[i].Type(), &error);
    if (error != Status::kSuccess) [[unlikely]] {
      return error;
    }
    src += consumed;
    if (columns[i].IsUnsigned() && values_[i].type == ValueType::kInt64) {
      values_[i].SetUnsigned();
    }
    if (columns[i].IsInterval() && !values_[i].IsNull()) {
      values_[i].SetInterval();
    }
    if (columns[i].GetCollation() != 0 &&
        values_[i].type == ValueType::kVarChar && !values_[i].IsNull()) {
      values_[i].SetCollation(columns[i].GetCollation());
    }
    if (columns[i].IsVector() && values_[i].type == ValueType::kBytes) {
      values_[i].SetVector();
    }
  }
  const auto total_consumed = static_cast<size_t>(src - base);
  if (total_consumed > src_view.size()) {
    return StatusError(StatusCode::kCorrupt, "out-of-line row image truncated");
  }
  return total_consumed;
}

StatusOr<size_t> Row::TryDeserializeProjectedWithResolver(
    std::string_view src_view, const Schema& sc,
    const std::vector<slot_t>& columns, const OutOfLineResolver* resolver) {
  const char* const base = src_view.data();
  if (src_view.size() < sizeof(slot_t)) {
    return StatusError(StatusCode::kCorrupt, "truncated row header");
  }
  if (!HasOutOfLineRefs(src_view)) {
    return TryDeserializeProjected(base, sc, columns);
  }
  const size_t kept_count = columns.size();
  for (size_t k = 0; k < kept_count; ++k) {
    if (columns[k] >= sc.ColumnCount()) {
      return StatusError(StatusCode::kInvalidArgument,
                         "row projection column is out of range");
    }
    if (k > 0 && columns[k] <= columns[k - 1]) {
      return StatusError(StatusCode::kInvalidArgument,
                         "row projection columns must be strictly ascending");
    }
  }
  slot_t count = 0;
  const char* bitmap = nullptr;
  std::vector<OutOfLineRef> refs;
  size_t offset = 0;
  RETURN_IF_FAIL(ParseExtendedRowHeaderBounded(
      base, src_view.size(), &sc, nullptr, &count, &bitmap, &refs, &offset));
  const bool has_null = (bitmap != nullptr);
  if (values_.size() != kept_count) {
    if (values_.size() < kept_count) {
      values_.reserve(kept_count);
    }
    values_.resize(kept_count);
  }
  const Column* const schema_cols = count != 0 ? &sc.GetColumn(0) : nullptr;
  const char* src = base + offset;
  size_t ref_idx = 0;
  size_t kept_idx = 0;
  Status error = Status::kSuccess;
  for (slot_t i = 0; i < count; ++i) {
    const bool keep = (kept_idx < kept_count && columns[kept_idx] == i);
    const bool is_null =
        has_null && (bitmap[i / 8] & static_cast<char>(1U << (i % 8))) != 0;
    if (is_null) {
      if (keep) {
        values_[kept_idx++] = Value{};
      }
      continue;
    }
    if (ref_idx < refs.size() && refs[ref_idx].column == i) {
      if (keep) {
        // Only resolve out-of-line payloads for projected columns!
        RETURN_IF_FAIL(ResolveOutOfLineValue(
            refs[ref_idx], schema_cols[i].Type(), schema_cols[i].GetCollation(),
            schema_cols[i].IsVector(), resolver, &values_[kept_idx++]));
      }
      ++ref_idx;
      continue;
    }
    RETURN_IF_FAIL(TryPeekValueSerializedSize(base, src_view.size(),
                                              static_cast<size_t>(src - base),
                                              schema_cols[i].Type())
                       .GetStatus());
    if (keep) {
      Value& dst = values_[kept_idx];
      const size_t consumed =
          dst.DeserializeInto(src, schema_cols[i].Type(), &error);
      if (error != Status::kSuccess) [[unlikely]] {
        return error;
      }
      src += consumed;
      if (schema_cols[i].IsUnsigned() && dst.type == ValueType::kInt64) {
        dst.SetUnsigned();
      }
      if (schema_cols[i].IsInterval() && !dst.IsNull()) {
        dst.SetInterval();
      }
      if (schema_cols[i].GetCollation() != 0 &&
          dst.type == ValueType::kVarChar && !dst.IsNull()) {
        dst.SetCollation(schema_cols[i].GetCollation());
      }
      if (schema_cols[i].IsVector() && dst.type == ValueType::kBytes) {
        dst.SetVector();
      }
      ++kept_idx;
    } else {
      const size_t skipped =
          Value::SkipSerializedInto(src, schema_cols[i].Type(), &error);
      if (error != Status::kSuccess) [[unlikely]] {
        return error;
      }
      src += skipped;
    }
  }
  return static_cast<size_t>(src - base);
}

StatusOr<size_t> Row::TryDeserializeSparseWithResolver(
    std::string_view src_view, const Schema& sc,
    const std::vector<slot_t>& columns, const OutOfLineResolver* resolver) {
  const char* const base = src_view.data();
  if (src_view.size() < sizeof(slot_t)) {
    return StatusError(StatusCode::kCorrupt, "truncated row header");
  }
  if (!HasOutOfLineRefs(src_view)) {
    return TryDeserializeSparse(base, sc, columns);
  }
  const size_t kept_count = columns.size();
  for (size_t k = 0; k < kept_count; ++k) {
    if (columns[k] >= sc.ColumnCount()) {
      return StatusError(StatusCode::kInvalidArgument,
                         "row projection column is out of range");
    }
    if (k > 0 && columns[k] <= columns[k - 1]) {
      return StatusError(StatusCode::kInvalidArgument,
                         "row projection columns must be strictly ascending");
    }
  }
  slot_t count = 0;
  const char* bitmap = nullptr;
  std::vector<OutOfLineRef> refs;
  size_t offset = 0;
  RETURN_IF_FAIL(ParseExtendedRowHeaderBounded(
      base, src_view.size(), &sc, nullptr, &count, &bitmap, &refs, &offset));
  const bool has_null = (bitmap != nullptr);
  values_.assign(count, Value{});
  const Column* const schema_cols = count != 0 ? &sc.GetColumn(0) : nullptr;
  const char* src = base + offset;
  size_t ref_idx = 0;
  size_t kept_idx = 0;
  Status error = Status::kSuccess;
  for (slot_t i = 0; i < count && kept_idx < kept_count; ++i) {
    const bool keep = (columns[kept_idx] == i);
    const bool is_null =
        has_null && (bitmap[i / 8] & static_cast<char>(1U << (i % 8))) != 0;
    if (is_null) {
      if (keep) {
        ++kept_idx;
      }
      continue;
    }
    if (ref_idx < refs.size() && refs[ref_idx].column == i) {
      if (keep) {
        RETURN_IF_FAIL(ResolveOutOfLineValue(
            refs[ref_idx], schema_cols[i].Type(), schema_cols[i].GetCollation(),
            schema_cols[i].IsVector(), resolver, &values_[i]));
        ++kept_idx;
      }
      ++ref_idx;
      continue;
    }
    RETURN_IF_FAIL(TryPeekValueSerializedSize(base, src_view.size(),
                                              static_cast<size_t>(src - base),
                                              schema_cols[i].Type())
                       .GetStatus());
    if (keep) {
      Value& dst = values_[i];
      const size_t consumed =
          dst.DeserializeInto(src, schema_cols[i].Type(), &error);
      if (error != Status::kSuccess) [[unlikely]] {
        return error;
      }
      src += consumed;
      if (schema_cols[i].IsUnsigned() && dst.type == ValueType::kInt64) {
        dst.SetUnsigned();
      }
      if (schema_cols[i].IsInterval() && !dst.IsNull()) {
        dst.SetInterval();
      }
      if (schema_cols[i].GetCollation() != 0 &&
          dst.type == ValueType::kVarChar && !dst.IsNull()) {
        dst.SetCollation(schema_cols[i].GetCollation());
      }
      if (schema_cols[i].IsVector() && dst.type == ValueType::kBytes) {
        dst.SetVector();
      }
      ++kept_idx;
    } else {
      const size_t skipped =
          Value::SkipSerializedInto(src, schema_cols[i].Type(), &error);
      if (error != Status::kSuccess) [[unlikely]] {
        return error;
      }
      src += skipped;
    }
  }
  return static_cast<size_t>(src - base);
}

StatusOr<size_t> Row::TryDeserializePlannedWithResolver(
    std::string_view src_view, const RowDecodePlan& plan,
    const OutOfLineResolver* resolver) {
  const char* const base = src_view.data();
  if (src_view.size() < sizeof(slot_t)) {
    return StatusError(StatusCode::kCorrupt, "truncated row header");
  }
  if (!HasOutOfLineRefs(src_view)) {
    return TryDeserializePlanned(base, plan);
  }
  if (plan.stored_types.size() < plan.stored_count ||
      plan.stored_slot.size() < plan.stored_count) {
    return StatusError(
        StatusCode::kInvalidArgument,
        "row decode plan stored vectors shorter than stored_count");
  }
  if ((plan.has_unsigned && plan.slot_unsigned.size() < plan.kept_count) ||
      (plan.has_interval && plan.slot_interval.size() < plan.kept_count) ||
      (plan.has_collation && plan.slot_collation.size() < plan.kept_count)) {
    return StatusError(StatusCode::kInvalidArgument,
                       "row decode plan tag vector shorter than kept_count");
  }
  for (slot_t i = 0; i < plan.stored_count; ++i) {
    const size_t slot = plan.stored_slot[i];
    if (slot != RowDecodePlan::kNoSlot && slot >= plan.kept_count) {
      return StatusError(StatusCode::kInvalidArgument,
                         "row decode plan slot index out of range");
    }
  }
  slot_t count = 0;
  const char* bitmap = nullptr;
  std::vector<OutOfLineRef> refs;
  size_t offset = 0;
  RETURN_IF_FAIL(ParseExtendedRowHeaderBounded(
      base, src_view.size(), nullptr, &plan, &count, &bitmap, &refs, &offset));
  const bool has_null = (bitmap != nullptr);
  if (values_.size() != plan.kept_count) {
    if (values_.size() < plan.kept_count) {
      values_.reserve(plan.kept_count);
    }
    values_.resize(plan.kept_count);
  }
  const char* src = base + offset;
  size_t ref_idx = 0;
  Status error = Status::kSuccess;
  for (slot_t i = 0; i < count; ++i) {
    const size_t dst_slot = plan.stored_slot[i];
    const bool keep = (dst_slot != RowDecodePlan::kNoSlot);
    const bool is_null =
        has_null && (bitmap[i / 8] & static_cast<char>(1U << (i % 8))) != 0;
    if (is_null) {
      if (keep) {
        values_[dst_slot] = Value{};
      }
      continue;
    }
    if (ref_idx < refs.size() && refs[ref_idx].column == i) {
      if (keep) {
        const uint8_t coll =
            plan.has_collation ? plan.slot_collation[dst_slot] : 0;
        const bool is_vec = plan.has_vector &&
                            dst_slot < plan.slot_vector.size() &&
                            plan.slot_vector[dst_slot] != 0;
        RETURN_IF_FAIL(ResolveOutOfLineValue(refs[ref_idx],
                                             plan.stored_types[i], coll, is_vec,
                                             resolver, &values_[dst_slot]));
      }
      ++ref_idx;
      continue;
    }
    RETURN_IF_FAIL(TryPeekValueSerializedSize(base, src_view.size(),
                                              static_cast<size_t>(src - base),
                                              plan.stored_types[i])
                       .GetStatus());
    if (keep) {
      Value& dst = values_[dst_slot];
      const size_t consumed =
          dst.DeserializeInto(src, plan.stored_types[i], &error);
      if (error != Status::kSuccess) [[unlikely]] {
        return error;
      }
      src += consumed;
      if (plan.has_unsigned && plan.slot_unsigned[dst_slot] != 0 &&
          dst.type == ValueType::kInt64) {
        dst.SetUnsigned();
      }
      if (plan.has_interval && plan.slot_interval[dst_slot] != 0 &&
          !dst.IsNull()) {
        dst.SetInterval();
      }
      if (plan.has_collation && plan.slot_collation[dst_slot] != 0 &&
          dst.type == ValueType::kVarChar && !dst.IsNull()) {
        dst.SetCollation(plan.slot_collation[dst_slot]);
      }
      if (plan.has_vector && dst_slot < plan.slot_vector.size() &&
          plan.slot_vector[dst_slot] != 0 && dst.type == ValueType::kBytes) {
        dst.SetVector();
      }
    } else {
      const size_t skipped =
          Value::SkipSerializedInto(src, plan.stored_types[i], &error);
      if (error != Status::kSuccess) [[unlikely]] {
        return error;
      }
      src += skipped;
    }
  }
  return static_cast<size_t>(src - base);
}

StatusOr<size_t> Row::TryDeserialize(const char* src, const Schema& sc) {
  const char* const original_offset = src;
  constexpr slot_t kNullBitmapFlag = slot_t{1} << 15;
  slot_t encoded_count = 0;
  src += DeserializeSlot(src, &encoded_count);
  if (encoded_count == kRowExtHeaderSentinel) {
    return StatusError(
        StatusCode::kInvalidArgument,
        "out-of-line row image requires an OutOfLineResolver to materialize");
  }
  const bool has_null = (encoded_count & kNullBitmapFlag) != 0;
  const auto count = static_cast<slot_t>(encoded_count & ~kNullBitmapFlag);
  // The stored image always carries every schema column; a forged count
  // would otherwise drive sc.GetColumn(i) out of bounds below.
  if (count != sc.ColumnCount()) {
    return StatusError(StatusCode::kCorrupt, "row image column count mismatch");
  }
  const char* bitmap = nullptr;
  if (has_null) {
    bitmap = src;
    src += (count + 7) / 8;
  }
  const Column* const columns = count != 0 ? &sc.GetColumn(0) : nullptr;
  Status error = Status::kSuccess;
  // Reuse surviving Value slots (see TryDeserializeProjected): a repeated
  // decode into the same Row keeps owned_data capacity alive across rows.
  if (values_.size() != count) {
    if (values_.size() < count) {
      values_.reserve(count);
    }
    values_.resize(count);
  }
  if (has_null) {
    for (slot_t i = 0; i < count; ++i) {
      if ((bitmap[i / 8] & static_cast<char>(1U << (i % 8))) != 0) {
        values_[i] = Value{};  // SQL NULL; resets visible value, keeps
                               // owned_data capacity.
        continue;
      }
      const size_t consumed =
          values_[i].DeserializeInto(src, columns[i].Type(), &error);
      if (error != Status::kSuccess) [[unlikely]] {
        return error;
      }
      src += consumed;
      if (columns[i].IsUnsigned() && values_[i].type == ValueType::kInt64) {
        values_[i].SetUnsigned();
      }
      if (columns[i].IsInterval() && !values_[i].IsNull()) {
        values_[i].SetInterval();
      }
      if (columns[i].GetCollation() != 0 &&
          values_[i].type == ValueType::kVarChar && !values_[i].IsNull()) {
        values_[i].SetCollation(columns[i].GetCollation());
      }
      if (columns[i].IsVector() && values_[i].type == ValueType::kBytes) {
        values_[i].SetVector();
      }
    }
  } else {
    for (slot_t i = 0; i < count; ++i) {
      const size_t consumed =
          values_[i].DeserializeInto(src, columns[i].Type(), &error);
      if (error != Status::kSuccess) [[unlikely]] {
        return error;
      }
      src += consumed;
      if (columns[i].IsUnsigned() && values_[i].type == ValueType::kInt64) {
        values_[i].SetUnsigned();
      }
      if (columns[i].IsInterval() && !values_[i].IsNull()) {
        values_[i].SetInterval();
      }
      if (columns[i].GetCollation() != 0 &&
          values_[i].type == ValueType::kVarChar && !values_[i].IsNull()) {
        values_[i].SetCollation(columns[i].GetCollation());
      }
      if (columns[i].IsVector() && values_[i].type == ValueType::kBytes) {
        values_[i].SetVector();
      }
    }
  }
  return static_cast<size_t>(src - original_offset);
}

StatusOr<size_t> Row::TryDeserializeProjected(
    const char* src, const Schema& sc, const std::vector<slot_t>& columns) {
  const size_t kept_count = columns.size();
  // Slot reuse requires strictly ascending, in-range storage columns.
  for (size_t k = 0; k < kept_count; ++k) {
    if (columns[k] >= sc.ColumnCount()) {
      return StatusError(StatusCode::kInvalidArgument,
                         "row projection column is out of range");
    }
    if (k != 0 && columns[k - 1] >= columns[k]) {
      return StatusError(StatusCode::kInvalidArgument,
                         "row projection must be strictly ascending");
    }
  }
  const char* const original_offset = src;
  constexpr slot_t kNullBitmapFlag = slot_t{1} << 15;
  slot_t encoded_count = 0;
  src += DeserializeSlot(src, &encoded_count);
  if (encoded_count == kRowExtHeaderSentinel) {
    return StatusError(
        StatusCode::kInvalidArgument,
        "out-of-line row image requires an OutOfLineResolver to materialize");
  }
  const bool has_null = (encoded_count & kNullBitmapFlag) != 0;
  const auto count = static_cast<slot_t>(encoded_count & ~kNullBitmapFlag);
  // Projected reads still walk the full stored image to skip unkept columns,
  // so the count must match the full schema here as well.
  if (count != sc.ColumnCount()) {
    return StatusError(StatusCode::kCorrupt, "row image column count mismatch");
  }
  const char* bitmap = nullptr;
  if (has_null) {
    bitmap = src;
    src += (count + 7) / 8;
  }

  const Column* const schema_columns = count != 0 ? &sc.GetColumn(0) : nullptr;
  const slot_t* const kept = kept_count != 0 ? columns.data() : nullptr;
  Status error = Status::kSuccess;
  // Reuse surviving Value slots instead of clear()+emplace_back(): the scan
  // iterator decodes row after row into the same Row, and a surviving slot
  // keeps its owned_data capacity, so VARCHAR decode stops paying one
  // malloc/free pair per variable column per row. Slot -> column mapping is
  // fixed per projection, so a reused slot only ever sees one column's type
  // and its collation flag stays consistent.
  if (values_.size() != kept_count) {
    if (values_.size() < kept_count) {
      values_.reserve(kept_count);
    }
    values_.resize(kept_count);
  }
  size_t projection = 0;
  size_t i = 0;
  // Two loops (bitmap / no-bitmap) keep the common no-NULL row free of the
  // per-column bitmap branch; `keep` is checked first since projections are
  // usually a small subset walked in order.
  for (; has_null && i < count; ++i) {
    const bool keep = projection < kept_count && kept[projection] == i;
    if ((bitmap[i / 8] & static_cast<char>(1U << (i % 8))) != 0) {
      if (keep) {
        // NULL slot; resets visible value while retaining any prior owned_data
        // payload/capacity, so a later non-NULL row refills without allocating.
        values_[projection] = Value{};
        ++projection;
      }
      continue;
    }
    const ValueType type = schema_columns[i].Type();
    if (keep) {
      Value& value = values_[projection];
      if (const size_t fixed = FixedSerializedSize(type); fixed != 0)
          [[likely]] {
        uint64_t bits = 0;
        src += DeserializeU64(src, &bits);
        if (type == ValueType::kDouble) {
          value.value.double_value = std::bit_cast<double>(bits);
        } else {
          const auto int_val = static_cast<int64_t>(bits);
          if (type == ValueType::kDate &&
              (int_val < kDateMinDays || int_val > kDateMaxDays)) [[unlikely]] {
            return StatusError(StatusCode::kCorrupt,
                               "corrupt date: day count out of range");
          }
          value.value.int_value = int_val;
        }
        value.type = type;
        value.SetCollation(0);
        src += fixed - sizeof(int64_t);
      } else {
        const size_t consumed = value.DeserializeInto(src, type, &error);
        if (error != Status::kSuccess) [[unlikely]] {
          return error;
        }
        src += consumed;
      }
      if (schema_columns[i].IsUnsigned() && value.type == ValueType::kInt64) {
        value.SetUnsigned();
      }
      if (schema_columns[i].IsInterval() && !value.IsNull()) {
        value.SetInterval();
      }
      if (schema_columns[i].GetCollation() != 0 &&
          value.type == ValueType::kVarChar && !value.IsNull()) {
        value.SetCollation(schema_columns[i].GetCollation());
      }
      if (schema_columns[i].IsVector() && value.type == ValueType::kBytes) {
        value.SetVector();
      }
      ++projection;
    } else {
      if (const size_t fixed = FixedSerializedSize(type); fixed != 0)
          [[likely]] {
        src += fixed;
      } else {
        const size_t skipped = Value::SkipSerializedInto(src, type, &error);
        if (error != Status::kSuccess) [[unlikely]] {
          return error;
        }
        src += skipped;
      }
    }
  }
  for (; i < count; ++i) {
    const bool keep = projection < kept_count && kept[projection] == i;
    const ValueType type = schema_columns[i].Type();
    if (keep) {
      Value& value = values_[projection];
      if (const size_t fixed = FixedSerializedSize(type); fixed != 0)
          [[likely]] {
        uint64_t bits = 0;
        src += DeserializeU64(src, &bits);
        if (type == ValueType::kDouble) {
          value.value.double_value = std::bit_cast<double>(bits);
        } else {
          const auto int_val = static_cast<int64_t>(bits);
          if (type == ValueType::kDate &&
              (int_val < kDateMinDays || int_val > kDateMaxDays)) [[unlikely]] {
            return StatusError(StatusCode::kCorrupt,
                               "corrupt date: day count out of range");
          }
          value.value.int_value = int_val;
        }
        value.type = type;
        value.SetCollation(0);
        src += fixed - sizeof(int64_t);
      } else {
        const size_t consumed = value.DeserializeInto(src, type, &error);
        if (error != Status::kSuccess) [[unlikely]] {
          return error;
        }
        src += consumed;
      }
      if (schema_columns[i].IsUnsigned() && value.type == ValueType::kInt64) {
        value.SetUnsigned();
      }
      if (schema_columns[i].IsInterval() && !value.IsNull()) {
        value.SetInterval();
      }
      if (schema_columns[i].GetCollation() != 0 &&
          value.type == ValueType::kVarChar && !value.IsNull()) {
        value.SetCollation(schema_columns[i].GetCollation());
      }
      if (schema_columns[i].IsVector() && value.type == ValueType::kBytes) {
        value.SetVector();
      }
      ++projection;
    } else {
      if (const size_t fixed = FixedSerializedSize(type); fixed != 0)
          [[likely]] {
        src += fixed;
      } else {
        const size_t skipped = Value::SkipSerializedInto(src, type, &error);
        if (error != Status::kSuccess) [[unlikely]] {
          return error;
        }
        src += skipped;
      }
    }
  }
  return static_cast<size_t>(src - original_offset);
}

StatusOr<size_t> Row::TryDeserializeSparse(const char* src, const Schema& sc,
                                           const std::vector<slot_t>& columns) {
  const size_t kept_count = columns.size();
  for (size_t k = 0; k < kept_count; ++k) {
    if (columns[k] >= sc.ColumnCount()) {
      return StatusError(StatusCode::kInvalidArgument,
                         "row sparse projection column is out of range");
    }
    if (k != 0 && columns[k - 1] >= columns[k]) {
      return StatusError(StatusCode::kInvalidArgument,
                         "row sparse projection must be strictly ascending");
    }
  }
  const char* const original_offset = src;
  constexpr slot_t kNullBitmapFlag = slot_t{1} << 15;
  slot_t encoded_count = 0;
  src += DeserializeSlot(src, &encoded_count);
  if (encoded_count == kRowExtHeaderSentinel) {
    return StatusError(
        StatusCode::kInvalidArgument,
        "out-of-line row image requires an OutOfLineResolver to materialize");
  }
  const bool has_null = (encoded_count & kNullBitmapFlag) != 0;
  const auto count = static_cast<slot_t>(encoded_count & ~kNullBitmapFlag);
  if (count != sc.ColumnCount()) {
    return StatusError(StatusCode::kCorrupt, "row image column count mismatch");
  }
  const char* bitmap = nullptr;
  if (has_null) {
    bitmap = src;
    src += (count + 7) / 8;
  }
  const size_t prev_size = values_.size();
  if (prev_size != count) {
    if (prev_size < count) {
      values_.reserve(count);
    }
    values_.resize(count);
  }
  const size_t clear_limit = std::min<size_t>(prev_size, count);
  if (kept_count == 0) {
    for (size_t j = 0; j < clear_limit; ++j) {
      if (!values_[j].IsNull()) {
        values_[j] = Value{};
      }
    }
    return static_cast<size_t>(src - original_offset);
  }
  const Column* const schema_columns = &sc.GetColumn(0);
  const slot_t* const kept = columns.data();
  const size_t stop_after = static_cast<size_t>(kept[kept_count - 1]) + 1;
  Status error = Status::kSuccess;
  size_t projection = 0;
  size_t i = 0;
  for (; has_null && i < stop_after; ++i) {
    const bool keep = projection < kept_count && kept[projection] == i;
    if ((bitmap[i / 8] & static_cast<char>(1U << (i % 8))) != 0) {
      if (!values_[i].IsNull()) {
        values_[i] = Value{};
      }
      if (keep) {
        ++projection;
      }
      continue;
    }
    const ValueType type = schema_columns[i].Type();
    if (keep) {
      Value& value = values_[i];
      if (const size_t fixed = FixedSerializedSize(type); fixed != 0)
          [[likely]] {
        uint64_t bits = 0;
        src += DeserializeU64(src, &bits);
        const auto int_val = static_cast<int64_t>(bits);
        if (type == ValueType::kDate &&
            (int_val < kDateMinDays || int_val > kDateMaxDays)) [[unlikely]] {
          return StatusError(StatusCode::kCorrupt,
                             "corrupt date: day count out of range");
        }
        value.value.int_value = int_val;
        value.type = type;
        value.SetCollation(0);
        src += fixed - sizeof(int64_t);
      } else {
        const size_t consumed = value.DeserializeInto(src, type, &error);
        if (error != Status::kSuccess) [[unlikely]] {
          return error;
        }
        src += consumed;
      }
      if (schema_columns[i].IsUnsigned() && value.type == ValueType::kInt64) {
        value.SetUnsigned();
      }
      if (schema_columns[i].IsInterval() && !value.IsNull()) {
        value.SetInterval();
      }
      if (schema_columns[i].GetCollation() != 0 &&
          value.type == ValueType::kVarChar && !value.IsNull()) {
        value.SetCollation(schema_columns[i].GetCollation());
      }
      if (schema_columns[i].IsVector() && value.type == ValueType::kBytes) {
        value.SetVector();
      }
      ++projection;
    } else {
      if (!values_[i].IsNull()) {
        values_[i] = Value{};
      }
      if (const size_t fixed = FixedSerializedSize(type); fixed != 0)
          [[likely]] {
        src += fixed;
      } else {
        const size_t skipped = Value::SkipSerializedInto(src, type, &error);
        if (error != Status::kSuccess) [[unlikely]] {
          return error;
        }
        src += skipped;
      }
    }
  }
  for (; i < stop_after; ++i) {
    const bool keep = projection < kept_count && kept[projection] == i;
    const ValueType type = schema_columns[i].Type();
    if (keep) {
      Value& value = values_[i];
      if (const size_t fixed = FixedSerializedSize(type); fixed != 0)
          [[likely]] {
        uint64_t bits = 0;
        src += DeserializeU64(src, &bits);
        const auto int_val = static_cast<int64_t>(bits);
        if (type == ValueType::kDate &&
            (int_val < kDateMinDays || int_val > kDateMaxDays)) [[unlikely]] {
          return StatusError(StatusCode::kCorrupt,
                             "corrupt date: day count out of range");
        }
        value.value.int_value = int_val;
        value.type = type;
        value.SetCollation(0);
        src += fixed - sizeof(int64_t);
      } else {
        const size_t consumed = value.DeserializeInto(src, type, &error);
        if (error != Status::kSuccess) [[unlikely]] {
          return error;
        }
        src += consumed;
      }
      if (schema_columns[i].IsUnsigned() && value.type == ValueType::kInt64) {
        value.SetUnsigned();
      }
      if (schema_columns[i].IsInterval() && !value.IsNull()) {
        value.SetInterval();
      }
      if (schema_columns[i].GetCollation() != 0 &&
          value.type == ValueType::kVarChar && !value.IsNull()) {
        value.SetCollation(schema_columns[i].GetCollation());
      }
      if (schema_columns[i].IsVector() && value.type == ValueType::kBytes) {
        value.SetVector();
      }
      ++projection;
    } else {
      if (!values_[i].IsNull()) {
        values_[i] = Value{};
      }
      if (const size_t fixed = FixedSerializedSize(type); fixed != 0)
          [[likely]] {
        src += fixed;
      } else {
        const size_t skipped = Value::SkipSerializedInto(src, type, &error);
        if (error != Status::kSuccess) [[unlikely]] {
          return error;
        }
        src += skipped;
      }
    }
  }
  for (size_t j = stop_after; j < clear_limit; ++j) {
    if (!values_[j].IsNull()) {
      values_[j] = Value{};
    }
  }
  return static_cast<size_t>(src - original_offset);
}

StatusOr<size_t> Row::TryDeserializePlanned(const char* src,
                                            const RowDecodePlan& plan) {
  if (plan.stored_types.size() < plan.stored_count ||
      plan.stored_slot.size() < plan.stored_count) {
    return StatusError(
        StatusCode::kInvalidArgument,
        "row decode plan stored vectors shorter than stored_count");
  }
  if ((plan.has_unsigned && plan.slot_unsigned.size() < plan.kept_count) ||
      (plan.has_interval && plan.slot_interval.size() < plan.kept_count) ||
      (plan.has_collation && plan.slot_collation.size() < plan.kept_count)) {
    return StatusError(StatusCode::kInvalidArgument,
                       "row decode plan tag vector shorter than kept_count");
  }
  for (slot_t i = 0; i < plan.stored_count; ++i) {
    const size_t slot = plan.stored_slot[i];
    if (slot != RowDecodePlan::kNoSlot && slot >= plan.kept_count) {
      return StatusError(StatusCode::kInvalidArgument,
                         "row decode plan slot index out of range");
    }
  }
  const char* const original_offset = src;
  constexpr slot_t kNullBitmapFlag = slot_t{1} << 15;
  slot_t encoded_count = 0;
  src += DeserializeSlot(src, &encoded_count);
  if (encoded_count == kRowExtHeaderSentinel) {
    return StatusError(
        StatusCode::kInvalidArgument,
        "out-of-line row image requires an OutOfLineResolver to materialize");
  }
  const bool has_null = (encoded_count & kNullBitmapFlag) != 0;
  const auto count = static_cast<slot_t>(encoded_count & ~kNullBitmapFlag);
  // Same image contract as TryDeserializeProjected: projected reads still
  // walk the full stored image, so the count must match the whole schema.
  if (count != plan.stored_count) {
    return StatusError(StatusCode::kCorrupt, "row image column count mismatch");
  }
  const char* bitmap = nullptr;
  if (has_null) {
    bitmap = src;
    src += (count + 7) / 8;
  }
  const size_t kept_count = plan.kept_count;
  // Slot-reuse decode (see TryDeserializeProjected): a surviving slot keeps
  // its owned_data capacity across rows.
  if (values_.size() != kept_count) {
    if (values_.size() < kept_count) {
      values_.reserve(kept_count);
    }
    values_.resize(kept_count);
  }
  const ValueType* const types = plan.stored_types.data();
  const size_t* const slots = plan.stored_slot.data();
  Status error = Status::kSuccess;
  // Every stored column fixed-width and no unsigned tag: the per-cell
  // dispatch (FixedSerializedSize switch, Status-plumbed skip calls,
  // unsigned check) collapses to a constant 8-byte stride.  A row without a
  // null bitmap has every cell present, so the kept slots also sit at
  // constant payload offsets (independent loads instead of a cursor chain).
  if (plan.all_fixed && !plan.has_unsigned) {
    Value* const out = values_.data();
    if (!has_null) [[likely]] {
      if (kept_count == plan.stored_count) {
        slot_t i = 0;
#ifdef TINYLAMB_ROW_BSWAP_X86
        if (count >= 4 && HasAvx2RowBswap()) {
          i = DecodeFixedNoNullAvx2(src, count, types, out);
          src += static_cast<size_t>(i) * sizeof(uint64_t);
        }
#endif
        for (; i < count; ++i) {
          uint64_t bits = 0;
          std::memcpy(&bits, src, sizeof(bits));
          src += sizeof(bits);
          if (!AssignFixed(out[i], types[i], TINYLAMB_BSWAP64(bits)))
              [[unlikely]] {
            return StatusError(StatusCode::kCorrupt,
                               "corrupt date: day count out of range");
          }
        }
      } else {
        const char* const payload = src;
        for (slot_t i = 0; i < count; ++i) {
          const size_t slot = slots[i];
          if (slot == RowDecodePlan::kNoSlot) [[likely]] {
            continue;
          }
          uint64_t bits = 0;
          std::memcpy(&bits, payload + (i * sizeof(bits)), sizeof(bits));
          if (!AssignFixed(out[slot], types[i], TINYLAMB_BSWAP64(bits)))
              [[unlikely]] {
            return StatusError(StatusCode::kCorrupt,
                               "corrupt date: day count out of range");
          }
        }
        src = payload + (static_cast<size_t>(count) * sizeof(uint64_t));
      }
      return static_cast<size_t>(src - original_offset);
    }
    // Rows carrying a bitmap: a NULL column contributes no payload, so the
    // cursor walk stays, but the FixedSerializedSize/skip dispatch still
    // collapses to the fixed stride.
    for (slot_t i = 0; i < count; ++i) {
      const size_t slot = slots[i];
      if ((bitmap[i >> 3] & static_cast<char>(1U << (i & 7))) != 0) {
        if (slot != RowDecodePlan::kNoSlot) {
          out[slot] = Value{};  // clears payload, keeps owned_data capacity
        }
        continue;
      }
      uint64_t bits = 0;
      std::memcpy(&bits, src, sizeof(bits));
      src += sizeof(bits);
      if (slot != RowDecodePlan::kNoSlot) {
        if (!AssignFixed(out[slot], types[i], TINYLAMB_BSWAP64(bits)))
            [[unlikely]] {
          return StatusError(StatusCode::kCorrupt,
                             "corrupt date: day count out of range");
        }
      }
    }
    return static_cast<size_t>(src - original_offset);
  }
  size_t i = 0;
  for (; has_null && i < count; ++i) {
    const size_t slot = slots[i];
    if ((bitmap[i / 8] & static_cast<char>(1U << (i % 8))) != 0) {
      if (slot != RowDecodePlan::kNoSlot) {
        values_[slot] = Value{};  // clears payload, keeps owned_data capacity
      }
      continue;
    }
    if (slot == RowDecodePlan::kNoSlot) {
      if (const size_t fixed = FixedSerializedSize(types[i]); fixed != 0)
          [[likely]] {
        src += fixed;
      } else if (types[i] == ValueType::kVarChar ||
                 types[i] == ValueType::kBytes) [[likely]] {
        // VARCHAR dominates the variable-width skip set; inline the
        // length-prefix walk instead of the Status-plumbed call.
        bin_size_t len = 0;
        std::memcpy(&len, src, sizeof(len));
        src += sizeof(len) + TINYLAMB_BSWAP16(len);
      } else {
        const size_t skipped = Value::SkipSerializedInto(src, types[i], &error);
        if (error != Status::kSuccess) [[unlikely]] {
          return error;
        }
        src += skipped;
      }
      continue;
    }
    Value& value = values_[slot];
    if (const size_t fixed = FixedSerializedSize(types[i]); fixed != 0)
        [[likely]] {
      uint64_t bits = 0;
      src += DeserializeU64(src, &bits);
      const auto int_val = static_cast<int64_t>(bits);
      if (types[i] == ValueType::kDate &&
          (int_val < kDateMinDays || int_val > kDateMaxDays)) [[unlikely]] {
        return StatusError(StatusCode::kCorrupt,
                           "corrupt date: day count out of range");
      }
      value.value.int_value = int_val;
      value.type = types[i];
      value.SetCollation(0);
      src += fixed - sizeof(int64_t);
    } else {
      const size_t consumed = value.DeserializeInto(src, types[i], &error);
      if (error != Status::kSuccess) [[unlikely]] {
        return error;
      }
      src += consumed;
    }
    if (plan.has_unsigned && plan.slot_unsigned[slot] != 0 &&
        value.type == ValueType::kInt64) {
      value.SetUnsigned();
    }
    if (plan.has_interval && plan.slot_interval[slot] != 0 && !value.IsNull()) {
      value.SetInterval();
    }
    if (plan.has_collation && plan.slot_collation[slot] != 0 &&
        value.type == ValueType::kVarChar && !value.IsNull()) {
      value.SetCollation(plan.slot_collation[slot]);
    }
    if (plan.has_vector && slot < plan.slot_vector.size() &&
        plan.slot_vector[slot] != 0 && value.type == ValueType::kBytes) {
      value.SetVector();
    }
  }
  for (; i < count; ++i) {
    const size_t slot = slots[i];
    if (slot == RowDecodePlan::kNoSlot) {
      if (const size_t fixed = FixedSerializedSize(types[i]); fixed != 0)
          [[likely]] {
        src += fixed;
      } else if (types[i] == ValueType::kVarChar ||
                 types[i] == ValueType::kBytes) [[likely]] {
        // VARCHAR dominates the variable-width skip set; inline the
        // length-prefix walk instead of the Status-plumbed call.
        bin_size_t len = 0;
        std::memcpy(&len, src, sizeof(len));
        src += sizeof(len) + TINYLAMB_BSWAP16(len);
      } else {
        const size_t skipped = Value::SkipSerializedInto(src, types[i], &error);
        if (error != Status::kSuccess) [[unlikely]] {
          return error;
        }
        src += skipped;
      }
      continue;
    }
    Value& value = values_[slot];
    if (const size_t fixed = FixedSerializedSize(types[i]); fixed != 0)
        [[likely]] {
      uint64_t bits = 0;
      src += DeserializeU64(src, &bits);
      const auto int_val = static_cast<int64_t>(bits);
      if (types[i] == ValueType::kDate &&
          (int_val < kDateMinDays || int_val > kDateMaxDays)) [[unlikely]] {
        return StatusError(StatusCode::kCorrupt,
                           "corrupt date: day count out of range");
      }
      value.value.int_value = int_val;
      value.type = types[i];
      value.SetCollation(0);
      src += fixed - sizeof(int64_t);
    } else {
      const size_t consumed = value.DeserializeInto(src, types[i], &error);
      if (error != Status::kSuccess) [[unlikely]] {
        return error;
      }
      src += consumed;
    }
    if (plan.has_unsigned && plan.slot_unsigned[slot] != 0 &&
        value.type == ValueType::kInt64) {
      value.SetUnsigned();
    }
    if (plan.has_interval && plan.slot_interval[slot] != 0 && !value.IsNull()) {
      value.SetInterval();
    }
    if (plan.has_collation && plan.slot_collation[slot] != 0 &&
        value.type == ValueType::kVarChar && !value.IsNull()) {
      value.SetCollation(plan.slot_collation[slot]);
    }
    if (plan.has_vector && slot < plan.slot_vector.size() &&
        plan.slot_vector[slot] != 0 && value.type == ValueType::kBytes) {
      value.SetVector();
    }
  }
  return static_cast<size_t>(src - original_offset);
}

StatusOr<std::optional<int64_t>> Row::TryPeekInteger(const char* src,
                                                     const Schema& sc,
                                                     slot_t column) {
  slot_t encoded_count = 0;
  src += DeserializeSlot(src, &encoded_count);
  bool has_null = false;
  slot_t count = 0;
  const char* bitmap = nullptr;
  std::vector<slot_t> ool_cols;
  if (encoded_count == kRowExtHeaderSentinel) {
    const auto ext_ver = static_cast<uint8_t>(*src++);
    if (ext_ver != kRowOutOfLineFormatVersion) {
      return Status::kCorrupt;
    }
    src += DeserializeSlot(src, &encoded_count);
    has_null = (encoded_count & kRowNullBitmapFlag) != 0;
    count = static_cast<slot_t>(encoded_count & kRowColumnCountMask);
    if (count != sc.ColumnCount()) {
      return Status::kCorrupt;
    }
    if (column >= count) {
      return Status::kInvalidArgument;
    }
    if (has_null) {
      bitmap = src;
      src += (count + 7) / 8;
    }
    slot_t ref_count = 0;
    src += DeserializeSlot(src, &ref_count);
    if (ref_count == 0 || ref_count > count) {
      return Status::kCorrupt;
    }
    ool_cols.reserve(ref_count);
    bool has_prev = false;
    slot_t prev_col = 0;
    for (slot_t r = 0; r < ref_count; ++r) {
      OutOfLineRef ref;
      size_t off = DeserializeSlot(src, &ref.column);
      std::memcpy(ref.id.bytes.data(), src + off, OutOfLineValueId::kByteSize);
      off += OutOfLineValueId::kByteSize;
      DeserializeU64(src + off, &ref.logical_length);
      if (ref.column >= count) {
        return Status::kCorrupt;
      }
      if (has_prev && ref.column <= prev_col) {
        return Status::kCorrupt;
      }
      if (has_null && (bitmap[ref.column / 8] &
                       static_cast<char>(1U << (ref.column % 8))) != 0) {
        return Status::kCorrupt;
      }
      if (ref.id.IsZero() || ref.logical_length == 0) {
        return Status::kCorrupt;
      }
      const Column& col = sc.GetColumn(ref.column);
      if (!IsOutOfLineEligible(col.Type(), col.IsInterval())) {
        return Status::kCorrupt;
      }
      has_prev = true;
      prev_col = ref.column;
      ool_cols.push_back(ref.column);
      src += OutOfLineRef::kWireBytes;
    }
  } else {
    has_null = (encoded_count & kRowNullBitmapFlag) != 0;
    count = static_cast<slot_t>(encoded_count & kRowColumnCountMask);
    if (count != sc.ColumnCount()) {
      return Status::kCorrupt;
    }
    if (column >= count) {
      return Status::kInvalidArgument;
    }
    if (has_null) {
      bitmap = src;
      src += (count + 7) / 8;
    }
  }
  size_t ool_idx = 0;
  for (slot_t i = 0; i < count; ++i) {
    const bool is_null =
        has_null && (bitmap[i / 8] & static_cast<char>(1U << (i % 8))) != 0;
    const bool is_ool = ool_idx < ool_cols.size() && ool_cols[ool_idx] == i;
    if (is_ool) {
      ++ool_idx;
      if (i == column) {
        return std::nullopt;
      }
      continue;
    }
    if (i == column) {
      if (is_null) {
        return std::nullopt;
      }
      const ValueType type = sc.GetColumn(i).Type();
      if (type != ValueType::kInt64 && type != ValueType::kDate) {
        return std::nullopt;
      }
      // INT64/DATE images are fixed-width big-endian; a direct load answers
      // the peek without constructing a Value (row decode ran this per row).
      int64_t key = 0;
      DeserializeInteger(src, &key);
      if (type == ValueType::kDate &&
          (key < kDateMinDays || key > kDateMaxDays)) {
        return StatusError(StatusCode::kCorrupt,
                           "corrupt date: day count out of range");
      }
      // UINT64 images are stored as raw int64 bits. Peeking returns those raw
      // bits as int64 so the value compares equal to the original Value's
      // int_value (RuntimeFilter matches the bit pattern); a 2^63+ value
      // therefore wraps to a negative int64 here. No caller reads this as a
      // magnitude, and DATE is a signed day-count domain.
      return key;
    }
    if (is_null) {
      continue;
    }
    if (const size_t fixed = FixedSerializedSize(sc.GetColumn(i).Type());
        fixed != 0) [[likely]] {
      src += fixed;
      continue;
    }
    Status skip_error = Status::kSuccess;
    const size_t skipped =
        Value::SkipSerializedInto(src, sc.GetColumn(i).Type(), &skip_error);
    if (skip_error != Status::kSuccess) [[unlikely]] {
      return skip_error;
    }
    src += skipped;
  }
  return std::nullopt;
}

size_t Row::Size() const {
  const bool has_null = std::ranges::any_of(
      values_, [](const Value& value) { return value.IsNull(); });
  size_t ret = sizeof(uint16_t);
  if (has_null) {
    ret += (values_.size() + 7) / 8;
  }
  for (const auto& v : values_) {
    if (!v.IsNull()) {
      ret += v.Size();
    }
  }
  return ret;
}

std::string Row::ToString() const {
  std::ostringstream output;
  output << *this;
  return output.str();
}

StatusOr<std::string> Row::TryEncodeMemcomparableFormat() const {
  std::vector<std::string> parts;
  parts.reserve(values_.size());
  size_t total = 0;
  for (const auto& v : values_) {
    ASSIGN_OR_RETURN(std::string, part, v.TryEncodeMemcomparableFormat());
    total += part.size();
    parts.push_back(std::move(part));
  }
  std::string encoded;
  encoded.reserve(total);
  for (const std::string& part : parts) {
    encoded += part;
  }
  return encoded;
}

std::string Row::EncodeKeyMemcomparableFormat(const Schema& sc) const {
  if (values_.empty()) {
    throw std::runtime_error("cannot encode key of empty row");
  }
  const auto idx = sc.KeyColumnIndex();
  if (idx >= values_.size()) {
    throw std::runtime_error("key column index out of range");
  }
  return values_[idx].EncodeMemcomparableFormat();
}

size_t Row::EncodeKeyMemcomparableFormatTo(const Schema& sc, char* dst) const {
  if (values_.empty()) {
    throw std::runtime_error("cannot encode key of empty row");
  }
  const auto idx = sc.KeyColumnIndex();
  if (idx >= values_.size()) {
    throw std::runtime_error("key column index out of range");
  }
  return values_[idx].EncodeMemcomparableFormatTo(dst);
}

namespace {

size_t PeekValueSerializedSize(const char* src, size_t max_len, size_t need,
                               ValueType vt, size_t depth = 0) {
  const StatusOr<size_t> res =
      TryPeekValueSerializedSize(src, max_len, need, vt, depth);
  if (!res.HasValue()) {
    throw std::runtime_error(res.GetStatus().GetMessage());
  }
  return res.Value();
}

}  // namespace

size_t Row::PeekSerializedSize(const char* src, size_t max_len,
                               const Schema& sc) {
  if (max_len < sizeof(slot_t)) {
    throw std::runtime_error("truncated row header");
  }
  slot_t count_raw = 0;
  DeserializeSlot(src, &count_raw);
  slot_t count = 0;
  const char* bitmap = nullptr;
  size_t need = 0;
  std::vector<OutOfLineRef> refs;
  if (count_raw == kRowExtHeaderSentinel) {
    const Status st = ParseExtendedRowHeaderBounded(
        src, max_len, &sc, nullptr, &count, &bitmap, &refs, &need);
    if (!st.ok()) {
      throw std::runtime_error(st.GetMessage());
    }
  } else {
    const bool has_map = (count_raw & kRowNullBitmapFlag) != 0;
    count = static_cast<slot_t>(count_raw & kRowColumnCountMask);
    if (count != sc.ColumnCount()) {
      throw std::runtime_error("column count mismatch");
    }
    need = sizeof(count_raw);
    const size_t bmp_bytes = (static_cast<size_t>(count) + 7) / 8;
    if (has_map) {
      if (max_len - need < bmp_bytes) {
        throw std::runtime_error("truncated row nullmap");
      }
      bitmap = src + need;
      need += bmp_bytes;
    }
  }
  const bool has_map = (bitmap != nullptr);
  size_t ref_idx = 0;
  for (slot_t i = 0; i < count; ++i) {
    if (has_map && (bitmap[i / 8] & static_cast<char>(1U << (i % 8))) != 0) {
      continue;
    }
    if (ref_idx < refs.size() && refs[ref_idx].column == i) {
      ++ref_idx;
      continue;
    }
    const ValueType vt = sc.GetColumn(i).Type();
    need = PeekValueSerializedSize(src, max_len, need, vt);
  }
  return need;
}

size_t Row::DeserializeBounded(const char* src, size_t max_len,
                               const Schema& sc) {
  // Two passes are intentional: PeekSerializedSize validates every length
  // and nesting bound against `max_len` before any read, because
  // TryDeserialize is deliberately bounds-agnostic and trusts its input.
  // Folding the checks into the decode would let a corrupt image read past
  // the buffer; Peek's result is the validated decoded byte count we return.
  const size_t need = PeekSerializedSize(src, max_len, sc);
  if (HasOutOfLineRefs(std::string_view(src, need))) {
    throw std::invalid_argument(
        "out-of-line row image requires an OutOfLineResolver to materialize");
  }
  const auto decoded = TryDeserialize(src, sc);
  if (!decoded.HasValue()) {
    throw std::runtime_error(decoded.GetStatus().GetMessage());
  }
  return need;
}

Status Row::TryDecodeMemcomparableFormat(std::string_view src) {
  values_.clear();
  while (!src.empty()) {
    Value v;
    // Self-delimiting memcomparable chunks: the callee consumes by offsets,
    // never as a C string.
    ASSIGN_OR_RETURN(size_t, advanced, v.TryDecodeMemcomparableFormat(src));
    src.remove_prefix(advanced);
    values_.push_back(v);
  }
  return Status::kSuccess;
}

StatusOr<Row> Row::TryExtract(const std::vector<slot_t>& elms) const {
  std::vector<Value> extracted;
  extracted.reserve(elms.size());
  for (size_t offset : elms) {
    if (values_.size() <= offset) {
      return StatusError(StatusCode::kInvalidArgument,
                         "row projection column is out of range");
    }
    // Value owns its variable-length payload, and TryExtract is const, so a
    // deep copy is required for the returned Row to outlive this one; there
    // is no reference-based projection in this representation.
    extracted.push_back(values_[offset]);
  }
  return Row(std::move(extracted));
}

Row Row::operator+(const Row& rhs) const {
  // Join output materialization calls this per emitted tuple; size up front so
  // the lhs copy does not grow-regrow (two allocations) per row.
  std::vector<Value> v;
  v.reserve(values_.size() + rhs.values_.size());
  v.insert(v.end(), values_.begin(), values_.end());
  v.insert(v.end(), rhs.values_.begin(), rhs.values_.end());
  return Row(std::move(v));
}

std::ostream& operator<<(std::ostream& o, const Row& r) {
  o << "[";
  for (size_t i = 0; i < r.values_.size(); ++i) {
    if (0 < i) {
      o << ", ";
    }
    o << r.values_[i];
  }
  o << "]";
  return o;
}

Encoder& operator<<(Encoder& e, const Row& r) {
  e << r.values_;
  return e;
}

Decoder& operator>>(Decoder& d, Row& r) {
  d >> r.values_;
  return d;
}
}  // namespace tinylamb

uint64_t std::hash<tinylamb::Row>::operator()(const tinylamb::Row& row) const {
  uint64_t ret = 0x9e3779b97f4a7c15ULL;
  for (const auto& v : row.values_) {
    ret = (ret << 7) | (ret >> 57);
    ret ^= std::hash<tinylamb::Value>()(v);
    ret *= 0x100000001b3ULL;
  }
  return ret;
}
