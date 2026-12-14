/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "executor/detail/ooc/chunk_codec.hpp"

#include <algorithm>
#include <array>
#include <bit>
#include <cstdint>
#include <cstring>
#include <limits>
#include <new>
#include <stdexcept>
#include <vector>

#include "common/hash.hpp"
#include "common/platform/process.hpp"
#include "executor/detail/ooc/alloc_safe.hpp"
#include "transaction/transaction.hpp"
#include "type/row_block_codec.hpp"
#include "type/value.hpp"
#include "type/value_type.hpp"

namespace tinylamb {
namespace {

template <typename T>
void AppendPod(T val, std::string* dst) {
  // append() writes the bytes once; resize() would zero-fill then memcpy.
  const char* bytes = reinterpret_cast<const char*>(&val);
  dst->append(bytes, sizeof(T));
}

template <typename T>
Status ReadPod(std::string_view* src, T* out) {
  if (src->size() < sizeof(T)) {
    return StatusError(StatusCode::kCorrupt, "truncated DataChunk spill frame");
  }
  src->copy(reinterpret_cast<char*>(out), sizeof(T));
  src->remove_prefix(sizeof(T));
  return Status::kSuccess;
}

constexpr uint8_t kFlagUnsigned = 1U << 0;
constexpr uint8_t kFlagHeterogeneous = 1U << 1;
constexpr uint8_t kFlagFallbackValues = 1U << 2;
constexpr uint8_t kFlagHasNulls = 1U << 3;
// Bits 4 and 7 encode the per-column compact representation (00 = flat,
// backwards-compatible with existing frames; bits 5..6 remain collation).
constexpr uint8_t kFlagEncodingBit0 = 1U << 4;
constexpr unsigned kCollationShift = 5;
constexpr uint8_t kCollationMask = 0x03U;
constexpr uint8_t kFlagEncodingBit1 = 1U << 7;
constexpr uint32_t kMaxFrameRows = 1U << 16;
constexpr uint32_t kMinCompactRows = 4;
// Sentinel run_count inside kRle for FOR+BitPacking (Saving Private Hash Join,
// VLDB 2025). Never collides with valid RLE runs because run_count <=
// kMaxFrameRows.
constexpr uint32_t kForBitPackSentinel = 0xFFFFFFFEU;
constexpr size_t kMaxDictEntries = 256;
constexpr size_t kDictHashSlots = 512;
constexpr size_t kDictHashMask = kDictHashSlots - 1;
constexpr uint16_t kDictEmptySlot = 0xFFFFU;

enum class ColumnEncoding : uint8_t {
  kFlat = 0,
  kConstant = 1,
  kDictionary = 2,
  kRle = 3,
};

[[nodiscard]] constexpr uint8_t EncodeColumnEncodingFlags(
    ColumnEncoding enc) noexcept {
  const auto bits = static_cast<uint8_t>(enc);
  return static_cast<uint8_t>(((bits & 1U) != 0U ? kFlagEncodingBit0 : 0U) |
                              ((bits & 2U) != 0U ? kFlagEncodingBit1 : 0U));
}

[[nodiscard]] constexpr ColumnEncoding DecodeColumnEncodingFlags(
    uint8_t flags) noexcept {
  const auto bits =
      static_cast<uint8_t>(((flags & kFlagEncodingBit0) != 0U ? 1U : 0U) |
                           ((flags & kFlagEncodingBit1) != 0U ? 2U : 0U));
  return static_cast<ColumnEncoding>(bits);
}

[[nodiscard]] inline uint64_t HashInt64ForDict(int64_t v) noexcept {
  auto x = static_cast<uint64_t>(v);
  x ^= x >> 33;
  x *= 0xff51afd7ed558ccdULL;
  x ^= x >> 33;
  return x;
}

[[nodiscard]] inline uint64_t HashStringForDict(std::string_view s) noexcept {
  return Fnv1a64(s, 14695981039346656037ULL ^ s.size());
}

struct IntColumnPlan {
  ColumnEncoding encoding{ColumnEncoding::kFlat};
  int64_t constant_val{0};
  uint16_t dict_size{0};
  std::array<int64_t, kMaxDictEntries> dict_vals{};
  std::vector<uint8_t> dict_codes;
  uint32_t run_count{0};
  bool use_for_bp{false};
  int64_t for_base{0};
  uint8_t for_bit_width{0};
};

bool OocForBpDisabled() noexcept {
  return platform::EnvTruthy("TINYLAMB_DISABLE_OOC_FOR_BP");
}

IntColumnPlan AnalyzeIntColumn(const ColumnVector& col, uint32_t row_count,
                               bool any_null, bool allow_for_bp) {
  IntColumnPlan plan;
  if (row_count < kMinCompactRows) {
    return plan;
  }
  const int64_t* vals = col.IntegerData().data();
  const bool is_unsigned = col.Type() == ValueType::kInt64 && col.IsUnsigned();

  bool has_non_null = false;
  bool is_constant = true;
  int64_t const_val = 0;
  int64_t min_val = 0;
  int64_t max_val = 0;

  // Track RLE runs (nulls extend the current run so nulls don't split runs).
  uint32_t runs = 0;
  int64_t run_val = 0;
  bool run_started = false;

  // Stack-allocated open-addressed dictionary (up to 256 distinct values).
  std::array<uint16_t, kDictHashSlots> table{};
  table.fill(kDictEmptySlot);
  bool dict_ok = true;
  uint16_t dict_size = 0;

  for (uint32_t r = 0; r < row_count; ++r) {
    if (any_null && col.IsNull(r)) {
      if (!run_started) {
        // Leading nulls will adopt the first non-null value (or 0 if all-null).
        runs = 1;
      }
      continue;
    }
    const int64_t v = vals[r];
    if (!has_non_null) {
      has_non_null = true;
      const_val = v;
      min_val = v;
      max_val = v;
      run_val = v;
      run_started = true;
      if (runs == 0) {
        runs = 1;
      }
    } else {
      if (v != const_val) {
        is_constant = false;
      }
      if (is_unsigned) {
        min_val = static_cast<int64_t>(
            std::min(static_cast<uint64_t>(v), static_cast<uint64_t>(min_val)));
        max_val = static_cast<int64_t>(
            std::max(static_cast<uint64_t>(v), static_cast<uint64_t>(max_val)));
      } else {
        min_val = std::min(v, min_val);
        max_val = std::max(v, max_val);
      }
      if (v != run_val) {
        run_val = v;
        ++runs;
      }
    }
    if (dict_ok) {
      size_t slot = static_cast<size_t>(HashInt64ForDict(v)) & kDictHashMask;
      while (true) {
        const uint16_t entry = table[slot];
        if (entry == kDictEmptySlot) {
          if (dict_size >= kMaxDictEntries) {
            dict_ok = false;
            break;
          }
          plan.dict_vals[dict_size] = v;
          table[slot] = dict_size;
          ++dict_size;
          break;
        }
        if (plan.dict_vals[entry] == v) {
          break;
        }
        slot = (slot + 1) & kDictHashMask;
      }
    }
  }

  if (is_constant) {
    plan.encoding = ColumnEncoding::kConstant;
    plan.constant_val = has_non_null ? const_val : 0;
    return plan;
  }

  const size_t flat_bytes = static_cast<size_t>(row_count) * sizeof(int64_t);
  const size_t threshold = (flat_bytes * 3) / 4;
  const size_t rle_bytes =
      sizeof(uint32_t) +
      (static_cast<size_t>(runs) * (sizeof(uint32_t) + sizeof(int64_t)));
  const size_t dict_bytes =
      dict_ok && dict_size > 0
          ? (sizeof(uint16_t) +
             (static_cast<size_t>(dict_size) * sizeof(int64_t)) + row_count)
          : std::numeric_limits<size_t>::max();
  size_t for_bp_bytes = std::numeric_limits<size_t>::max();
  uint8_t for_bw = 0;
  if (has_non_null && allow_for_bp) {
    const uint64_t span =
        static_cast<uint64_t>(max_val) - static_cast<uint64_t>(min_val);
    for_bw = span == 0 ? 0 : static_cast<uint8_t>(64 - std::countl_zero(span));
    if (for_bw >= 1 && for_bw <= 48) {
      const size_t packed_words =
          (static_cast<size_t>(row_count) * for_bw + 63U) / 64U;
      for_bp_bytes = sizeof(uint32_t) + sizeof(int64_t) + sizeof(uint8_t) +
                     (packed_words * sizeof(uint64_t));
    }
  }

  const size_t best_compact = std::min({rle_bytes, dict_bytes, for_bp_bytes});
  if (best_compact >= threshold) {
    return plan;
  }
  if (for_bp_bytes == best_compact) {
    plan.encoding = ColumnEncoding::kRle;
    plan.use_for_bp = true;
    plan.for_base = min_val;
    plan.for_bit_width = for_bw;
    return plan;
  }
  if (rle_bytes == best_compact) {
    plan.encoding = ColumnEncoding::kRle;
    plan.run_count = runs;
    return plan;
  }
  if (dict_bytes == best_compact) {
    plan.encoding = ColumnEncoding::kDictionary;
    plan.dict_size = dict_size;
    plan.dict_codes.resize(row_count);
    for (uint32_t r = 0; r < row_count; ++r) {
      if (any_null && col.IsNull(r)) {
        plan.dict_codes[r] = 0;
        continue;
      }
      const int64_t v = vals[r];
      size_t slot = static_cast<size_t>(HashInt64ForDict(v)) & kDictHashMask;
      while (plan.dict_vals[table[slot]] != v) {
        slot = (slot + 1) & kDictHashMask;
      }
      plan.dict_codes[r] = static_cast<uint8_t>(table[slot]);
    }
    return plan;
  }
  return plan;
}

struct StringColumnPlan {
  ColumnEncoding encoding{ColumnEncoding::kFlat};
  std::string_view constant_val;
  uint16_t dict_size{0};
  std::array<std::string_view, kMaxDictEntries> dict_vals{};
  std::vector<uint8_t> dict_codes;
  uint32_t run_count{0};
};

StringColumnPlan AnalyzeStringColumn(const ColumnVector& col,
                                     uint32_t row_count, bool any_null) {
  StringColumnPlan plan;
  if (row_count < kMinCompactRows) {
    return plan;
  }
  const auto& strs = col.StringData();

  bool has_non_null = false;
  bool is_constant = true;
  std::string_view const_val;

  uint32_t runs = 0;
  std::string_view run_val;
  bool run_started = false;
  size_t rle_payload_bytes = sizeof(uint32_t);
  size_t flat_bytes = 0;

  std::array<uint16_t, kDictHashSlots> table{};
  table.fill(kDictEmptySlot);
  std::array<uint64_t, kMaxDictEntries> dict_hashes{};
  bool dict_ok = true;
  uint16_t dict_size = 0;
  size_t dict_payload_bytes = sizeof(uint16_t) + row_count;

  for (uint32_t r = 0; r < row_count; ++r) {
    if (any_null && col.IsNull(r)) {
      flat_bytes += sizeof(uint32_t);
      if (!run_started) {
        runs = 1;
      }
      continue;
    }
    const std::string_view sv = strs[r];
    flat_bytes += sizeof(uint32_t) + sv.size();
    if (!has_non_null) {
      has_non_null = true;
      const_val = sv;
      run_val = sv;
      run_started = true;
      if (runs == 0) {
        runs = 1;
      }
      rle_payload_bytes += (sizeof(uint32_t) * 2) + sv.size();
    } else {
      if (sv != const_val) {
        is_constant = false;
      }
      if (sv != run_val) {
        run_val = sv;
        ++runs;
        rle_payload_bytes += (sizeof(uint32_t) * 2) + sv.size();
      }
    }
    if (dict_ok) {
      const uint64_t h = HashStringForDict(sv);
      size_t slot = static_cast<size_t>(h) & kDictHashMask;
      while (true) {
        const uint16_t entry = table[slot];
        if (entry == kDictEmptySlot) {
          if (dict_size >= kMaxDictEntries) {
            dict_ok = false;
            break;
          }
          plan.dict_vals[dict_size] = sv;
          dict_hashes[dict_size] = h;
          dict_payload_bytes += sizeof(uint32_t) + sv.size();
          table[slot] = dict_size;
          ++dict_size;
          break;
        }
        if (dict_hashes[entry] == h && plan.dict_vals[entry] == sv) {
          break;
        }
        slot = (slot + 1) & kDictHashMask;
      }
    }
  }

  if (is_constant) {
    const size_t const_bytes =
        sizeof(uint32_t) + (has_non_null ? const_val.size() : 0);
    if (const_bytes < flat_bytes) {
      plan.encoding = ColumnEncoding::kConstant;
      plan.constant_val = has_non_null ? const_val : std::string_view{};
      return plan;
    }
    return plan;
  }

  const size_t threshold = (flat_bytes * 3) / 4;
  const size_t dict_bytes = (dict_ok && dict_size > 0)
                                ? dict_payload_bytes
                                : std::numeric_limits<size_t>::max();

  if (rle_payload_bytes < threshold && rle_payload_bytes <= dict_bytes) {
    plan.encoding = ColumnEncoding::kRle;
    plan.run_count = runs;
    return plan;
  }
  if (dict_bytes < threshold) {
    plan.encoding = ColumnEncoding::kDictionary;
    plan.dict_size = dict_size;
    plan.dict_codes.resize(row_count);
    for (uint32_t r = 0; r < row_count; ++r) {
      if (any_null && col.IsNull(r)) {
        plan.dict_codes[r] = 0;
        continue;
      }
      const std::string_view sv = strs[r];
      const uint64_t h = HashStringForDict(sv);
      size_t slot = static_cast<size_t>(h) & kDictHashMask;
      while (true) {
        const uint16_t entry = table[slot];
        if (dict_hashes[entry] == h && plan.dict_vals[entry] == sv) {
          plan.dict_codes[r] = static_cast<uint8_t>(entry);
          break;
        }
        slot = (slot + 1) & kDictHashMask;
      }
    }
    return plan;
  }
  return plan;
}

}  // namespace

size_t EstimateChunkMemoryBytes(const DataChunk& chunk) noexcept {
  size_t total = sizeof(DataChunk) + (chunk.Size() * sizeof(RowPosition));
  for (size_t c = 0; c < chunk.ColumnCount(); ++c) {
    const ColumnVector& col = chunk.ColumnAt(c);
    total += sizeof(ColumnVector);
    total += col.NullBitmap().size() * sizeof(uint64_t);
    if (col.IsHeterogeneous() || col.Type() == ValueType::kArray ||
        col.Type() == ValueType::kStruct || col.Type() == ValueType::kNumeric) {
      const auto& nested = col.NestedData();
      const size_t n = std::min(col.Size(), nested.size());
      for (size_t r = 0; r < n; ++r) {
        if (col.IsNull(r)) {
          total += sizeof(Value);
        } else {
          total += EstimateValueMemoryBytes(nested[r]);
        }
      }
      if (col.Size() > n) {
        total += (col.Size() - n) * sizeof(Value);
      }
      continue;
    }
    switch (col.Type()) {
      case ValueType::kInt64:
      case ValueType::kDate:
        total += col.IntegerData().size() * sizeof(int64_t);
        break;
      case ValueType::kDouble:
        total += col.DoubleData().size() * sizeof(double);
        break;
      case ValueType::kVarChar:
      case ValueType::kBytes:
        total += col.StringData().size() * sizeof(std::string);
        for (const std::string& s : col.StringData()) {
          total += s.size();
        }
        break;
      case ValueType::kNull:
      case ValueType::kArray:
      case ValueType::kStruct:
      case ValueType::kNumeric:
        break;
    }
  }
  return total;
}

namespace {

Status ValidateChunkColumns(const DataChunk& chunk) {
  if (chunk.HasSelection()) {
    return StatusError(StatusCode::kInvalidArgument,
                       "DataChunk spill input must materialize selection");
  }
  for (size_t i = 0; i < chunk.ColumnCount(); ++i) {
    const ColumnVector& column = chunk.ColumnAt(i);
    if (column.Size() != chunk.Size() ||
        (!column.IsHeterogeneous() &&
         (((column.Type() == ValueType::kVarChar ||
            column.Type() == ValueType::kBytes) &&
           column.StringData().size() != chunk.Size()) ||
          ((column.Type() == ValueType::kInt64 ||
            column.Type() == ValueType::kDate) &&
           column.IntegerData().size() != chunk.Size()) ||
          (column.Type() == ValueType::kDouble &&
           column.DoubleData().size() != chunk.Size())))) {
      return StatusError(StatusCode::kInvalidArgument,
                         "inconsistent column width in DataChunk spill input");
    }
  }
  return Status::kSuccess;
}

Status EncodeDataChunkPayloadImpl(const DataChunk& chunk, std::string* dst) {
  const auto row_count = static_cast<uint32_t>(chunk.Size());
  const auto col_count = static_cast<uint32_t>(chunk.ColumnCount());
  AppendPod(row_count, dst);
  AppendPod(col_count, dst);

  bool has_positions = false;
  for (uint32_t r = 0; r < row_count; ++r) {
    if (chunk.PositionAt(r).IsValid()) {
      has_positions = true;
      break;
    }
  }
  AppendPod(static_cast<uint8_t>(has_positions ? 1 : 0), dst);
  if (has_positions && row_count > 0) {
    const size_t pos_off = dst->size();
    dst->resize(pos_off +
                (static_cast<size_t>(row_count) * RowPosition::Size()));
    for (uint32_t r = 0; r < row_count; ++r) {
      const RowPosition& p = chunk.PositionAt(r);
      const std::string ser = p.Serialize();
      std::memcpy(dst->data() + pos_off +
                      (static_cast<size_t>(r) * RowPosition::Size()),
                  ser.data(), RowPosition::Size());
    }
  }

  const bool allow_for_bp = !OocForBpDisabled();
  for (uint32_t c = 0; c < col_count; ++c) {
    const ColumnVector& col = chunk.ColumnAt(c);
    const ValueType vt = col.Type();
    const Collation coll = col.ColumnCollation();
    const bool use_fallback =
        col.IsHeterogeneous() || vt == ValueType::kArray ||
        vt == ValueType::kStruct || vt == ValueType::kNumeric ||
        (vt == ValueType::kVarChar && coll != Collation::kNone);

    bool any_null = false;
    if (!use_fallback && !col.NullBitmap().empty()) {
      for (const uint64_t word : col.NullBitmap()) {
        if (word != 0) {
          any_null = true;
          break;
        }
      }
    }

    // NULL values carry no collation tag, so preserve the column collation
    // even when this frame contains no non-NULL values.
    auto flags = static_cast<uint8_t>(
        (static_cast<uint8_t>(coll) & kCollationMask) << kCollationShift);
    if (col.IsUnsigned()) {
      flags |= kFlagUnsigned;
    }
    if (col.IsHeterogeneous()) {
      flags |= kFlagHeterogeneous;
    }
    if (use_fallback) {
      flags |= kFlagFallbackValues;
    }
    if (any_null) {
      flags |= kFlagHasNulls;
    }

    IntColumnPlan int_plan;
    StringColumnPlan str_plan;
    ColumnEncoding col_encoding = ColumnEncoding::kFlat;
    if (!use_fallback && row_count >= kMinCompactRows) {
      if (vt == ValueType::kInt64 || vt == ValueType::kDate) {
        if (col.IntegerData().size() < row_count) {
          return StatusError(
              StatusCode::kInvalidArgument,
              "inconsistent integer column width in DataChunk spill input");
        }
        int_plan = AnalyzeIntColumn(col, row_count, any_null, allow_for_bp);
        col_encoding = int_plan.encoding;
      } else if (vt == ValueType::kVarChar || vt == ValueType::kBytes) {
        if (col.StringData().size() < row_count) {
          return StatusError(
              StatusCode::kInvalidArgument,
              "inconsistent string column width in DataChunk spill input");
        }
        str_plan = AnalyzeStringColumn(col, row_count, any_null);
        col_encoding = str_plan.encoding;
      }
    }
    flags |= EncodeColumnEncodingFlags(col_encoding);
    AppendPod(static_cast<uint8_t>(vt), dst);
    AppendPod(flags, dst);

    if (row_count == 0) {
      continue;
    }
    if (use_fallback) {
      for (uint32_t r = 0; r < row_count; ++r) {
        RETURN_IF_FAIL(EncodeSpillValue(col.ValueAt(r), dst));
      }
      continue;
    }

    if (any_null) {
      const size_t nulls_off = dst->size();
      dst->resize(nulls_off + row_count);
      for (uint32_t r = 0; r < row_count; ++r) {
        (*dst)[nulls_off + r] = col.IsNull(r) ? 1 : 0;
      }
    }

    switch (vt) {
      case ValueType::kNull:
        break;
      case ValueType::kInt64:
      case ValueType::kDate: {
        if (col.IntegerData().size() < row_count) {
          return StatusError(
              StatusCode::kInvalidArgument,
              "inconsistent integer column width in DataChunk spill input");
        }
        const int64_t* vals = col.IntegerData().data();
        if (col_encoding == ColumnEncoding::kConstant) {
          AppendPod(int_plan.constant_val, dst);
        } else if (col_encoding == ColumnEncoding::kDictionary) {
          AppendPod(int_plan.dict_size, dst);
          const size_t dict_bytes =
              static_cast<size_t>(int_plan.dict_size) * sizeof(int64_t);
          const size_t dict_off = dst->size();
          dst->resize(dict_off + dict_bytes);
          std::memcpy(dst->data() + dict_off, int_plan.dict_vals.data(),
                      dict_bytes);
          const size_t codes_off = dst->size();
          dst->resize(codes_off + row_count);
          std::memcpy(dst->data() + codes_off, int_plan.dict_codes.data(),
                      row_count);
        } else if (col_encoding == ColumnEncoding::kRle &&
                   int_plan.use_for_bp) {
          AppendPod(kForBitPackSentinel, dst);
          AppendPod(int_plan.for_base, dst);
          AppendPod(int_plan.for_bit_width, dst);
          const uint8_t bw = int_plan.for_bit_width;
          const size_t packed_words =
              (static_cast<size_t>(row_count) * bw + 63U) / 64U;
          const size_t pack_off = dst->size();
          dst->resize(pack_off + (packed_words * sizeof(uint64_t)), '\0');
          uint64_t acc = 0;
          unsigned bit_pos = 0;
          size_t word_idx = 0;
          const auto base_u = static_cast<uint64_t>(int_plan.for_base);
          char* out_base = dst->data() + pack_off;
          for (uint32_t r = 0; r < row_count; ++r) {
            const uint64_t delta =
                (any_null && col.IsNull(r))
                    ? 0ULL
                    : (static_cast<uint64_t>(vals[r]) - base_u);
            acc |= (delta << bit_pos);
            bit_pos += bw;
            if (bit_pos >= 64U) {
              std::memcpy(out_base + (word_idx * sizeof(uint64_t)), &acc,
                          sizeof(uint64_t));
              ++word_idx;
              bit_pos -= 64U;
              acc = bit_pos > 0 ? (delta >> (bw - bit_pos)) : 0ULL;
            }
          }
          if (bit_pos > 0) {
            std::memcpy(out_base + (word_idx * sizeof(uint64_t)), &acc,
                        sizeof(uint64_t));
          }
        } else if (col_encoding == ColumnEncoding::kRle) {
          AppendPod(int_plan.run_count, dst);
          int64_t cur_val = 0;
          for (uint32_t r = 0; r < row_count; ++r) {
            if (!any_null || !col.IsNull(r)) {
              cur_val = vals[r];
              break;
            }
          }
          uint32_t cur_len = 0;
          for (uint32_t r = 0; r < row_count; ++r) {
            if ((any_null && col.IsNull(r)) || vals[r] == cur_val) {
              ++cur_len;
            } else {
              AppendPod(cur_len, dst);
              AppendPod(cur_val, dst);
              cur_val = vals[r];
              cur_len = 1;
            }
          }
          AppendPod(cur_len, dst);
          AppendPod(cur_val, dst);
        } else {
          const size_t bytes = static_cast<size_t>(row_count) * sizeof(int64_t);
          const size_t off = dst->size();
          dst->resize(off + bytes);
          if (bytes > 0) {
            std::memcpy(dst->data() + off, vals, bytes);
          }
        }
        break;
      }
      case ValueType::kDouble: {
        if (col.DoubleData().size() < row_count) {
          return StatusError(
              StatusCode::kInvalidArgument,
              "inconsistent double column width in DataChunk spill input");
        }
        const size_t bytes = static_cast<size_t>(row_count) * sizeof(double);
        const size_t off = dst->size();
        dst->resize(off + bytes);
        if (bytes > 0) {
          std::memcpy(dst->data() + off, col.DoubleData().data(), bytes);
        }
        break;
      }
      case ValueType::kVarChar:
      case ValueType::kBytes: {
        const auto& strs = col.StringData();
        auto append_sv = [&](std::string_view sv) -> Status {
          if (sv.size() > std::numeric_limits<uint32_t>::max()) {
            return StatusError(StatusCode::kTooBigData,
                               "string exceeds 4GiB DataChunk spill limit");
          }
          const auto slen = static_cast<uint32_t>(sv.size());
          AppendPod(slen, dst);
          if (slen > 0) {
            dst->append(sv);
          }
          return Status::kSuccess;
        };
        if (col_encoding == ColumnEncoding::kConstant) {
          RETURN_IF_FAIL(append_sv(str_plan.constant_val));
        } else if (col_encoding == ColumnEncoding::kDictionary) {
          AppendPod(str_plan.dict_size, dst);
          for (uint16_t i = 0; i < str_plan.dict_size; ++i) {
            RETURN_IF_FAIL(append_sv(str_plan.dict_vals[i]));
          }
          const size_t codes_off = dst->size();
          dst->resize(codes_off + row_count);
          std::memcpy(dst->data() + codes_off, str_plan.dict_codes.data(),
                      row_count);
        } else if (col_encoding == ColumnEncoding::kRle) {
          AppendPod(str_plan.run_count, dst);
          std::string_view cur_val;
          for (uint32_t r = 0; r < row_count; ++r) {
            if (!any_null || !col.IsNull(r)) {
              cur_val = strs[r];
              break;
            }
          }
          uint32_t cur_len = 0;
          for (uint32_t r = 0; r < row_count; ++r) {
            if ((any_null && col.IsNull(r)) ||
                std::string_view(strs[r]) == cur_val) {
              ++cur_len;
            } else {
              AppendPod(cur_len, dst);
              RETURN_IF_FAIL(append_sv(cur_val));
              cur_val = strs[r];
              cur_len = 1;
            }
          }
          AppendPod(cur_len, dst);
          RETURN_IF_FAIL(append_sv(cur_val));
        } else {
          for (uint32_t r = 0; r < row_count; ++r) {
            if (any_null && col.IsNull(r)) {
              AppendPod(uint32_t{0}, dst);
              continue;
            }
            RETURN_IF_FAIL(append_sv(strs[r]));
          }
        }
        break;
      }
      case ValueType::kArray:
      case ValueType::kStruct:
      case ValueType::kNumeric:
        // Handled by `use_fallback`.
        break;
    }
  }
  return Status::kSuccess;
}

Status EncodeDataChunkPayload(const DataChunk& chunk, std::string* dst) {
  return RunAllocSafe([&]() { return EncodeDataChunkPayloadImpl(chunk, dst); },
                      "EncodeDataChunk out of memory", StatusCode::kTooBigData);
}

}  // namespace

Status EncodeDataChunk(const DataChunk& chunk, std::string* dst) {
  if (dst == nullptr) {
    return StatusError(StatusCode::kInvalidArgument,
                       "null dst in EncodeDataChunk");
  }
  if (chunk.Size() > kMaxFrameRows ||
      chunk.ColumnCount() > std::numeric_limits<uint32_t>::max()) {
    return StatusError(StatusCode::kTooBigData,
                       "DataChunk dimensions exceed frame limit");
  }
  RETURN_IF_FAIL(ValidateChunkColumns(chunk));
  const size_t original_size = dst->size();
  const Status encoded = EncodeDataChunkPayload(chunk, dst);
  if (!encoded.ok()) {
    dst->resize(original_size);
  }
  return encoded;
}

namespace {

Status DecodeDataChunkPayloadImpl(std::string_view* src, DataChunk* chunk_out) {
  uint32_t row_count = 0;
  uint32_t col_count = 0;
  uint8_t has_positions = 0;
  RETURN_IF_FAIL(ReadPod(src, &row_count));
  RETURN_IF_FAIL(ReadPod(src, &col_count));
  RETURN_IF_FAIL(ReadPod(src, &has_positions));

  // Validate the in-frame dimensions against the remaining payload before
  // using them as allocation sizes: every column carries at least a 2-byte
  // (type, flags) header, and row_count is capped far above any legitimate
  // spill frame (frames are byte-capped by the staging/grace flush limits).
  // Without these checks a corrupted header drives multi-GiB resize /
  // Initialize calls whose std::bad_alloc / std::length_error escapes the
  // Status boundary (project invariant 1).
  constexpr size_t kColumnHeaderBytes = 2;
  if (col_count > src->size() / kColumnHeaderBytes) {
    return StatusError(StatusCode::kCorrupt,
                       "col_count exceeds DataChunk frame payload");
  }
  if (row_count > kMaxFrameRows) {
    return StatusError(StatusCode::kCorrupt,
                       "row_count exceeds DataChunk frame limit");
  }
  if (has_positions > 1) {
    return StatusError(StatusCode::kCorrupt,
                       "invalid RowPositions flag in DataChunk frame");
  }

  std::vector<RowPosition> positions;
  if (has_positions != 0 && row_count > 0) {
    const size_t pos_bytes =
        static_cast<size_t>(row_count) * RowPosition::Size();
    const size_t header_bytes =
        static_cast<size_t>(col_count) * kColumnHeaderBytes;
    if (src->size() - header_bytes < pos_bytes) {
      return StatusError(StatusCode::kCorrupt,
                         "truncated RowPositions in DataChunk frame");
    }
    positions.resize(row_count);
    for (uint32_t r = 0; r < row_count; ++r) {
      positions[r].Deserialize(src->data() +
                               (static_cast<size_t>(r) * RowPosition::Size()));
    }
    src->remove_prefix(pos_bytes);
  }

  chunk_out->Reset();
  std::vector<ValueType> initial_types(col_count, ValueType::kNull);
  // The per-column decoders check payload extents before growing their
  // buffers. Avoid reserving row-sized storage from the header alone.
  chunk_out->Initialize(initial_types, 0);

  std::vector<uint8_t> nulls_scratch;
  std::vector<int64_t> ints_scratch;
  std::vector<double> doubles_scratch;
  std::vector<std::string_view> sv_scratch;

  for (uint32_t c = 0; c < col_count; ++c) {
    uint8_t raw_type = 0;
    uint8_t flags = 0;
    RETURN_IF_FAIL(ReadPod(src, &raw_type));
    RETURN_IF_FAIL(ReadPod(src, &flags));
    if (raw_type > static_cast<uint8_t>(ValueType::kNumeric)) {
      return StatusError(StatusCode::kCorrupt,
                         "invalid ValueType in DataChunk frame");
    }
    const auto vt = static_cast<ValueType>(raw_type);
    const bool is_unsigned = (flags & kFlagUnsigned) != 0;
    const bool is_hetero = (flags & kFlagHeterogeneous) != 0;
    const bool use_fallback = (flags & kFlagFallbackValues) != 0;
    const bool has_nulls = (flags & kFlagHasNulls) != 0;
    const ColumnEncoding col_encoding = DecodeColumnEncodingFlags(flags);

    if (col_encoding != ColumnEncoding::kFlat) {
      if (use_fallback || row_count == 0 ||
          (vt != ValueType::kInt64 && vt != ValueType::kDate &&
           vt != ValueType::kVarChar && vt != ValueType::kBytes)) {
        return StatusError(
            StatusCode::kCorrupt,
            "invalid compact column encoding in DataChunk frame");
      }
    }

    ColumnVector& col = chunk_out->ColumnAt(c);
    ZoneMap* zm = chunk_out->MutableZoneMapAt(c);
    // The collation field is written for every frame (heterogeneous columns
    // carry per-value tags instead, but the bits must still be in range).
    const auto collation =
        static_cast<Collation>((flags >> kCollationShift) & kCollationMask);
    if (collation > Collation::kCaseInsensitive) {
      return StatusError(StatusCode::kCorrupt,
                         "invalid collation in DataChunk frame");
    }
    if (is_hetero) {
      col.SetAllowHeterogeneous(true);
    } else {
      // A frame must always rebind an empty column; a non-empty one means a
      // corrupt frame or a reused output chunk and cannot be decoded safely.
      if (!col.RebindEmptyType(vt, is_unsigned, collation)) {
        return StatusError(StatusCode::kCorrupt,
                           "non-empty column in DataChunk frame");
      }
    }

    if (row_count == 0) {
      continue;
    }

    if (use_fallback) {
      // Every fallback value consumes at least one tag byte.
      if (static_cast<size_t>(row_count) > src->size()) {
        return StatusError(StatusCode::kCorrupt,
                           "truncated fallback values in DataChunk frame");
      }
      for (uint32_t r = 0; r < row_count; ++r) {
        ASSIGN_OR_RETURN(Value, v, DecodeSpillValue(src));
        if (!is_hetero && !v.IsNull() &&
            (v.type != vt ||
             (vt == ValueType::kInt64 && v.IsUnsigned() != is_unsigned))) {
          return StatusError(StatusCode::kCorrupt,
                             "fallback value type mismatch in DataChunk frame");
        }
        col.Append(v);
        zm->Add(v);
      }
      continue;
    }

    const uint8_t* nulls_ptr = nullptr;
    if (has_nulls) {
      if (src->size() < row_count) {
        return StatusError(StatusCode::kCorrupt,
                           "truncated null mask in DataChunk frame");
      }
      nulls_scratch.resize(row_count);
      std::memcpy(nulls_scratch.data(), src->data(), row_count);
      src->remove_prefix(row_count);
      nulls_ptr = nulls_scratch.data();
    }

    switch (vt) {
      case ValueType::kNull:
        col.AppendNullBatch(row_count, zm);
        break;
      case ValueType::kInt64:
      case ValueType::kDate: {
        if (col_encoding == ColumnEncoding::kConstant) {
          int64_t val = 0;
          RETURN_IF_FAIL(ReadPod(src, &val));
          if (vt == ValueType::kDate &&
              Value::DateFromDays(val).DateDays() != val) {
            return StatusError(StatusCode::kCorrupt,
                               "out-of-range DATE in DataChunk frame");
          }
          ints_scratch.assign(row_count, val);
        } else if (col_encoding == ColumnEncoding::kDictionary) {
          uint16_t dict_size = 0;
          RETURN_IF_FAIL(ReadPod(src, &dict_size));
          if (dict_size == 0 || dict_size > kMaxDictEntries) {
            return StatusError(
                StatusCode::kCorrupt,
                "invalid dictionary size in integer DataChunk frame");
          }
          const size_t dict_bytes =
              static_cast<size_t>(dict_size) * sizeof(int64_t);
          if (src->size() < dict_bytes + row_count) {
            return StatusError(
                StatusCode::kCorrupt,
                "truncated dictionary integer column in DataChunk frame");
          }
          std::array<int64_t, kMaxDictEntries> dict{};
          std::memcpy(dict.data(), src->data(), dict_bytes);
          src->remove_prefix(dict_bytes);
          if (vt == ValueType::kDate) {
            for (uint16_t i = 0; i < dict_size; ++i) {
              const int64_t days = dict[i];
              if (Value::DateFromDays(days).DateDays() != days) {
                return StatusError(StatusCode::kCorrupt,
                                   "out-of-range DATE in DataChunk frame");
              }
            }
          }
          const auto* codes = reinterpret_cast<const uint8_t*>(src->data());
          src->remove_prefix(row_count);
          ints_scratch.resize(row_count);
          for (uint32_t r = 0; r < row_count; ++r) {
            if (nulls_ptr != nullptr && nulls_ptr[r] != 0) {
              ints_scratch[r] = 0;
              continue;
            }
            const uint8_t code = codes[r];
            if (code >= dict_size) {
              return StatusError(
                  StatusCode::kCorrupt,
                  "out-of-range dictionary code in DataChunk frame");
            }
            ints_scratch[r] = dict[code];
          }
        } else if (col_encoding == ColumnEncoding::kRle) {
          uint32_t run_count = 0;
          RETURN_IF_FAIL(ReadPod(src, &run_count));
          if (run_count == kForBitPackSentinel) {
            int64_t base_val = 0;
            uint8_t bw = 0;
            RETURN_IF_FAIL(ReadPod(src, &base_val));
            RETURN_IF_FAIL(ReadPod(src, &bw));
            if (bw < 1 || bw > 48) {
              return StatusError(StatusCode::kCorrupt,
                                 "invalid FOR bit width in DataChunk frame");
            }
            const size_t packed_words =
                (static_cast<size_t>(row_count) * bw + 63U) / 64U;
            const size_t packed_bytes = packed_words * sizeof(uint64_t);
            if (src->size() < packed_bytes) {
              return StatusError(
                  StatusCode::kCorrupt,
                  "truncated FOR bit-packed column in DataChunk frame");
            }
            const char* packed = src->data();
            src->remove_prefix(packed_bytes);
            ints_scratch.resize(row_count);
            const uint64_t mask = (uint64_t{1} << bw) - 1ULL;
            const auto base_u = static_cast<uint64_t>(base_val);
            uint64_t cur_word = 0;
            size_t word_idx = 0;
            if (packed_words > 0) {
              std::memcpy(&cur_word, packed, sizeof(uint64_t));
            }
            unsigned bit_pos = 0;
            for (uint32_t r = 0; r < row_count; ++r) {
              uint64_t delta = (cur_word >> bit_pos) & mask;
              bit_pos += bw;
              if (bit_pos >= 64U) {
                ++word_idx;
                bit_pos -= 64U;
                if (word_idx < packed_words) {
                  std::memcpy(&cur_word, packed + (word_idx * sizeof(uint64_t)),
                              sizeof(uint64_t));
                  if (bit_pos > 0) {
                    delta |= (cur_word & ((uint64_t{1} << bit_pos) - 1ULL))
                             << (bw - bit_pos);
                  }
                }
              }
              const auto val = static_cast<int64_t>(base_u + delta);
              if (vt == ValueType::kDate &&
                  (nulls_ptr == nullptr || nulls_ptr[r] == 0) &&
                  Value::DateFromDays(val).DateDays() != val) {
                return StatusError(StatusCode::kCorrupt,
                                   "out-of-range DATE in DataChunk frame");
              }
              ints_scratch[r] = val;
            }
            col.AppendIntBatch(vt, is_unsigned, ints_scratch.data(), nulls_ptr,
                               row_count, zm);
            break;
          }
          if (run_count == 0 || run_count > row_count) {
            return StatusError(StatusCode::kCorrupt,
                               "invalid RLE run count in DataChunk frame");
          }
          const size_t min_bytes = static_cast<size_t>(run_count) *
                                   (sizeof(uint32_t) + sizeof(int64_t));
          if (src->size() < min_bytes) {
            return StatusError(
                StatusCode::kCorrupt,
                "truncated RLE integer column in DataChunk frame");
          }
          ints_scratch.resize(row_count);
          uint64_t pos = 0;
          for (uint32_t i = 0; i < run_count; ++i) {
            uint32_t run_len = 0;
            int64_t val = 0;
            RETURN_IF_FAIL(ReadPod(src, &run_len));
            RETURN_IF_FAIL(ReadPod(src, &val));
            if (run_len == 0 || pos + run_len > row_count) {
              return StatusError(StatusCode::kCorrupt,
                                 "invalid RLE run length in DataChunk frame");
            }
            if (vt == ValueType::kDate &&
                Value::DateFromDays(val).DateDays() != val) {
              return StatusError(StatusCode::kCorrupt,
                                 "out-of-range DATE in DataChunk frame");
            }
            std::fill_n(ints_scratch.data() + pos, run_len, val);
            pos += run_len;
          }
          if (pos != row_count) {
            return StatusError(StatusCode::kCorrupt,
                               "RLE row count mismatch in DataChunk frame");
          }
        } else {
          const size_t bytes = static_cast<size_t>(row_count) * sizeof(int64_t);
          if (src->size() < bytes) {
            return StatusError(StatusCode::kCorrupt,
                               "truncated integer column in DataChunk frame");
          }
          ints_scratch.resize(row_count);
          std::memcpy(ints_scratch.data(), src->data(), bytes);
          src->remove_prefix(bytes);
          if (vt == ValueType::kDate) {
            for (uint32_t r = 0; r < row_count; ++r) {
              if (nulls_ptr != nullptr && nulls_ptr[r] != 0) {
                continue;
              }
              const int64_t days = ints_scratch[r];
              if (Value::DateFromDays(days).DateDays() != days) {
                return StatusError(StatusCode::kCorrupt,
                                   "out-of-range DATE in DataChunk frame");
              }
            }
          }
        }
        col.AppendIntBatch(vt, is_unsigned, ints_scratch.data(), nulls_ptr,
                           row_count, zm);
        break;
      }
      case ValueType::kDouble: {
        const size_t bytes = static_cast<size_t>(row_count) * sizeof(double);
        if (src->size() < bytes) {
          return StatusError(StatusCode::kCorrupt,
                             "truncated double column in DataChunk frame");
        }
        doubles_scratch.resize(row_count);
        std::memcpy(doubles_scratch.data(), src->data(), bytes);
        src->remove_prefix(bytes);
        col.AppendDoubleBatch(doubles_scratch.data(), nulls_ptr, row_count, zm);
        break;
      }
      case ValueType::kVarChar:
      case ValueType::kBytes: {
        if (col_encoding == ColumnEncoding::kConstant) {
          uint32_t slen = 0;
          RETURN_IF_FAIL(ReadPod(src, &slen));
          if (src->size() < slen) {
            return StatusError(StatusCode::kCorrupt,
                               "truncated constant varchar in DataChunk frame");
          }
          const std::string_view sv = src->substr(0, slen);
          src->remove_prefix(slen);
          sv_scratch.assign(row_count, sv);
        } else if (col_encoding == ColumnEncoding::kDictionary) {
          uint16_t dict_size = 0;
          RETURN_IF_FAIL(ReadPod(src, &dict_size));
          if (dict_size == 0 || dict_size > kMaxDictEntries) {
            return StatusError(
                StatusCode::kCorrupt,
                "invalid dictionary size in varchar DataChunk frame");
          }
          if (src->size() <
              (static_cast<size_t>(dict_size) * sizeof(uint32_t)) + row_count) {
            return StatusError(
                StatusCode::kCorrupt,
                "truncated dictionary varchar column in DataChunk frame");
          }
          std::array<std::string_view, kMaxDictEntries> dict{};
          for (uint16_t i = 0; i < dict_size; ++i) {
            uint32_t slen = 0;
            RETURN_IF_FAIL(ReadPod(src, &slen));
            if (src->size() < slen) {
              return StatusError(
                  StatusCode::kCorrupt,
                  "truncated dictionary varchar entry in DataChunk frame");
            }
            dict[i] = src->substr(0, slen);
            src->remove_prefix(slen);
          }
          if (src->size() < row_count) {
            return StatusError(
                StatusCode::kCorrupt,
                "truncated dictionary varchar codes in DataChunk frame");
          }
          const auto* codes = reinterpret_cast<const uint8_t*>(src->data());
          src->remove_prefix(row_count);
          sv_scratch.resize(row_count);
          for (uint32_t r = 0; r < row_count; ++r) {
            if (nulls_ptr != nullptr && nulls_ptr[r] != 0) {
              sv_scratch[r] = {};
              continue;
            }
            const uint8_t code = codes[r];
            if (code >= dict_size) {
              return StatusError(
                  StatusCode::kCorrupt,
                  "out-of-range dictionary code in DataChunk frame");
            }
            sv_scratch[r] = dict[code];
          }
        } else if (col_encoding == ColumnEncoding::kRle) {
          uint32_t run_count = 0;
          RETURN_IF_FAIL(ReadPod(src, &run_count));
          if (run_count == 0 || run_count > row_count) {
            return StatusError(StatusCode::kCorrupt,
                               "invalid RLE run count in DataChunk frame");
          }
          if (src->size() <
              static_cast<size_t>(run_count) * (sizeof(uint32_t) * 2)) {
            return StatusError(
                StatusCode::kCorrupt,
                "truncated RLE varchar column in DataChunk frame");
          }
          sv_scratch.resize(row_count);
          uint64_t pos = 0;
          for (uint32_t i = 0; i < run_count; ++i) {
            uint32_t run_len = 0;
            uint32_t slen = 0;
            RETURN_IF_FAIL(ReadPod(src, &run_len));
            RETURN_IF_FAIL(ReadPod(src, &slen));
            if (run_len == 0 || pos + run_len > row_count ||
                src->size() < slen) {
              return StatusError(StatusCode::kCorrupt,
                                 "invalid RLE varchar run in DataChunk frame");
            }
            const std::string_view sv = src->substr(0, slen);
            src->remove_prefix(slen);
            std::fill_n(sv_scratch.data() + pos, run_len, sv);
            pos += run_len;
          }
          if (pos != row_count) {
            return StatusError(StatusCode::kCorrupt,
                               "RLE row count mismatch in DataChunk frame");
          }
        } else {
          // Every cell carries at least a 4-byte length prefix (null cells
          // encode a zero length), so the scratch cannot exceed the payload.
          if (static_cast<size_t>(row_count) * 4 > src->size()) {
            return StatusError(StatusCode::kCorrupt,
                               "truncated varchar column in DataChunk frame");
          }
          sv_scratch.resize(row_count);
          for (uint32_t r = 0; r < row_count; ++r) {
            uint32_t slen = 0;
            RETURN_IF_FAIL(ReadPod(src, &slen));
            if (src->size() < slen) {
              return StatusError(StatusCode::kCorrupt,
                                 "truncated varchar cell in DataChunk frame");
            }
            sv_scratch[r] = src->substr(0, slen);
            src->remove_prefix(slen);
          }
        }
        if (vt == ValueType::kBytes) {
          for (uint32_t r = 0; r < row_count; ++r) {
            const Value v = (nulls_ptr != nullptr && nulls_ptr[r] != 0)
                                ? Value()
                                : Value::Bytes(sv_scratch[r]);
            col.Append(v);
            zm->Add(v);
          }
        } else {
          col.AppendStringViewBatch(sv_scratch.data(), nulls_ptr, row_count,
                                    zm);
        }
        break;
      }
      case ValueType::kArray:
      case ValueType::kStruct:
      case ValueType::kNumeric:
        return StatusError(StatusCode::kCorrupt,
                           "unexpected non-fallback nested column");
    }
  }

  chunk_out->CommitBatchAppend(row_count);
  if (has_positions != 0U) {
    for (uint32_t r = 0; r < row_count; ++r) {
      chunk_out->SetPositionAt(r, positions[r]);
    }
  }
  return Status::kSuccess;
}

Status DecodeDataChunkPayload(std::string_view* src, DataChunk* chunk_out) {
  return RunAllocSafe(
      [&]() { return DecodeDataChunkPayloadImpl(src, chunk_out); },
      "DecodeDataChunk out of memory", StatusCode::kTooBigData);
}

// Upper-bound estimate of the `EncodeDataChunk` bytes contributed by one row
// (per-row null-mask byte, fixed cell widths, varchar length prefixes,
// fallback Value payloads, and the position block).  Overestimating is safe:
// `WriteRowRange` re-splits on the actual encoded size.
size_t EstimateEncodedRowBytes(const DataChunk& chunk, size_t r) {
  size_t bytes = RowPosition::Size();
  for (size_t c = 0; c < chunk.ColumnCount(); ++c) {
    const ColumnVector& col = chunk.ColumnAt(c);
    if (col.IsHeterogeneous() || col.Type() == ValueType::kArray ||
        col.Type() == ValueType::kStruct || col.Type() == ValueType::kNumeric) {
      bytes += EstimateValueMemoryBytes(col.ValueAt(r)) + 16;
      continue;
    }
    bytes += 1;
    switch (col.Type()) {
      case ValueType::kInt64:
      case ValueType::kDate:
      case ValueType::kDouble:
        bytes += 8;
        break;
      case ValueType::kVarChar:
      case ValueType::kBytes:
        bytes += 4 + (col.IsNull(r) ? 0 : col.StringData()[r].size());
        break;
      case ValueType::kNull:
      case ValueType::kArray:
      case ValueType::kStruct:
      case ValueType::kNumeric:
        break;
    }
  }
  return bytes;
}

// Encodes rows [begin, end) of `chunk` and writes them as one frame; when the
// encoded payload exceeds `max_frame_bytes` the range is split iteratively
// using an explicit stack to prevent stack overflow.
Status WriteRowRange(SpillSegmentWriter* writer, const DataChunk& chunk,
                     size_t init_begin, size_t init_end, size_t max_frame_bytes,
                     std::string* buf) {
  struct PendingRange {
    size_t begin;
    size_t end;
  };
  std::vector<PendingRange> stack;
  stack.push_back(PendingRange{init_begin, init_end});
  while (!stack.empty()) {
    const PendingRange range = stack.back();
    stack.pop_back();
    RETURN_IF_FAIL(Transaction::CheckThreadStatementTimeout());
    buf->clear();
    buf->resize(sizeof(uint32_t));
    const DataChunk* payload = nullptr;
    DataChunk sub;
    if (range.begin == 0 && range.end == chunk.Size()) {
      payload = &chunk;
    } else {
      for (size_t r = range.begin; r < range.end; ++r) {
        sub.AppendFrom(chunk, r);
      }
      payload = &sub;
    }
    RETURN_IF_FAIL(EncodeDataChunk(*payload, buf));
    const size_t payload_bytes = buf->size() - sizeof(uint32_t);
    if (max_frame_bytes != 0 && payload_bytes > max_frame_bytes &&
        range.end - range.begin > 1) {
      const size_t mid = range.begin + ((range.end - range.begin) / 2);
      // Push right half first so left half writes in original row order.
      stack.push_back(PendingRange{mid, range.end});
      stack.push_back(PendingRange{range.begin, mid});
      continue;
    }
    if (payload_bytes > std::numeric_limits<uint32_t>::max()) {
      return StatusError(StatusCode::kTooBigData,
                         "DataChunk spill frame exceeds uint32_t");
    }
    const auto frame_len = static_cast<uint32_t>(payload_bytes);
    std::memcpy(buf->data(), &frame_len, sizeof(uint32_t));
    RETURN_IF_FAIL(writer->Write(buf->data(), buf->size()));
  }
  return Status::kSuccess;
}

Status WriteDataChunkImpl(SpillSegmentWriter* writer, const DataChunk& chunk,
                          std::string* scratch_buffer, size_t max_frame_bytes) {
  if (writer == nullptr) {
    return StatusError(StatusCode::kInvalidArgument,
                       "null writer in WriteDataChunk");
  }
  RETURN_IF_FAIL(ValidateChunkColumns(chunk));
  std::string local;
  std::string* buf = (scratch_buffer != nullptr) ? scratch_buffer : &local;
  if (chunk.Size() <= kMaxFrameRows &&
      (max_frame_bytes == 0 || chunk.Size() <= 1)) {
    return WriteRowRange(writer, chunk, 0, chunk.Size(), max_frame_bytes, buf);
  }
  for (size_t begin = 0; begin < chunk.Size();) {
    RETURN_IF_FAIL(Transaction::CheckThreadStatementTimeout());
    const size_t row_limit =
        begin + std::min<size_t>(kMaxFrameRows, chunk.Size() - begin);
    size_t end = row_limit;
    if (max_frame_bytes != 0) {
      // Pack rows against the estimated size and split again if the encoded
      // size exceeds the cap. Always allow at least one row.
      end = begin;
      size_t acc = 0;
      const size_t row_budget =
          max_frame_bytes - std::min(max_frame_bytes, size_t{64});
      while (end < row_limit) {
        const size_t row_bytes = EstimateEncodedRowBytes(chunk, end);
        // Leave 64B headroom for the frame/column headers; `WriteRowRange`
        // re-verifies the encoded size and re-splits on any misestimate.
        if (end > begin && row_bytes > row_budget - std::min(acc, row_budget)) {
          break;
        }
        acc += row_bytes;
        ++end;
      }
    }
    RETURN_IF_FAIL(
        WriteRowRange(writer, chunk, begin, end, max_frame_bytes, buf));
    begin = end;
  }
  return Status::kSuccess;
}

}  // namespace

Status DecodeDataChunk(std::string_view* src, DataChunk* chunk_out) {
  if (src == nullptr || chunk_out == nullptr) {
    return StatusError(StatusCode::kInvalidArgument,
                       "null argument in DecodeDataChunk");
  }
  std::string_view remaining = *src;
  Status decoded = DecodeDataChunkPayload(&remaining, chunk_out);
  if (!decoded.ok()) {
    *chunk_out = DataChunk{};
    return decoded;
  }
  *src = remaining;
  return Status::kSuccess;
}

// Spill frames carry only a length header; no magic/version. Spill files are
// process-local temporaries, so format drift cannot mix readers/writers across
// binaries; corruption relies on the payload decoder's own end checks.
Status WriteDataChunk(SpillSegmentWriter* writer, const DataChunk& chunk,
                      std::string* scratch_buffer, size_t max_frame_bytes) {
  return RunAllocSafe(
      [&]() {
        return WriteDataChunkImpl(writer, chunk, scratch_buffer,
                                  max_frame_bytes);
      },
      "WriteDataChunk out of memory", StatusCode::kTooBigData);
}

StatusOr<bool> ReadDataChunk(SpillSegmentReader* reader, DataChunk* chunk_out,
                             std::string* scratch_buffer) {
  if (reader == nullptr || chunk_out == nullptr) {
    return StatusError(StatusCode::kInvalidArgument,
                       "null argument in ReadDataChunk");
  }
  RETURN_IF_FAIL(Transaction::CheckThreadStatementTimeout());
  RETURN_IF_FAIL(reader->Open());
  if (reader->Eof()) {
    return false;
  }
  uint32_t frame_bytes = 0;
  RETURN_IF_FAIL(reader->ReadPod(&frame_bytes));
  if (frame_bytes == 0) {
    // The writer always emits at least the 4-byte frame header plus an
    // encoded chunk, so a zero length means a corrupt spill image. Report it
    // here instead of letting DecodeDataChunk fail with a generic corrupt
    // error on an empty view.
    return StatusError(StatusCode::kCorrupt,
                       "invalid zero-length DataChunk spill frame");
  }
  std::string local;
  std::string* buf = (scratch_buffer != nullptr) ? scratch_buffer : &local;
  if (frame_bytes > reader->Remaining()) {
    return StatusError(StatusCode::kCorrupt, "truncated DataChunk spill frame");
  }
  RETURN_IF_FAIL(RunAllocSafe(
      [&]() -> Status {
        buf->resize(frame_bytes);
        return Status::kSuccess;
      },
      "ReadDataChunk out of memory", StatusCode::kTooBigData));
  if (frame_bytes > 0) {
    RETURN_IF_FAIL(reader->ReadExact(buf->data(), frame_bytes));
  }
  std::string_view sv(*buf);
  RETURN_IF_FAIL(DecodeDataChunk(&sv, chunk_out));
  if (!sv.empty()) {
    *chunk_out = DataChunk{};
    return StatusError(StatusCode::kCorrupt,
                       "trailing unconsumed bytes in DataChunk spill frame");
  }
  return true;
}

}  // namespace tinylamb
