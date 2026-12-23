/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "executor/detail/ooc/chunk_codec.hpp"

#include <algorithm>
#include <array>
#include <bit>
#include <cstdint>
#include <cstring>
#include <limits>
#include <type_traits>
#include <vector>

#include "common/hash.hpp"
#include "common/platform/process.hpp"
#include "common/value_type.hpp"
#include "executor/detail/ooc/alloc_safe.hpp"
#include "executor/detail/ooc/tile_builder.hpp"
#include "executor/detail/query_memory.hpp"
#include "transaction/transaction.hpp"
#include "type/numeric.hpp"
#include "type/row_block_codec.hpp"
#include "type/value.hpp"

namespace tinylamb {
namespace {

static_assert(std::endian::native == std::endian::little,
              "chunk_codec requires little-endian byte order");

inline Status Corrupt(const char* msg) {
  return StatusError(StatusCode::kCorrupt, msg);
}
inline Status InvalidArg(const char* msg) {
  return StatusError(StatusCode::kInvalidArgument, msg);
}
inline Status TooBig(const char* msg) {
  return StatusError(StatusCode::kTooBigData, msg);
}

template <typename T>
void AppendPod(T val, std::string* dst) {
  dst->append(reinterpret_cast<const char*>(&val), sizeof(T));
}

void AppendRawBytes(const void* data, size_t bytes, std::string* dst) {
  if (bytes > 0) {
    const size_t off = dst->size();
    dst->resize(off + bytes);
    std::memcpy(dst->data() + off, data, bytes);
  }
}

template <typename T>
Status ReadPod(std::string_view* src, T* out) {
  if (src->size() < sizeof(T)) {
    return Corrupt("truncated DataChunk spill frame");
  }
  src->copy(reinterpret_cast<char*>(out), sizeof(T));
  src->remove_prefix(sizeof(T));
  return Status::kSuccess;
}

Status AppendLengthPrefixedSv(std::string_view sv, std::string* dst) {
  if (sv.size() > std::numeric_limits<uint32_t>::max()) {
    return TooBig("string exceeds 4GiB DataChunk spill limit");
  }
  const auto slen = static_cast<uint32_t>(sv.size());
  AppendPod(slen, dst);
  if (slen > 0) {
    dst->append(sv);
  }
  return Status::kSuccess;
}

Status ReadLengthPrefixedSv(std::string_view* src, std::string_view* out) {
  uint32_t slen = 0;
  RETURN_IF_FAIL(ReadPod(src, &slen));
  if (src->size() < slen) {
    return Corrupt("truncated varchar in DataChunk frame");
  }
  *out = src->substr(0, slen);
  src->remove_prefix(slen);
  return Status::kSuccess;
}

constexpr uint8_t kFlagUnsigned = 1U << 0;
constexpr uint8_t kFlagHeterogeneous = 1U << 1;
constexpr uint8_t kFlagFallbackValues = 1U << 2;
constexpr uint8_t kFlagHasNulls = 1U << 3;
// Bits 4 and 7 encode ColumnEncoding (00 = flat); bits 5..6 hold collation.

[[nodiscard]] constexpr size_t NullBitmapBytes(uint32_t row_count) noexcept {
  return (static_cast<size_t>(row_count) + 7U) >> 3U;
}

[[nodiscard]] constexpr uint8_t TailByteMask(uint32_t row_count) noexcept {
  const unsigned rem = row_count & 7U;
  return rem == 0 ? uint8_t{0xFFU} : static_cast<uint8_t>((1U << rem) - 1U);
}

[[nodiscard]] constexpr uint64_t TailWordMask(uint32_t row_count) noexcept {
  const unsigned rem = row_count & 63U;
  return rem == 0 ? ~uint64_t{0} : ((uint64_t{1} << rem) - 1ULL);
}

[[nodiscard]] inline bool IsNullBit(const uint8_t* bm, uint32_t r) noexcept {
  return bm != nullptr && ((bm[r >> 3U] >> (r & 7U)) & 1U) != 0U;
}

void AppendNullBitmapFromWords(const uint64_t* words, uint32_t row_count,
                               std::string* dst) {
  const size_t nbytes = NullBitmapBytes(row_count);
  if (nbytes == 0) {
    return;
  }
  const size_t off = dst->size();
  dst->resize(off + nbytes);
  std::memcpy(dst->data() + off, words, nbytes);
  (*dst)[off + nbytes - 1] = static_cast<char>(
      static_cast<uint8_t>((*dst)[off + nbytes - 1]) & TailByteMask(row_count));
}

Status ReadNullBitmapBytes(std::string_view* src, uint32_t row_count,
                           const uint8_t** bytes_out) {
  const size_t nbytes = NullBitmapBytes(row_count);
  if (src->size() < nbytes) {
    return Corrupt("truncated null bitmap in DataChunk frame");
  }
  const auto* ptr = reinterpret_cast<const uint8_t*>(src->data());
  if (nbytes > 0 &&
      (ptr[nbytes - 1] & static_cast<uint8_t>(~TailByteMask(row_count))) != 0) {
    return Corrupt("non-zero padding bits in null bitmap");
  }
  *bytes_out = ptr;
  src->remove_prefix(nbytes);
  return Status::kSuccess;
}
constexpr uint8_t kFlagEncodingBit0 = 1U << 4;
constexpr unsigned kCollationShift = 5;
constexpr uint8_t kCollationMask = 0x03U;
constexpr uint8_t kFlagEncodingBit1 = 1U << 7;
constexpr uint32_t kMaxFrameRows = 1U << 16;
constexpr uint32_t kMinCompactRows = 4;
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

[[nodiscard]] inline uint64_t DictHash(int64_t v) noexcept {
  return HashInt64(v);
}

[[nodiscard]] inline uint64_t DictHash(std::string_view s) noexcept {
  return HashBytes64(s);
}

template <typename T>
struct DictBuilder {
  std::array<uint16_t, kDictHashSlots> table{};
  std::array<T, kMaxDictEntries> vals{};
  std::array<uint64_t, kMaxDictEntries> hashes{};
  uint16_t size{0};
  bool ok{true};

  DictBuilder() { table.fill(kDictEmptySlot); }

  bool Insert(T v, uint64_t h) {
    if (!ok) {
      return false;
    }
    size_t slot = static_cast<size_t>(h) & kDictHashMask;
    while (true) {
      const uint16_t entry = table[slot];
      if (entry == kDictEmptySlot) {
        if (size >= kMaxDictEntries) {
          ok = false;
          return false;
        }
        vals[size] = v;
        hashes[size] = h;
        table[slot] = size;
        ++size;
        return true;
      }
      if (hashes[entry] == h && vals[entry] == v) {
        return false;
      }
      slot = (slot + 1) & kDictHashMask;
    }
  }

  [[nodiscard]] uint8_t FindCode(T v, uint64_t h) const {
    size_t slot = static_cast<size_t>(h) & kDictHashMask;
    while (true) {
      const uint16_t entry = table[slot];
      if (hashes[entry] == h && vals[entry] == v) {
        return static_cast<uint8_t>(entry);
      }
      slot = (slot + 1) & kDictHashMask;
    }
  }
};

template <typename T>
struct ColumnPlan {
  ColumnEncoding encoding{ColumnEncoding::kFlat};
  T constant_val{};
  uint16_t dict_size{0};
  std::array<T, kMaxDictEntries> dict_vals{};
  std::vector<uint8_t> dict_codes;
  uint32_t run_count{0};
  bool use_for_bp{false};
  int64_t for_base{0};
  uint8_t for_bit_width{0};
};

template <typename T, typename GetVal>
void PopulateDictCodes(ColumnPlan<T>* plan, const DictBuilder<T>& dict,
                       const ColumnVector& col, uint32_t row_count,
                       bool any_null, GetVal get_val) {
  plan->encoding = ColumnEncoding::kDictionary;
  plan->dict_size = dict.size;
  plan->dict_vals = dict.vals;
  plan->dict_codes.resize(row_count);
  for (uint32_t r = 0; r < row_count; ++r) {
    if (any_null && col.IsNull(r)) {
      plan->dict_codes[r] = 0;
    } else {
      const T v = get_val(r);
      plan->dict_codes[r] = dict.FindCode(v, DictHash(v));
    }
  }
}

template <typename T, typename GetVal, typename FlatElemBytes>
ColumnPlan<T> AnalyzeColumnPlan(const ColumnVector& col, uint32_t row_count,
                                bool any_null, bool allow_for_bp,
                                GetVal get_val, FlatElemBytes flat_elem_bytes) {
  ColumnPlan<T> plan;
  if (row_count < kMinCompactRows) {
    return plan;
  }
  const bool is_unsigned = std::is_same_v<T, int64_t> &&
                           col.Type() == ValueType::kInt64 && col.IsUnsigned();

  bool has_non_null = false;
  bool is_constant = true;
  T const_val{}, run_val{};
  int64_t min_val = 0, max_val = 0;
  uint32_t runs = 0;
  size_t rle_bytes = sizeof(uint32_t);
  size_t flat_bytes = 0;
  DictBuilder<T> dict;
  size_t dict_payload_bytes = sizeof(uint16_t) + row_count;

  for (uint32_t r = 0; r < row_count; ++r) {
    if (any_null && col.IsNull(r)) {
      flat_bytes += flat_elem_bytes(T{});
      if (!has_non_null) {
        runs = 1;
      }
      continue;
    }
    const T v = get_val(r);
    const size_t eb = flat_elem_bytes(v);
    flat_bytes += eb;
    if (!has_non_null) {
      has_non_null = true;
      const_val = run_val = v;
      if constexpr (std::is_same_v<T, int64_t>) {
        min_val = max_val = v;
      }
      runs = std::max<uint32_t>(runs, 1);
      rle_bytes += sizeof(uint32_t) + eb;
    } else {
      if (v != const_val) {
        is_constant = false;
      }
      if constexpr (std::is_same_v<T, int64_t>) {
        if (is_unsigned) {
          min_val = static_cast<int64_t>(std::min(
              static_cast<uint64_t>(v), static_cast<uint64_t>(min_val)));
          max_val = static_cast<int64_t>(std::max(
              static_cast<uint64_t>(v), static_cast<uint64_t>(max_val)));
        } else {
          min_val = std::min(v, min_val);
          max_val = std::max(v, max_val);
        }
      }
      if (v != run_val) {
        run_val = v;
        ++runs;
        rle_bytes += sizeof(uint32_t) + eb;
      }
    }
    if (dict.Insert(v, DictHash(v))) {
      dict_payload_bytes += eb;
    }
  }

  if (is_constant) {
    const size_t const_bytes =
        has_non_null ? flat_elem_bytes(const_val) : flat_elem_bytes(T{});
    if constexpr (std::is_same_v<T, int64_t>) {
      plan.encoding = ColumnEncoding::kConstant;
      plan.constant_val = has_non_null ? const_val : 0;
    } else if (const_bytes < flat_bytes) {
      plan.encoding = ColumnEncoding::kConstant;
      plan.constant_val = has_non_null ? const_val : T{};
    }
    return plan;
  }

  const size_t threshold = (flat_bytes * 3) / 4;
  const size_t dict_bytes = (dict.ok && dict.size > 0)
                                ? dict_payload_bytes
                                : std::numeric_limits<size_t>::max();
  size_t for_bp_bytes = std::numeric_limits<size_t>::max();
  uint8_t for_bw = 0;
  if constexpr (std::is_same_v<T, int64_t>) {
    if (has_non_null && allow_for_bp) {
      const uint64_t span =
          static_cast<uint64_t>(max_val) - static_cast<uint64_t>(min_val);
      for_bw =
          span == 0 ? 0 : static_cast<uint8_t>(64 - std::countl_zero(span));
      if (for_bw >= 1 && for_bw <= 48) {
        const size_t packed_words =
            (static_cast<size_t>(row_count) * for_bw + 63U) / 64U;
        for_bp_bytes = sizeof(uint32_t) + sizeof(int64_t) + sizeof(uint8_t) +
                       (packed_words * sizeof(uint64_t));
      }
    }
  }

  const size_t best = std::min({rle_bytes, dict_bytes, for_bp_bytes});
  if (best >= threshold) {
    return plan;
  }
  if constexpr (std::is_same_v<T, int64_t>) {
    if (for_bp_bytes == best) {
      plan.encoding = ColumnEncoding::kRle;
      plan.use_for_bp = true;
      plan.for_base = min_val;
      plan.for_bit_width = for_bw;
      return plan;
    }
  }
  if (rle_bytes == best) {
    plan.encoding = ColumnEncoding::kRle;
    plan.run_count = runs;
  } else if (dict_bytes == best) {
    PopulateDictCodes(&plan, dict, col, row_count, any_null, get_val);
  }
  return plan;
}

bool IsNestedOrHetero(const ColumnVector& col) noexcept {
  const ValueType vt = col.Type();
  if (col.IsHeterogeneous() || vt == ValueType::kArray ||
      vt == ValueType::kStruct || vt == ValueType::kInterval) {
    return true;
  }
  return vt == ValueType::kNumeric &&
         col.GetDecimalLayout() == DecimalLayout::kNone;
}

Status ValidateChunkColumns(const DataChunk& chunk) {
  if (chunk.HasSelection()) {
    return InvalidArg("DataChunk spill input must materialize selection");
  }
  for (size_t i = 0; i < chunk.ColumnCount(); ++i) {
    const ColumnVector& col = chunk.ColumnAt(i);
    const ValueType vt = col.Type();
    const bool bad_width =
        col.Size() != chunk.Size() ||
        (!col.IsHeterogeneous() &&
         (((vt == ValueType::kVarChar || vt == ValueType::kBytes) &&
           col.StringData().size() != chunk.Size()) ||
          ((vt == ValueType::kInt64 || vt == ValueType::kDate ||
            vt == ValueType::kTime) &&
           col.IntegerData().size() != chunk.Size()) ||
          ((vt == ValueType::kTimestamp || vt == ValueType::kDatetime) &&
           col.TimestampData().size() != chunk.Size()) ||
          (vt == ValueType::kInterval && !col.IsConstant() &&
           col.NestedData().size() != chunk.Size()) ||
          (vt == ValueType::kDouble &&
           col.DoubleData().size() != chunk.Size()) ||
          (vt == ValueType::kNumeric &&
           ((col.GetDecimalLayout() == DecimalLayout::kDec64 &&
             col.IntegerData().size() != chunk.Size()) ||
            (col.GetDecimalLayout() == DecimalLayout::kDec128 &&
             col.Decimal128Data().size() != chunk.Size())))));
    if (bad_width) {
      return InvalidArg("inconsistent column width in DataChunk spill input");
    }
  }
  return Status::kSuccess;
}

template <typename T, typename GetVal, typename EmitRun>
Status EncodeRleColumn(const ColumnVector& col, uint32_t row_count,
                       bool any_null, uint32_t run_count, GetVal get_val,
                       EmitRun emit_run, std::string* dst) {
  AppendPod(run_count, dst);
  T cur_val{};
  for (uint32_t r = 0; r < row_count; ++r) {
    if (!any_null || !col.IsNull(r)) {
      cur_val = get_val(r);
      break;
    }
  }
  uint32_t cur_len = 0;
  for (uint32_t r = 0; r < row_count; ++r) {
    const T v = (any_null && col.IsNull(r)) ? cur_val : get_val(r);
    if (v == cur_val) {
      ++cur_len;
    } else {
      RETURN_IF_FAIL(emit_run(cur_len, cur_val));
      cur_val = v;
      cur_len = 1;
    }
  }
  return emit_run(cur_len, cur_val);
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
      const std::string ser = chunk.PositionAt(r).Serialize();
      std::memcpy(dst->data() + pos_off +
                      (static_cast<size_t>(r) * RowPosition::Size()),
                  ser.data(), RowPosition::Size());
    }
  }

  const bool allow_for_bp = !platform::EnvTruthy("TINYLAMB_DISABLE_OOC_FOR_BP");
  for (uint32_t c = 0; c < col_count; ++c) {
    const ColumnVector& col = chunk.ColumnAt(c);
    const ValueType vt = col.Type();
    const Collation coll = col.ColumnCollation();
    const bool use_fallback =
        IsNestedOrHetero(col) ||
        (vt == ValueType::kVarChar && coll != Collation::kNone);

    bool any_null = false;
    if (!use_fallback && row_count > 0) {
      const auto& nb = col.NullBitmap();
      const size_t need_words = TileNullWords(row_count);
      const size_t check_words = std::min(nb.size(), need_words);
      for (size_t w = 0; w < check_words; ++w) {
        const uint64_t word =
            (w + 1 == need_words) ? (nb[w] & TailWordMask(row_count)) : nb[w];
        if (word != 0) {
          any_null = true;
          break;
        }
      }
      if (!any_null && nb.size() < need_words && col.IsConstant()) {
        any_null = col.IsNull(0);
      }
    }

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

    ColumnPlan<int64_t> int_plan;
    ColumnPlan<std::string_view> str_plan;
    ColumnEncoding col_encoding = ColumnEncoding::kFlat;
    if (!use_fallback && row_count >= kMinCompactRows) {
      if (vt == ValueType::kInt64 || vt == ValueType::kDate ||
          vt == ValueType::kTime) {
        const int64_t* vals = col.IntegerData().data();
        int_plan = AnalyzeColumnPlan<int64_t>(
            col, row_count, any_null, allow_for_bp,
            [vals](uint32_t r) { return vals[r]; },
            [](int64_t) { return sizeof(int64_t); });
        col_encoding = int_plan.encoding;
      } else if (vt == ValueType::kVarChar || vt == ValueType::kBytes) {
        const auto& strs = col.StringData();
        str_plan = AnalyzeColumnPlan<std::string_view>(
            col, row_count, any_null, false,
            [&strs](uint32_t r) -> std::string_view { return strs[r]; },
            [](std::string_view sv) { return sizeof(uint32_t) + sv.size(); });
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
      const auto& nb = col.NullBitmap();
      if (nb.size() >= TileNullWords(row_count)) {
        AppendNullBitmapFromWords(nb.data(), row_count, dst);
      } else {
        const size_t nbytes = NullBitmapBytes(row_count);
        const size_t off = dst->size();
        dst->resize(off + nbytes, '\0');
        for (uint32_t r = 0; r < row_count; ++r) {
          if (col.IsNull(r)) {
            (*dst)[off + (r >> 3U)] = static_cast<char>(
                static_cast<uint8_t>((*dst)[off + (r >> 3U)]) |
                static_cast<uint8_t>(1U << (r & 7U)));
          }
        }
      }
    }

    switch (vt) {
      case ValueType::kNull:
        break;
      case ValueType::kInt64:
      case ValueType::kDate:
      case ValueType::kTime: {
        const int64_t* vals = col.IntegerData().data();
        if (col_encoding == ColumnEncoding::kConstant) {
          AppendPod(int_plan.constant_val, dst);
        } else if (col_encoding == ColumnEncoding::kDictionary) {
          AppendPod(int_plan.dict_size, dst);
          AppendRawBytes(
              int_plan.dict_vals.data(),
              static_cast<size_t>(int_plan.dict_size) * sizeof(int64_t), dst);
          AppendRawBytes(int_plan.dict_codes.data(), row_count, dst);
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
          RETURN_IF_FAIL(EncodeRleColumn<int64_t>(
              col, row_count, any_null, int_plan.run_count,
              [vals](uint32_t r) { return vals[r]; },
              [dst](uint32_t len, int64_t v) {
                AppendPod(len, dst);
                AppendPod(v, dst);
                return Status::kSuccess;
              },
              dst));
        } else {
          AppendRawBytes(vals, static_cast<size_t>(row_count) * sizeof(int64_t),
                         dst);
        }
        break;
      }
      case ValueType::kDouble:
        AppendRawBytes(col.DoubleData().data(),
                       static_cast<size_t>(row_count) * sizeof(double), dst);
        break;
      case ValueType::kVarChar:
      case ValueType::kBytes: {
        const auto& strs = col.StringData();
        if (col_encoding == ColumnEncoding::kConstant) {
          RETURN_IF_FAIL(AppendLengthPrefixedSv(str_plan.constant_val, dst));
        } else if (col_encoding == ColumnEncoding::kDictionary) {
          AppendPod(str_plan.dict_size, dst);
          for (uint16_t i = 0; i < str_plan.dict_size; ++i) {
            RETURN_IF_FAIL(AppendLengthPrefixedSv(str_plan.dict_vals[i], dst));
          }
          AppendRawBytes(str_plan.dict_codes.data(), row_count, dst);
        } else if (col_encoding == ColumnEncoding::kRle) {
          RETURN_IF_FAIL(EncodeRleColumn<std::string_view>(
              col, row_count, any_null, str_plan.run_count,
              [&strs](uint32_t r) -> std::string_view { return strs[r]; },
              [dst](uint32_t len, std::string_view sv) {
                AppendPod(len, dst);
                return AppendLengthPrefixedSv(sv, dst);
              },
              dst));
        } else {
          for (uint32_t r = 0; r < row_count; ++r) {
            if (any_null && col.IsNull(r)) {
              AppendPod(uint32_t{0}, dst);
            } else {
              RETURN_IF_FAIL(AppendLengthPrefixedSv(strs[r], dst));
            }
          }
        }
        break;
      }
      case ValueType::kNumeric: {
        const DecimalLayout dl = col.GetDecimalLayout();
        const uint8_t scale = col.DecimalScale();
        if ((dl != DecimalLayout::kDec64 && dl != DecimalLayout::kDec128) ||
            scale > Numeric128::kMaxNumericScale) {
          return InvalidArg("invalid packed decimal layout in spill input");
        }
        AppendPod(static_cast<uint8_t>(dl), dst);
        AppendPod(scale, dst);
        if (dl == DecimalLayout::kDec64) {
          AppendRawBytes(col.IntegerData().data(),
                         static_cast<size_t>(row_count) * sizeof(int64_t), dst);
        } else {
          AppendRawBytes(
              col.Decimal128Data().data(),
              static_cast<size_t>(row_count) * sizeof(Decimal128Bits), dst);
        }
        break;
      }
      case ValueType::kTimestamp:
      case ValueType::kDatetime: {
        const TimestampValue* vals = col.TimestampData().data();
        const size_t off = dst->size();
        dst->resize(
            off + (static_cast<size_t>(row_count) * kTimestampSerializedSize));
        char* out = dst->data() + off;
        for (uint32_t r = 0; r < row_count; ++r) {
          int64_t seconds = 0;
          int32_t nanos = 0;
          if (!any_null || !col.IsNull(r)) {
            if (!vals[r].IsValid()) {
              return InvalidArg(vt == ValueType::kTimestamp
                                    ? "out-of-range TIMESTAMP in spill input"
                                    : "out-of-range DATETIME in spill input");
            }
            seconds = vals[r].seconds;
            nanos = vals[r].nanos;
          }
          std::memcpy(out, &seconds, sizeof(seconds));
          std::memcpy(out + sizeof(seconds), &nanos, sizeof(nanos));
          out += kTimestampSerializedSize;
        }
        break;
      }
      case ValueType::kArray:
      case ValueType::kStruct:
      case ValueType::kInterval:
        break;
    }
  }
  return Status::kSuccess;
}

Status ValidateIntLikeRange(ValueType vt, int64_t val) {
  if (vt == ValueType::kDate) {
    if (Value::DateFromDays(val).DateDays() != val) {
      return Corrupt("out-of-range DATE in DataChunk frame");
    }
  } else if (vt == ValueType::kTime) {
    if (!IsValidTimeNanos(val)) {
      return Corrupt("out-of-range TIME in DataChunk frame");
    }
  }
  return Status::kSuccess;
}

template <typename T, typename ReadDictEntries>
Status DecodeDictionaryColumn(std::string_view* src, uint32_t row_count,
                              const uint8_t* nulls_ptr, T null_val,
                              std::vector<T>* out,
                              ReadDictEntries read_entries) {
  uint16_t dict_size = 0;
  RETURN_IF_FAIL(ReadPod(src, &dict_size));
  if (dict_size == 0 || dict_size > kMaxDictEntries) {
    return Corrupt("invalid dictionary size in DataChunk frame");
  }
  std::array<T, kMaxDictEntries> dict{};
  RETURN_IF_FAIL(read_entries(dict_size, &dict));
  if (src->size() < row_count) {
    return Corrupt("truncated dictionary codes in DataChunk frame");
  }
  const auto* codes = reinterpret_cast<const uint8_t*>(src->data());
  src->remove_prefix(row_count);
  out->resize(row_count);
  for (uint32_t r = 0; r < row_count; ++r) {
    if (nulls_ptr != nullptr && nulls_ptr[r] != 0) {
      (*out)[r] = null_val;
      continue;
    }
    if (codes[r] >= dict_size) {
      return Corrupt("out-of-range dictionary code in DataChunk frame");
    }
    (*out)[r] = dict[codes[r]];
  }
  return Status::kSuccess;
}

template <typename T, typename ReadVal>
Status DecodeRleColumn(std::string_view* src, uint32_t row_count,
                       uint32_t run_count, std::vector<T>* out,
                       ReadVal read_val) {
  if (run_count == 0 || run_count > row_count) {
    return Corrupt("invalid RLE run count in DataChunk frame");
  }
  out->resize(row_count);
  uint64_t pos = 0;
  for (uint32_t i = 0; i < run_count; ++i) {
    uint32_t run_len = 0;
    RETURN_IF_FAIL(ReadPod(src, &run_len));
    T val{};
    RETURN_IF_FAIL(read_val(&val));
    if (run_len == 0 || pos + run_len > row_count) {
      return Corrupt("invalid RLE run length in DataChunk frame");
    }
    std::fill_n(out->data() + pos, run_len, val);
    pos += run_len;
  }
  if (pos != row_count) {
    return Corrupt("RLE row count mismatch in DataChunk frame");
  }
  return Status::kSuccess;
}

template <typename T>
Status ReadRawPodArray(std::string_view* src, uint32_t count,
                       std::vector<T>* out, const char* err_msg) {
  const size_t bytes = static_cast<size_t>(count) * sizeof(T);
  if (src->size() < bytes) {
    return Corrupt(err_msg);
  }
  out->resize(count);
  if (bytes > 0) {
    src->copy(reinterpret_cast<char*>(out->data()), bytes);
  }
  src->remove_prefix(bytes);
  return Status::kSuccess;
}

template <typename T, typename ReadVal>
Status DecodeRleColumnChecked(std::string_view* src, uint32_t row_count,
                              uint32_t run_count, size_t min_bytes,
                              std::vector<T>* out, ReadVal read_val,
                              const char* trunc_msg) {
  if (run_count == 0 || run_count > row_count) {
    return Corrupt("invalid RLE run count in DataChunk frame");
  }
  if (src->size() < min_bytes) {
    return Corrupt(trunc_msg);
  }
  return DecodeRleColumn<T>(src, row_count, run_count, out, read_val);
}

Status DecodeForBitPackedInts(std::string_view* src, uint32_t row_count,
                              ValueType vt, const uint8_t* nulls_ptr,
                              std::vector<int64_t>* out) {
  int64_t base_val = 0;
  uint8_t bw = 0;
  RETURN_IF_FAIL(ReadPod(src, &base_val));
  RETURN_IF_FAIL(ReadPod(src, &bw));
  if (bw < 1 || bw > 48) {
    return Corrupt("invalid FOR bit width in DataChunk frame");
  }
  const size_t packed_words = (static_cast<size_t>(row_count) * bw + 63U) / 64U;
  const size_t packed_bytes = packed_words * sizeof(uint64_t);
  if (src->size() < packed_bytes) {
    return Corrupt("truncated FOR bit-packed column in DataChunk frame");
  }
  const char* packed = src->data();
  src->remove_prefix(packed_bytes);
  out->resize(row_count);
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
    if ((vt == ValueType::kDate || vt == ValueType::kTime) &&
        (nulls_ptr == nullptr || nulls_ptr[r] == 0)) {
      RETURN_IF_FAIL(ValidateIntLikeRange(vt, val));
    }
    (*out)[r] = val;
  }
  return Status::kSuccess;
}

Status DecodeDataChunkPayloadImpl(std::string_view* src, DataChunk* chunk_out,
                                  const ChunkDecodeOptions& options) {
  uint32_t row_count = 0;
  uint32_t col_count = 0;
  uint8_t has_positions = 0;
  RETURN_IF_FAIL(ReadPod(src, &row_count));
  RETURN_IF_FAIL(ReadPod(src, &col_count));
  RETURN_IF_FAIL(ReadPod(src, &has_positions));

  constexpr size_t kColumnHeaderBytes = 2;
  if (col_count > src->size() / kColumnHeaderBytes) {
    return Corrupt("col_count exceeds DataChunk frame payload");
  }
  if (row_count > kMaxFrameRows) {
    return Corrupt("row_count exceeds DataChunk frame limit");
  }
  if (has_positions > 1) {
    return Corrupt("invalid RowPositions flag in DataChunk frame");
  }

  // Compressed sizes do not bound the number of materialized cells. Use
  // division before multiplication so malformed dimensions cannot wrap.
  const bool bounded = options.max_decoded_bytes || options.charge;
  size_t remaining = options.max_decoded_bytes
                         ? options.max_decoded_bytes
                         : std::numeric_limits<size_t>::max();
  auto consume = [&](size_t n) {
    if (n > remaining || (options.charge && !options.charge->TryAdd(n)))
      return false;
    remaining -= n;
    return true;
  };
  if (bounded) {
    const size_t positions_bytes = row_count * sizeof(RowPosition);
    const size_t column_bytes =
        sizeof(ColumnVector) + sizeof(ZoneMap) + row_count * sizeof(Value);
    if (positions_bytes > remaining ||
        col_count > (remaining - positions_bytes) / column_bytes)
      return Status::kMemoryLimitExceeded;
    if (!consume(positions_bytes + col_count * column_bytes))
      return Status::kMemoryLimitExceeded;
  }

  std::vector<RowPosition> positions;
  if (has_positions != 0 && row_count > 0) {
    const size_t pos_bytes =
        static_cast<size_t>(row_count) * RowPosition::Size();
    const size_t header_bytes =
        static_cast<size_t>(col_count) * kColumnHeaderBytes;
    if (src->size() - header_bytes < pos_bytes) {
      return Corrupt("truncated RowPositions in DataChunk frame");
    }
    positions.resize(row_count);
    for (uint32_t r = 0; r < row_count; ++r) {
      positions[r].Deserialize(src->data() +
                               (static_cast<size_t>(r) * RowPosition::Size()));
    }
    src->remove_prefix(pos_bytes);
  }

  chunk_out->Reset();
  chunk_out->Initialize(std::vector<ValueType>(col_count, ValueType::kNull), 0);

  std::vector<uint8_t> nulls_scratch;
  std::vector<int64_t> ints_scratch;
  std::vector<double> doubles_scratch;
  std::vector<Decimal128Bits> dec128_scratch;
  std::vector<TimestampValue> ts_scratch;
  std::vector<std::string_view> sv_scratch;

  for (uint32_t c = 0; c < col_count; ++c) {
    uint8_t raw_type = 0, flags = 0;
    RETURN_IF_FAIL(ReadPod(src, &raw_type));
    RETURN_IF_FAIL(ReadPod(src, &flags));
    if (raw_type > static_cast<uint8_t>(kMaxValueType)) {
      return Corrupt("invalid ValueType in DataChunk frame");
    }
    const auto vt = static_cast<ValueType>(raw_type);
    const bool is_unsigned = (flags & kFlagUnsigned) != 0;
    const bool is_hetero = (flags & kFlagHeterogeneous) != 0;
    const bool use_fallback = (flags & kFlagFallbackValues) != 0;
    const bool has_nulls = (flags & kFlagHasNulls) != 0;
    const ColumnEncoding col_encoding = DecodeColumnEncodingFlags(flags);

    if (col_encoding != ColumnEncoding::kFlat &&
        (use_fallback || row_count == 0 ||
         (vt != ValueType::kInt64 && vt != ValueType::kDate &&
          vt != ValueType::kTime && vt != ValueType::kVarChar &&
          vt != ValueType::kBytes))) {
      return Corrupt("invalid compact column encoding in DataChunk frame");
    }

    ColumnVector& col = chunk_out->ColumnAt(c);
    ZoneMap* zm =
        options.populate_zone_maps ? chunk_out->MutableZoneMapAt(c) : nullptr;
    const auto collation =
        static_cast<Collation>((flags >> kCollationShift) & kCollationMask);
    if (collation > Collation::kCaseInsensitive) {
      return Corrupt("invalid collation in DataChunk frame");
    }
    if (!is_hetero &&
        (vt == ValueType::kTimestamp || vt == ValueType::kDatetime ||
         vt == ValueType::kTime || vt == ValueType::kInterval) &&
        (is_unsigned || collation != Collation::kNone)) {
      return Corrupt("invalid flags on temporal column in DataChunk frame");
    }
    if (is_hetero) {
      col.SetAllowHeterogeneous(true);
    } else if (!col.RebindEmptyType(vt, is_unsigned, collation)) {
      return Corrupt("non-empty column in DataChunk frame");
    }

    if (row_count == 0) {
      continue;
    }
    if (use_fallback) {
      if (static_cast<size_t>(row_count) > src->size()) {
        return Corrupt("truncated fallback values in DataChunk frame");
      }
      for (uint32_t r = 0; r < row_count; ++r) {
        ASSIGN_OR_RETURN(
            Value, v,
            DecodeSpillValue(
                src, Value::kMaxArrayNestingDepth,
                {.max_memory_bytes = bounded ? remaining + sizeof(Value) : 0}));
        if (bounded) {
          const auto extra = EstimateValueMemoryBytes(v) - sizeof(Value);
          if (!consume(extra)) return Status::kMemoryLimitExceeded;
        }
        if (!is_hetero && !v.IsNull() &&
            (v.type != vt ||
             (vt == ValueType::kInt64 && v.IsUnsigned() != is_unsigned))) {
          return Corrupt("fallback value type mismatch in DataChunk frame");
        }
        col.Append(v);
        if (zm) zm->Add(v);
      }
      continue;
    }

    const uint8_t* nulls_ptr = nullptr;
    if (has_nulls) {
      const uint8_t* bm_bytes = nullptr;
      RETURN_IF_FAIL(ReadNullBitmapBytes(src, row_count, &bm_bytes));
      nulls_scratch.resize(row_count);
      for (uint32_t r = 0; r < row_count; ++r) {
        nulls_scratch[r] = IsNullBit(bm_bytes, r) ? uint8_t{1} : uint8_t{0};
      }
      nulls_ptr = nulls_scratch.data();
    }

    switch (vt) {
      case ValueType::kNull:
        col.AppendNullBatch(row_count, zm);
        break;
      case ValueType::kInt64:
      case ValueType::kDate:
      case ValueType::kTime: {
        const bool check_range =
            vt == ValueType::kDate || vt == ValueType::kTime;
        if (col_encoding == ColumnEncoding::kConstant) {
          int64_t val = 0;
          RETURN_IF_FAIL(ReadPod(src, &val));
          if (check_range) {
            RETURN_IF_FAIL(ValidateIntLikeRange(vt, val));
          }
          ints_scratch.assign(row_count, val);
        } else if (col_encoding == ColumnEncoding::kDictionary) {
          RETURN_IF_FAIL(DecodeDictionaryColumn<int64_t>(
              src, row_count, nulls_ptr, 0, &ints_scratch,
              [&](uint16_t dict_size,
                  std::array<int64_t, kMaxDictEntries>* dict) -> Status {
                const size_t dict_bytes =
                    static_cast<size_t>(dict_size) * sizeof(int64_t);
                if (src->size() < dict_bytes + row_count) {
                  return Corrupt(
                      "truncated dictionary integer column in DataChunk frame");
                }
                std::memcpy(dict->data(), src->data(), dict_bytes);
                src->remove_prefix(dict_bytes);
                if (check_range) {
                  for (uint16_t i = 0; i < dict_size; ++i) {
                    RETURN_IF_FAIL(ValidateIntLikeRange(vt, (*dict)[i]));
                  }
                }
                return Status::kSuccess;
              }));
        } else if (col_encoding == ColumnEncoding::kRle) {
          uint32_t run_count = 0;
          RETURN_IF_FAIL(ReadPod(src, &run_count));
          if (run_count == kForBitPackSentinel) {
            RETURN_IF_FAIL(DecodeForBitPackedInts(src, row_count, vt, nulls_ptr,
                                                  &ints_scratch));
          } else {
            RETURN_IF_FAIL(DecodeRleColumnChecked<int64_t>(
                src, row_count, run_count,
                static_cast<size_t>(run_count) *
                    (sizeof(uint32_t) + sizeof(int64_t)),
                &ints_scratch,
                [&](int64_t* val) -> Status {
                  RETURN_IF_FAIL(ReadPod(src, val));
                  return check_range ? ValidateIntLikeRange(vt, *val)
                                     : Status::kSuccess;
                },
                "truncated RLE integer column in DataChunk frame"));
          }
        } else {
          RETURN_IF_FAIL(
              ReadRawPodArray(src, row_count, &ints_scratch,
                              "truncated integer column in DataChunk frame"));
          if (check_range) {
            for (uint32_t r = 0; r < row_count; ++r) {
              if (nulls_ptr == nullptr || nulls_ptr[r] == 0) {
                RETURN_IF_FAIL(ValidateIntLikeRange(vt, ints_scratch[r]));
              }
            }
          }
        }
        col.AppendIntBatch(vt, is_unsigned, ints_scratch.data(), nulls_ptr,
                           row_count, zm);
        break;
      }
      case ValueType::kDouble: {
        RETURN_IF_FAIL(
            ReadRawPodArray(src, row_count, &doubles_scratch,
                            "truncated double column in DataChunk frame"));
        col.AppendDoubleBatch(doubles_scratch.data(), nulls_ptr, row_count, zm);
        break;
      }
      case ValueType::kVarChar:
      case ValueType::kBytes: {
        if (col_encoding == ColumnEncoding::kConstant) {
          std::string_view sv;
          RETURN_IF_FAIL(ReadLengthPrefixedSv(src, &sv));
          sv_scratch.assign(row_count, sv);
        } else if (col_encoding == ColumnEncoding::kDictionary) {
          RETURN_IF_FAIL(DecodeDictionaryColumn<std::string_view>(
              src, row_count, nulls_ptr, std::string_view{}, &sv_scratch,
              [&](uint16_t dict_size,
                  std::array<std::string_view, kMaxDictEntries>* dict)
                  -> Status {
                if (src->size() <
                    (static_cast<size_t>(dict_size) * sizeof(uint32_t)) +
                        row_count) {
                  return Corrupt(
                      "truncated dictionary varchar column in DataChunk frame");
                }
                for (uint16_t i = 0; i < dict_size; ++i) {
                  RETURN_IF_FAIL(ReadLengthPrefixedSv(src, &(*dict)[i]));
                }
                return Status::kSuccess;
              }));
        } else if (col_encoding == ColumnEncoding::kRle) {
          uint32_t run_count = 0;
          RETURN_IF_FAIL(ReadPod(src, &run_count));
          RETURN_IF_FAIL(DecodeRleColumnChecked<std::string_view>(
              src, row_count, run_count,
              static_cast<size_t>(run_count) * (sizeof(uint32_t) * 2),
              &sv_scratch,
              [&](std::string_view* sv) {
                return ReadLengthPrefixedSv(src, sv);
              },
              "truncated RLE varchar column in DataChunk frame"));
        } else {
          if (static_cast<size_t>(row_count) * 4 > src->size()) {
            return Corrupt("truncated varchar column in DataChunk frame");
          }
          sv_scratch.resize(row_count);
          for (uint32_t r = 0; r < row_count; ++r) {
            RETURN_IF_FAIL(ReadLengthPrefixedSv(src, &sv_scratch[r]));
          }
        }
        if (bounded) {
          size_t expanded = 0;
          for (const auto sv : sv_scratch) {
            if (sv.size() > remaining - expanded)
              return Status::kMemoryLimitExceeded;
            expanded += sv.size();
          }
          if (!consume(expanded)) return Status::kMemoryLimitExceeded;
        }
        if (vt == ValueType::kBytes) {
          for (uint32_t r = 0; r < row_count; ++r) {
            const Value v = (nulls_ptr != nullptr && nulls_ptr[r] != 0)
                                ? Value()
                                : Value::Bytes(sv_scratch[r]);
            col.Append(v);
            if (zm) zm->Add(v);
          }
        } else {
          col.AppendStringViewBatch(sv_scratch.data(), nulls_ptr, row_count,
                                    zm);
        }
        break;
      }
      case ValueType::kNumeric: {
        uint8_t raw_layout = 0;
        uint8_t scale = 0;
        RETURN_IF_FAIL(ReadPod(src, &raw_layout));
        RETURN_IF_FAIL(ReadPod(src, &scale));
        if (scale > Numeric128::kMaxNumericScale) {
          return Corrupt("invalid decimal scale in DataChunk frame");
        }
        if (raw_layout == static_cast<uint8_t>(DecimalLayout::kDec64)) {
          RETURN_IF_FAIL(
              ReadRawPodArray(src, row_count, &ints_scratch,
                              "truncated Decimal64 column in DataChunk frame"));
          for (uint32_t r = 0; r < row_count; ++r) {
            if ((nulls_ptr == nullptr || nulls_ptr[r] == 0) &&
                !IsValidDecimal64Unscaled(ints_scratch[r])) {
              return Corrupt("out-of-range Decimal64 in DataChunk frame");
            }
          }
          col.AppendDecimal64Batch(scale, ints_scratch.data(), nulls_ptr,
                                   row_count, zm);
        } else if (raw_layout == static_cast<uint8_t>(DecimalLayout::kDec128)) {
          RETURN_IF_FAIL(ReadRawPodArray(
              src, row_count, &dec128_scratch,
              "truncated Decimal128 column in DataChunk frame"));
          for (uint32_t r = 0; r < row_count; ++r) {
            if ((nulls_ptr == nullptr || nulls_ptr[r] == 0) &&
                !IsValidDecimal128Bits(dec128_scratch[r])) {
              return Corrupt("out-of-range Decimal128 in DataChunk frame");
            }
          }
          col.AppendDecimal128Batch(scale, dec128_scratch.data(), nulls_ptr,
                                    row_count, zm);
        } else {
          return Corrupt("invalid decimal layout in DataChunk frame");
        }
        break;
      }
      case ValueType::kTimestamp:
      case ValueType::kDatetime: {
        const size_t bytes =
            static_cast<size_t>(row_count) * kTimestampSerializedSize;
        if (src->size() < bytes) {
          return Corrupt("truncated temporal column in DataChunk frame");
        }
        ts_scratch.resize(row_count);
        const char* in = src->data();
        for (uint32_t r = 0; r < row_count; ++r) {
          if (nulls_ptr != nullptr && nulls_ptr[r] != 0) {
            ts_scratch[r] = TimestampValue{};
          } else {
            int64_t seconds = 0;
            int32_t nanos = 0;
            std::memcpy(&seconds, in, sizeof(seconds));
            std::memcpy(&nanos, in + sizeof(seconds), sizeof(nanos));
            const TimestampValue ts{
                .seconds = seconds, .nanos = nanos, .reserved = 0};
            if (!ts.IsValid()) {
              return Corrupt(vt == ValueType::kTimestamp
                                 ? "out-of-range TIMESTAMP in DataChunk frame"
                                 : "out-of-range DATETIME in DataChunk frame");
            }
            ts_scratch[r] = ts;
          }
          in += kTimestampSerializedSize;
        }
        src->remove_prefix(bytes);
        col.AppendTimestampBatch(vt, ts_scratch.data(), nulls_ptr, row_count,
                                 zm);
        break;
      }
      case ValueType::kArray:
      case ValueType::kStruct:
      case ValueType::kInterval:
        return Corrupt("unexpected non-fallback nested column");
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

size_t EstimateEncodedRowBytes(const DataChunk& chunk, size_t r) {
  r = chunk.MapRowIndex(r);
  size_t bytes = RowPosition::Size();
  for (size_t c = 0; c < chunk.ColumnCount(); ++c) {
    const ColumnVector& col = chunk.ColumnAt(c);
    if (IsNestedOrHetero(col)) {
      bytes += EstimateValueMemoryBytes(col.ValueAt(r)) + 16;
      continue;
    }
    bytes += 1;
    switch (col.Type()) {
      case ValueType::kInt64:
      case ValueType::kDate:
      case ValueType::kTime:
      case ValueType::kDouble:
        bytes += 8;
        break;
      case ValueType::kTimestamp:
      case ValueType::kDatetime:
        bytes += kTimestampSerializedSize;
        break;
      case ValueType::kVarChar:
      case ValueType::kBytes:
        bytes += 4 + (col.IsNull(r) ? 0 : col.StringViewAt(r).size());
        break;
      case ValueType::kNumeric:
        bytes += col.GetDecimalLayout() == DecimalLayout::kDec64
                     ? sizeof(int64_t)
                     : sizeof(Decimal128Bits);
        break;
      case ValueType::kNull:
      case ValueType::kArray:
      case ValueType::kStruct:
      case ValueType::kInterval:
        break;
    }
  }
  return bytes;
}

Status WriteRowRange(SpillSegmentWriter* writer, const DataChunk& chunk,
                     size_t init_begin, size_t init_end, size_t max_frame_bytes,
                     std::string* buf) {
  struct PendingRange {
    size_t begin;
    size_t end;
  };
  std::vector<PendingRange> stack{{.begin = init_begin, .end = init_end}};
  while (!stack.empty()) {
    const PendingRange range = stack.back();
    stack.pop_back();
    RETURN_IF_FAIL(Transaction::CheckThreadStatementTimeout());
    buf->clear();
    buf->resize(sizeof(uint32_t));
    const DataChunk* payload = &chunk;
    DataChunk sub;
    if (chunk.HasSelection() || range.begin != 0 || range.end != chunk.Size()) {
      sub.AppendSlice(chunk, range.begin, range.end - range.begin);
      payload = &sub;
    }
    RETURN_IF_FAIL(EncodeDataChunk(*payload, buf));
    const size_t payload_bytes = buf->size() - sizeof(uint32_t);
    if (max_frame_bytes != 0 && payload_bytes > max_frame_bytes &&
        range.end - range.begin > 1) {
      const size_t mid = range.begin + ((range.end - range.begin) / 2);
      stack.push_back(PendingRange{.begin = mid, .end = range.end});
      stack.push_back(PendingRange{.begin = range.begin, .end = mid});
      continue;
    }
    if (payload_bytes > std::numeric_limits<uint32_t>::max()) {
      return TooBig("DataChunk spill frame exceeds uint32_t");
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
    return InvalidArg("null writer in WriteDataChunk");
  }
  // Split by logical row size before gathering. The scratch chunk in
  // WriteRowRange holds at most one frame, even for repeated selections.
  if (chunk.HasSelection()) {
    for (size_t c = 0; c < chunk.ColumnCount(); ++c)
      if (chunk.ColumnAt(c).Size() != chunk.PhysicalSize())
        return InvalidArg("inconsistent column width in selected spill input");
  } else {
    RETURN_IF_FAIL(ValidateChunkColumns(chunk));
  }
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
      end = begin;
      size_t acc = 0;
      const size_t row_budget =
          max_frame_bytes - std::min(max_frame_bytes, size_t{64});
      while (end < row_limit) {
        const size_t row_bytes = EstimateEncodedRowBytes(chunk, end);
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

size_t EstimateChunkMemoryBytes(const DataChunk& chunk) noexcept {
  size_t total = sizeof(DataChunk) +
                 chunk.PhysicalSize() * sizeof(RowPosition) +
                 chunk.Selection().size_bytes();
  for (size_t c = 0; c < chunk.ColumnCount(); ++c) {
    const ColumnVector& col = chunk.ColumnAt(c);
    // A budget probe must not expand a constant or decode a dictionary.
    total += sizeof(ColumnVector);
    if (col.IsConstant()) {
      if (!col.NestedData().empty())
        total += EstimateValueMemoryBytes(col.NestedData().front());
      else if (col.GetDecimalLayout() == DecimalLayout::kDec128)
        total += sizeof(Decimal128Bits);
      else if (col.Type() == ValueType::kTimestamp ||
               col.Type() == ValueType::kDatetime)
        total += sizeof(TimestampValue);
      else if (col.Type() == ValueType::kVarChar ||
               col.Type() == ValueType::kBytes)
        total += sizeof(StringSlice) + col.StringViewAt(0).size();
      else
        total += sizeof(int64_t);
      continue;
    }
    total += col.NullBitmap().size() * sizeof(uint64_t);
    if (col.HasDictCodes()) {
      total += col.Size() + col.DictEntries().size() * sizeof(std::string);
      for (const auto& entry : col.DictEntries()) total += entry.size();
      continue;
    }
    if (IsNestedOrHetero(col)) {
      const auto& nested = col.NestedData();
      if (!col.IsHeterogeneous() && col.Type() == ValueType::kNumeric &&
          nested.empty()) {
        continue;
      }
      const size_t n = std::min(col.Size(), nested.size());
      for (size_t r = 0; r < n; ++r) {
        total +=
            col.IsNull(r) ? sizeof(Value) : EstimateValueMemoryBytes(nested[r]);
      }
      if (col.Size() > n) {
        total += (col.Size() - n) * sizeof(Value);
      }
      continue;
    }
    switch (col.Type()) {
      case ValueType::kInt64:
      case ValueType::kDate:
      case ValueType::kTime:
        total += col.IntegerData().size() * sizeof(int64_t);
        break;
      case ValueType::kTimestamp:
      case ValueType::kDatetime:
        total += col.TimestampData().size() * sizeof(TimestampValue);
        break;
      case ValueType::kDouble:
        total += col.DoubleData().size() * sizeof(double);
        break;
      case ValueType::kVarChar:
      case ValueType::kBytes:
        total += col.Size() * sizeof(std::string);
        for (size_t r = 0; r < col.Size(); ++r)
          total += col.StringViewAt(r).size();
        break;
      case ValueType::kNumeric:
        total += col.GetDecimalLayout() == DecimalLayout::kDec64
                     ? col.IntegerData().size() * sizeof(int64_t)
                     : col.Decimal128Data().size() * sizeof(Decimal128Bits);
        break;
      case ValueType::kNull:
      case ValueType::kArray:
      case ValueType::kStruct:
      case ValueType::kInterval:
        break;
    }
  }
  return total;
}

Status EncodeDataChunk(const DataChunk& chunk, std::string* dst) {
  if (dst == nullptr) {
    return InvalidArg("null dst in EncodeDataChunk");
  }
  if (chunk.Size() > kMaxFrameRows ||
      chunk.ColumnCount() > std::numeric_limits<uint32_t>::max()) {
    return TooBig("DataChunk dimensions exceed frame limit");
  }
  RETURN_IF_FAIL(ValidateChunkColumns(chunk));
  const size_t original_size = dst->size();
  const Status encoded =
      RunAllocSafe([&]() { return EncodeDataChunkPayloadImpl(chunk, dst); },
                   "EncodeDataChunk out of memory", StatusCode::kTooBigData);
  if (!encoded.ok()) {
    dst->resize(original_size);
  }
  return encoded;
}

Status DecodeDataChunk(std::string_view* src, DataChunk* chunk_out,
                       ChunkDecodeOptions options) {
  if (src == nullptr || chunk_out == nullptr) {
    return InvalidArg("null argument in DecodeDataChunk");
  }
  const auto initial = options.charge ? options.charge->Bytes() : 0;
  std::string_view remaining = *src;
  Status decoded = RunAllocSafe(
      [&]() {
        return DecodeDataChunkPayloadImpl(&remaining, chunk_out, options);
      },
      "DecodeDataChunk out of memory", StatusCode::kTooBigData);
  if (!decoded.ok()) {
    *chunk_out = DataChunk{};
    if (options.charge)
      options.charge->Release(options.charge->Bytes() - initial);
    return decoded;
  }
  *src = remaining;
  return Status::kSuccess;
}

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
    return InvalidArg("null argument in ReadDataChunk");
  }
  RETURN_IF_FAIL(Transaction::CheckThreadStatementTimeout());
  RETURN_IF_FAIL(reader->Open());
  if (reader->Eof()) {
    return false;
  }
  uint32_t frame_bytes = 0;
  RETURN_IF_FAIL(reader->ReadPod(&frame_bytes));
  if (frame_bytes == 0) {
    return Corrupt("invalid zero-length DataChunk spill frame");
  }
  if (frame_bytes > reader->Remaining()) {
    return Corrupt("truncated DataChunk spill frame");
  }
  std::string local;
  std::string* buf = (scratch_buffer != nullptr) ? scratch_buffer : &local;
  RETURN_IF_FAIL(RunAllocSafe(
      [&]() -> Status {
        buf->resize(frame_bytes);
        return Status::kSuccess;
      },
      "ReadDataChunk out of memory", StatusCode::kTooBigData));
  RETURN_IF_FAIL(reader->ReadExact(buf->data(), frame_bytes));
  std::string_view sv(*buf);
  RETURN_IF_FAIL(DecodeDataChunk(&sv, chunk_out));
  if (!sv.empty()) {
    *chunk_out = DataChunk{};
    return Corrupt("trailing unconsumed bytes in DataChunk spill frame");
  }
  return true;
}

namespace {

[[nodiscard]] inline size_t SatAdd(size_t a, size_t b) noexcept {
  return b > std::numeric_limits<size_t>::max() - a
             ? std::numeric_limits<size_t>::max()
             : a + b;
}

[[nodiscard]] size_t EstimateTileColumnExtraBytes(
    const TileColumnView& col) noexcept {
  const bool is_slice = col.phys_type.kind == PhysTypeKind::kSlice16;
  const bool is_boxed = col.phys_type.kind == PhysTypeKind::kBoxedValue;
  if (!is_slice && !is_boxed) {
    return 0;
  }
  auto add_elem = [&](size_t acc, const void* base, size_t idx) -> size_t {
    if (is_slice) {
      const StringSlice& sl = static_cast<const StringSlice*>(base)[idx];
      return sl.IsInlined() ? acc : SatAdd(acc, sl.length);
    }
    const size_t est =
        EstimateValueMemoryBytes(static_cast<const Value*>(base)[idx]);
    return est > sizeof(Value) ? SatAdd(acc, est - sizeof(Value)) : acc;
  };

  size_t extra = 0;
  switch (col.encoding) {
    case TileEncoding::kFlat:
      if (col.data == nullptr) return 0;
      for (uint32_t r = 0; r < col.phys_rows; ++r) {
        if (!col.IsNullPhysical(r)) {
          extra = add_elem(extra, col.data, r);
        }
      }
      return extra;
    case TileEncoding::kConst:
      if (col.const_is_null || col.data == nullptr || col.phys_rows == 0) {
        return 0;
      }
      return add_elem(0, col.data, 0);
    case TileEncoding::kDict:
      if (col.meta.dict.values == nullptr) return 0;
      for (uint32_t i = 0; i < col.meta.dict.dict_size; ++i) {
        extra = add_elem(extra, col.meta.dict.values, i);
      }
      return extra;
    case TileEncoding::kRle:
      if (col.data == nullptr) return 0;
      for (uint32_t i = 0; i < col.meta.rle.run_count; ++i) {
        if (!tile_detail::TestNullBit(col.meta.rle.run_null_bm, i)) {
          extra = add_elem(extra, col.data, i);
        }
      }
      return extra;
    case TileEncoding::kForBp:
    case TileEncoding::kRowRef:
      return 0;
  }
  return 0;
}

}  // namespace

size_t EstimateTileMemoryBytes(const TileView& tile) noexcept {
  size_t total = SatAdd(sizeof(TileView), tile.EstimateBytes());
  const size_t ncols = tile.ColumnCount();
  const size_t desc_bytes =
      ncols > std::numeric_limits<size_t>::max() / sizeof(TileColumnView)
          ? std::numeric_limits<size_t>::max()
          : ncols * sizeof(TileColumnView);
  total = SatAdd(total, desc_bytes);
  for (const TileColumnView& col : tile.Columns()) {
    total = SatAdd(total, EstimateTileColumnExtraBytes(col));
  }
  return total;
}

Status EncodeTile(const TileView& tile, std::string* dst) {
  if (dst == nullptr) {
    return InvalidArg("null dst in EncodeTile");
  }
  if (tile.Size() > kMaxFrameRows ||
      tile.ColumnCount() > std::numeric_limits<uint32_t>::max()) {
    return TooBig("TileView dimensions exceed frame limit");
  }
  DataChunk chunk;
  RETURN_IF_FAIL(MaterializeTileToDataChunk(tile, &chunk));
  return EncodeDataChunk(chunk, dst);
}

Status DecodeTile(std::string_view* src, TileArena& arena, TileView* tile_out,
                  ChunkDecodeOptions options) {
  if (src == nullptr || tile_out == nullptr) {
    return InvalidArg("null argument in DecodeTile");
  }
  QueryMemoryCharge* const charge = options.charge;
  const size_t initial_charge = charge != nullptr ? charge->Bytes() : 0;
  std::string_view remaining = *src;
  DataChunk chunk;
  Status st = DecodeDataChunk(&remaining, &chunk, options);
  if (!st.ok()) {
    tile_out->Reset();
    return st;
  }
  TileFromChunkOptions tv_opts;
  tv_opts.copy_indirect_payloads = true;
  tv_opts.preserve_positions = true;
  tv_opts.preserve_zone_maps = options.populate_zone_maps;
  tv_opts.preserve_selection = false;
  st = TileViewFromDataChunk(chunk, arena, tile_out, tv_opts);
  chunk = DataChunk{};
  if (!st.ok()) {
    tile_out->Reset();
    if (charge != nullptr && charge->Bytes() > initial_charge) {
      charge->Release(charge->Bytes() - initial_charge);
    }
    return st;
  }
  if (charge != nullptr &&
      arena.Billing() == TileArenaBilling::kGrantOrGlobal &&
      charge->Bytes() > initial_charge) {
    charge->Release(charge->Bytes() - initial_charge);
  }
  *src = remaining;
  return Status::kSuccess;
}

Status WriteTile(SpillSegmentWriter* writer, const TileView& tile,
                 std::string* scratch_buffer, size_t max_frame_bytes) {
  if (writer == nullptr) {
    return InvalidArg("null writer in WriteTile");
  }
  if (!tile.Valid()) {
    return InvalidArg("invalid TileView in WriteTile");
  }
  const uint32_t total = tile.Size();
  if (total <= kDefaultVectorSize) {
    DataChunk chunk;
    RETURN_IF_FAIL(MaterializeTileToDataChunk(tile, &chunk));
    return WriteDataChunk(writer, chunk, scratch_buffer, max_frame_bytes);
  }
  return RunAllocSafe(
      [&]() -> Status {
        std::array<uint32_t, kDefaultVectorSize> dense_sel{};
        DataChunk chunk;
        TileView window = tile;
        for (uint32_t begin = 0; begin < total;) {
          const uint32_t take =
              std::min<uint32_t>(total - begin, kDefaultVectorSize);
          if (tile.HasSelection()) {
            window.SetSelection(tile.SelectionData() + begin, take);
          } else {
            for (uint32_t i = 0; i < take; ++i) {
              dense_sel[i] = begin + i;
            }
            window.SetSelection(dense_sel.data(), take);
          }
          RETURN_IF_FAIL(MaterializeTileToDataChunk(window, &chunk));
          RETURN_IF_FAIL(
              WriteDataChunk(writer, chunk, scratch_buffer, max_frame_bytes));
          begin += take;
        }
        return Status::kSuccess;
      },
      "WriteTile out of memory", StatusCode::kTooBigData);
}

StatusOr<bool> ReadTile(SpillSegmentReader* reader, TileArena& arena,
                        TileView* tile_out, std::string* scratch_buffer,
                        ChunkDecodeOptions options) {
  if (reader == nullptr || tile_out == nullptr) {
    return InvalidArg("null argument in ReadTile");
  }
  RETURN_IF_FAIL(Transaction::CheckThreadStatementTimeout());
  RETURN_IF_FAIL(reader->Open());
  if (reader->Eof()) {
    tile_out->Reset();
    return false;
  }
  uint32_t frame_bytes = 0;
  RETURN_IF_FAIL(reader->ReadPod(&frame_bytes));
  if (frame_bytes == 0) {
    return Corrupt("invalid zero-length DataChunk spill frame");
  }
  if (frame_bytes > reader->Remaining()) {
    return Corrupt("truncated DataChunk spill frame");
  }
  std::string local;
  std::string* buf = (scratch_buffer != nullptr) ? scratch_buffer : &local;
  RETURN_IF_FAIL(RunAllocSafe(
      [&]() -> Status {
        buf->resize(frame_bytes);
        return Status::kSuccess;
      },
      "ReadTile out of memory", StatusCode::kTooBigData));
  RETURN_IF_FAIL(reader->ReadExact(buf->data(), frame_bytes));
  const TileArena::Watermark mark = arena.Mark();
  QueryMemoryCharge* const charge = options.charge;
  const size_t initial_charge = charge != nullptr ? charge->Bytes() : 0;
  std::string_view sv(*buf);
  RETURN_IF_FAIL(DecodeTile(&sv, arena, tile_out, options));
  if (!sv.empty()) {
    tile_out->Reset();
    arena.Rewind(mark);
    if (charge != nullptr && charge->Bytes() > initial_charge) {
      charge->Release(charge->Bytes() - initial_charge);
    }
    return Corrupt("trailing unconsumed bytes in DataChunk spill frame");
  }
  return true;
}

}  // namespace tinylamb
