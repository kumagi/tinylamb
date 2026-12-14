/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include <algorithm>
#include <array>
#include <atomic>
#include <bit>
#include <cctype>
#include <cerrno>
#include <chrono>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <exception>
#include <iterator>
#include <limits>
#include <memory>
#include <mutex>
#include <optional>
#include <span>
#include <stdexcept>
#include <string>
#include <thread>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>

#include "common/constants.hpp"
#include "common/exception_status.hpp"
#include "common/parallel_work.hpp"
#include "common/platform/process.hpp"
#include "common/platform/range_selection.hpp"
#include "common/query_parallelism.hpp"
#include "common/status_or.hpp"
#include "database/transaction_context.hpp"
#include "executor/detail/columnar_table.hpp"
#include "executor/detail/columnar_tlcs_fast_path.hpp"
#include "executor/detail/expression_eval.hpp"
#include "executor/detail/relation.hpp"
#include "executor/detail/scan_filter.hpp"
#include "executor/detail/scan_tuple_filter.hpp"
#include "executor/detail/subquery_runtime.hpp"
#include "executor/query_memory.hpp"
#include "expression/aggregate_expression.hpp"
#include "expression/binary_expression.hpp"
#include "expression/bytecode.hpp"
#include "expression/column_value.hpp"
#include "expression/constant_value.hpp"
#include "expression/expression.hpp"
#include "expression/function_call_expression.hpp"
#include "expression/in_expression.hpp"
#include "expression/jit.hpp"
#include "expression/parameter_slot.hpp"
#include "expression/pax_jit.hpp"
#include "expression/proto_text.hpp"
#include "expression/rewrite.hpp"
#include "expression/unary_expression.hpp"
#include "index/index_scan_iterator.hpp"
#include "table/full_scan_iterator.hpp"
#include "table/iterator.hpp"
#include "table/lstable_bridge.hpp"
#include "table/table.hpp"
#include "table/table_statistics.hpp"
#include "table/tlcs_compression.hpp"
#include "table/tlcs_file.hpp"
#include "type/column_name.hpp"
#include "type/date.hpp"
#include "type/schema.hpp"
#include "type/type.hpp"
#include "type/value.hpp"
#include "type/value_type.hpp"

namespace tinylamb::relational_detail {

namespace {

uint64_t ParsePaxJitMinRowsEnv(uint64_t fallback = 4096) {
  const char* env = ::tinylamb::platform::GetEnv("TINYLAMB_PAX_JIT_MIN_ROWS");
  if (env == nullptr || env[0] == '\0') {
    return fallback;
  }
  if (env[0] == '-' || env[0] == '+' ||
      std::isspace(static_cast<unsigned char>(env[0])) != 0) {
    return fallback;
  }
  char* end = nullptr;
  errno = 0;
  const unsigned long long parsed = std::strtoull(env, &end, 10);
  if (errno == ERANGE || end == env || *end != '\0') {
    return fallback;
  }
  return static_cast<uint64_t>(parsed);
}

int ParsePaxJitThreadsEnv(int fallback) {
  const char* env = ::tinylamb::platform::GetEnv("TINYLAMB_PAX_JIT_THREADS");
  if (env == nullptr || env[0] == '\0') {
    return fallback;
  }
  if (env[0] == '-' || env[0] == '+' ||
      std::isspace(static_cast<unsigned char>(env[0])) != 0) {
    return fallback;
  }
  char* end = nullptr;
  errno = 0;
  const unsigned long long parsed = std::strtoull(env, &end, 10);
  if (errno == ERANGE || end == env || *end != '\0' || parsed == 0 ||
      parsed >
          static_cast<unsigned long long>(std::numeric_limits<int>::max())) {
    return fallback;
  }
  return static_cast<int>(parsed);
}

// Tiny exact sets need no data-dependent bitset lookup. Comparing a small
// fixed batch lets the compiler vectorize the membership test; NULL checks
// and selection writes only visit matches.
uint32_t SelectTinyRuntimeKeys(const LSTableColumnBlock& col, uint32_t count,
                               const std::vector<int64_t>& keys,
                               const RuntimeFilterGroup& filter,
                               uint32_t* selection) {
  std::array<int64_t, 4> values{};
  size_t key_count = 0;
  // ExactKeys is an enclosure: another conjunct can still reject a key.
  for (int64_t key : keys) {
    if (!filter.Reject(key)) {
      values[key_count++] = key;
    }
  }
  if (key_count == 0) {
    return 0;
  }
  std::fill(values.begin() + key_count, values.end(), values[0]);
  const int64_t* cells = col.int_cells.data();
  uint32_t selected = 0;
  std::array<uint8_t, 64> hits{};
  for (uint32_t begin = 0; begin < count; begin += hits.size()) {
    const uint32_t n = std::min<uint32_t>(hits.size(), count - begin);
    for (uint32_t i = 0; i < n; ++i) {
      const int64_t v = cells[begin + i];
      hits[i] = static_cast<uint8_t>(v == values[0]) |
                static_cast<uint8_t>(v == values[1]) |
                static_cast<uint8_t>(v == values[2]) |
                static_cast<uint8_t>(v == values[3]);
    }
    for (uint32_t i = 0; i < n; ++i) {
      if ((hits[i] != 0U) && !col.IsNull(begin + i)) {
        selection[selected++] = begin + i;
      }
    }
  }
  return selected;
}

bool DenseRfBitsAllSet(const RuntimeFilterGroup& rf) noexcept {
  if (!rf.has_dense_bits()) {
    return false;
  }
  const int64_t lo = rf.Lo();
  const int64_t hi = rf.Hi();
  if (hi < lo) {
    return false;
  }
  const uint64_t span = static_cast<uint64_t>(hi) - static_cast<uint64_t>(lo);
  const auto full_words = static_cast<size_t>(span >> 6);
  const size_t nwords = rf.dense_bits_word_count();
  if (full_words >= nwords) {
    return false;
  }
  const uint64_t* bits = rf.dense_bits_data();
  for (size_t wi = 0; wi < full_words; ++wi) {
    if (bits[wi] != ~uint64_t{0}) {
      return false;
    }
  }
  const uint32_t rem_bits = static_cast<uint32_t>(span & 63) + 1U;
  const uint64_t mask =
      rem_bits == 64U ? ~uint64_t{0} : ((uint64_t{1} << rem_bits) - 1ULL);
  return (bits[full_words] & mask) == mask;
}

uint32_t SelectIntegerRange(const LSTableColumnBlock& col, uint32_t count,
                            int64_t lower, int64_t upper, uint32_t* selection);

[[gnu::noinline]] uint32_t SelectDenseRuntimeKeys(
    const LSTableColumnBlock& col, uint32_t count, const RuntimeFilterGroup& rf,
    bool all_bits_set, uint32_t* __restrict__ selection) noexcept {
  const int64_t lo = rf.Lo();
  const int64_t hi = rf.Hi();
  if (hi < lo || count == 0) {
    return 0;
  }
  if (all_bits_set) {
    return SelectIntegerRange(col, count, lo, hi, selection);
  }
  const int64_t* __restrict__ cells = col.int_cells.data();
  const auto lo_u = static_cast<uint64_t>(lo);
  const uint64_t span_u = static_cast<uint64_t>(hi) - lo_u;
  const uint64_t* __restrict__ bits = rf.dense_bits_data();
  uint32_t selected = 0;
  if (!col.has_null) {
    for (uint32_t r = 0; r < count; ++r) {
      const uint64_t off = static_cast<uint64_t>(cells[r]) - lo_u;
      const bool in_range = (off <= span_u);
      const uint64_t safe_off = in_range ? off : 0;
      const uint64_t hit = static_cast<uint64_t>(in_range) &
                           ((bits[safe_off >> 6] >> (safe_off & 63)) & 1ULL);
      selection[selected] = r;
      selected += static_cast<uint32_t>(hit);
    }
  } else {
    for (uint32_t r = 0; r < count; ++r) {
      const uint64_t off = static_cast<uint64_t>(cells[r]) - lo_u;
      if (off <= span_u && ((bits[off >> 6] >> (off & 63)) & 1ULL) != 0)
          [[unlikely]] {
        if (!col.IsNull(r)) {
          selection[selected++] = r;
        }
      }
    }
  }
  return selected;
}

uint32_t SelectIntegerRange(const LSTableColumnBlock& col, uint32_t count,
                            int64_t lower, int64_t upper, uint32_t* selection) {
  uint32_t selected = platform::SelectInt64ClosedRange(
      col.int_cells.data(), count, lower, upper, selection);
  if (col.has_null) {
    uint32_t nonnull = 0;
    for (uint32_t i = 0; i < selected; ++i) {
      if (!col.IsNull(selection[i])) {
        selection[nonnull++] = selection[i];
      }
    }
    selected = nonnull;
  }
  return selected;
}

Value ReadLSTableCellValue(const LSTableColumnBlock& col, uint32_t r) {
  if (col.IsNull(r) || col.type == ValueType::kNull) {
    return {};
  }
  Value v;
  switch (col.type) {
    case ValueType::kInt64:
      v.SetInt64(col.IntAt(r));
      if (col.is_unsigned) {
        v.SetUnsigned();
      }
      return v;
    case ValueType::kDate:
      v.SetInt64(col.IntAt(r));
      v.type = ValueType::kDate;
      return v;
    case ValueType::kDouble:
      if (r < col.int_cells.size()) {
        v.SetDouble(std::bit_cast<double>(col.int_cells[r]));
      }
      return v;
    case ValueType::kVarChar:
      v.CopyFromStringView(col.VarcharAt(r));
      return v;
    case ValueType::kBytes:
      return Value::Bytes(col.VarcharAt(r));
    default:
      return {};
  }
}

void AppendLSTableColumnSlice(const LSTableColumnBlock& blk_col,
                              const std::shared_ptr<const void>& owner,
                              size_t src_offset, const uint32_t* sel,
                              size_t count, ColumnarColumn* dst,
                              size_t prev_rows);

void AppendLSTableSubstringSlice(const LSTableColumnBlock& blk_col,
                                 const std::shared_ptr<const void>& owner,
                                 size_t src_offset, const uint32_t* sel,
                                 size_t count, int64_t start, int64_t length,
                                 bool has_length, ColumnarColumn* dst,
                                 size_t prev_rows) {
  if (count == 0) {
    return;
  }
  if (blk_col.type == ValueType::kNull) {
    if (prev_rows == 0 && dst->IsFlat() && !dst->is_interval &&
        (dst->type == ValueType::kNull || dst->type == ValueType::kVarChar)) {
      dst->SetConstantNull(ValueType::kVarChar, false, false, count);
      return;
    }
    dst->AppendConstant(Value(), count, nullptr, prev_rows);
    return;
  }
  if (blk_col.type != ValueType::kVarChar) {
    ColumnarColumn tmp;
    AppendLSTableColumnSlice(blk_col, owner, src_offset, sel, count, &tmp, 0);
    if (!dst->AppendSubstringFrom(tmp, 0, nullptr, count, start, length,
                                  has_length, prev_rows)) {
      dst->AppendConstant(Value(), count, nullptr, prev_rows);
    }
    return;
  }
  if (blk_col.dict != nullptr && blk_col.is_const_code && !blk_col.has_null &&
      blk_col.const_code < blk_col.dict->StringEntryCount()) {
    const std::string_view sliced =
        SliceUtf8SubstringView(blk_col.dict->StringEntryAt(blk_col.const_code),
                               start, length, has_length);
    if (prev_rows == 0 && dst->IsFlat()) {
      dst->SetConstantString(sliced, false, count, owner);
      return;
    }
    if (dst->encoding == ColumnarColumn::Encoding::kConstant &&
        !dst->const_is_null && dst->type == ValueType::kVarChar &&
        !dst->is_interval && dst->const_string == sliced) {
      dst->const_rows = std::max(dst->const_rows, prev_rows);
      dst->const_rows += count;
      return;
    }
  }
  if (dst->encoding != ColumnarColumn::Encoding::kFlat) {
    dst->MaterializeToFlat(prev_rows, nullptr);
  }
  if (dst->is_uniform && dst->type == ValueType::kNull) {
    dst->UpgradeNullTo(ValueType::kVarChar, false, false, prev_rows);
  }
  if (!dst->is_uniform || dst->type != ValueType::kVarChar ||
      dst->is_interval) {
    dst->DemoteToFallback(prev_rows);
    ReserveGeometric(dst->fallback, count);
    for (size_t i = 0; i < count; ++i) {
      const uint32_t r =
          sel != nullptr ? sel[i] : static_cast<uint32_t>(src_offset + i);
      if (blk_col.has_null && blk_col.IsNull(r)) {
        dst->fallback.emplace_back();
      } else {
        dst->fallback.emplace_back(std::string(SliceUtf8SubstringView(
            blk_col.VarcharAt(r), start, length, has_length)));
      }
    }
    return;
  }
  if (blk_col.has_null && !dst->has_null) {
    dst->EnsureNullBitmap(prev_rows);
  }
  if (dst->has_null) {
    dst->nulls.resize(prev_rows + count, 0);
  }
  dst->strings.resize(prev_rows + count);
  std::string_view* __restrict dst_s = dst->strings.data() + prev_rows;
  if (blk_col.dict != nullptr && blk_col.dict->active &&
      !blk_col.is_const_code && !blk_col.dict_codes.empty() &&
      blk_col.dict->StringEntryCount() <= 4096) {
    const size_t entry_cnt = blk_col.dict->StringEntryCount();
    std::vector<std::string_view> dict_sliced(entry_cnt);
    for (size_t e = 0; e < entry_cnt; ++e) {
      dict_sliced[e] = SliceUtf8SubstringView(blk_col.dict->StringEntryAt(e),
                                              start, length, has_length);
    }
    const uint8_t* __restrict dc = blk_col.dict_codes.data();
    for (size_t i = 0; i < count; ++i) {
      const uint32_t r =
          sel != nullptr ? sel[i] : static_cast<uint32_t>(src_offset + i);
      const uint8_t c = dc[r];
      if ((blk_col.has_null && blk_col.IsNull(r)) || c >= entry_cnt ||
          c == LSTableColumnDictionary::kNullCode) {
        if (!dst->has_null) {
          dst->EnsureNullBitmap(prev_rows + count);
        }
        dst->nulls[prev_rows + i] = 1;
      } else {
        dst_s[i] = dict_sliced[c];
      }
    }
    return;
  }
  for (size_t i = 0; i < count; ++i) {
    const uint32_t r =
        sel != nullptr ? sel[i] : static_cast<uint32_t>(src_offset + i);
    if (blk_col.has_null && blk_col.IsNull(r)) {
      if (!dst->has_null) {
        dst->EnsureNullBitmap(prev_rows + count);
      }
      dst->nulls[prev_rows + i] = 1;
    } else {
      dst_s[i] = SliceUtf8SubstringView(blk_col.VarcharAt(r), start, length,
                                        has_length);
    }
  }
}

void AppendLSTableColumnSlice(const LSTableColumnBlock& blk_col,
                              const std::shared_ptr<const void>& owner,
                              size_t src_offset, const uint32_t* sel,
                              size_t count, ColumnarColumn* dst,
                              size_t prev_rows) {
  if (count == 0) {
    return;
  }
  if (blk_col.type == ValueType::kNull) {
    dst->AppendConstant(Value(), count, nullptr, prev_rows);
    return;
  }
  const uint8_t* src_nulls =
      !blk_col.nulls_view.empty()
          ? blk_col.nulls_view.data()
          : (blk_col.nulls.empty() ? nullptr : blk_col.nulls.data());

  // Preserve dictionary encoding zero-copy / code-only across scan blocks
  // so downstream filters, joins, and GroupBy can reuse the immutable
  // LSTableColumnDictionary directly without copying or hashing strings.
  if (blk_col.type == ValueType::kVarChar && blk_col.dict != nullptr &&
      dst->is_uniform && !dst->is_interval &&
      (dst->type == ValueType::kNull || dst->type == ValueType::kVarChar)) {
    const size_t entry_cnt = blk_col.dict->StringEntryCount();
    if (blk_col.is_const_code && !blk_col.has_null && prev_rows == 0 &&
        count == kColumnarChunkRows && blk_col.const_code < entry_cnt) {
      dst->SetConstantString(blk_col.dict->StringEntryAt(blk_col.const_code),
                             false, count, owner);
      return;
    }
    const bool dst_empty_or_same_dict =
        (prev_rows == 0 && dst->IsFlat()) ||
        (dst->encoding == ColumnarColumn::Encoding::kDictionary &&
         dst->dict == blk_col.dict);
    if (dst_empty_or_same_dict) {
      if (blk_col.dict->active && !blk_col.is_const_code &&
          !blk_col.dict_codes.empty()) {
        if (prev_rows == 0 && sel == nullptr &&
            src_offset + count <= blk_col.dict_codes.size() &&
            (!blk_col.has_null || src_nulls != nullptr)) {
          dst->SetBorrowedNarrowDict(blk_col.dict, owner, ValueType::kVarChar,
                                     false, false, blk_col.has_null,
                                     blk_col.dict_codes.data() + src_offset,
                                     (blk_col.has_null && src_nulls != nullptr)
                                         ? (src_nulls + src_offset)
                                         : nullptr,
                                     count);
          return;
        }
        if (dst->encoding == ColumnarColumn::Encoding::kDictionary &&
            dst->borrowed_dict_u8 != nullptr) {
          dst->MaterializeDictCodes(prev_rows);
        }
        if (prev_rows == 0) {
          dst->Init(ValueType::kVarChar, false, false, 0);
          dst->encoding = ColumnarColumn::Encoding::kDictionary;
          dst->dict = blk_col.dict;
        }
        if (dst->encoding_owner == nullptr) {
          dst->encoding_owner = owner;
        }
        dst->has_null = dst->has_null || blk_col.has_null;
        const size_t base = dst->dict_codes.size();
        if (prev_rows > 0 || (sel != nullptr && count < kColumnarChunkRows)) {
          if (dst->dict_codes.capacity() < kColumnarChunkRows) {
            dst->dict_codes.reserve(kColumnarChunkRows);
          }
        }
        dst->dict_codes.resize(base + count);
        uint32_t* __restrict out = dst->dict_codes.data() + base;
        const uint8_t* __restrict dc = blk_col.dict_codes.data();
        if (!blk_col.has_null) {
          if (sel == nullptr) {
            for (size_t i = 0; i < count; ++i) {
              const uint8_t c = dc[src_offset + i];
              out[i] = c < entry_cnt ? static_cast<uint32_t>(c)
                                     : ColumnarColumn::kNullDictCode;
            }
          } else {
            for (size_t i = 0; i < count; ++i) {
              const uint8_t c = dc[sel[i]];
              out[i] = c < entry_cnt ? static_cast<uint32_t>(c)
                                     : ColumnarColumn::kNullDictCode;
            }
          }
        } else {
          if (sel == nullptr) {
            for (size_t i = 0; i < count; ++i) {
              const size_t r = src_offset + i;
              const uint8_t c = dc[r];
              out[i] = (blk_col.IsNull(r) || c >= entry_cnt ||
                        c == LSTableColumnDictionary::kNullCode)
                           ? ColumnarColumn::kNullDictCode
                           : static_cast<uint32_t>(c);
            }
          } else {
            for (size_t i = 0; i < count; ++i) {
              const uint32_t r = sel[i];
              const uint8_t c = dc[r];
              out[i] = (blk_col.IsNull(r) || c >= entry_cnt ||
                        c == LSTableColumnDictionary::kNullCode)
                           ? ColumnarColumn::kNullDictCode
                           : static_cast<uint32_t>(c);
            }
          }
        }
        return;
      }
      if (blk_col.is_const_code || blk_col.dict->wide_code_bytes != 0) {
        if (dst->encoding == ColumnarColumn::Encoding::kDictionary &&
            dst->borrowed_dict_u8 != nullptr) {
          dst->MaterializeDictCodes(prev_rows);
        }
        if (prev_rows == 0) {
          dst->Init(ValueType::kVarChar, false, false, 0);
          dst->encoding = ColumnarColumn::Encoding::kDictionary;
          dst->dict = blk_col.dict;
        }
        if (dst->encoding_owner == nullptr) {
          dst->encoding_owner = owner;
        }
        dst->has_null = dst->has_null || blk_col.has_null;
        const size_t base = dst->dict_codes.size();
        if (prev_rows > 0 || (sel != nullptr && count < kColumnarChunkRows)) {
          if (dst->dict_codes.capacity() < kColumnarChunkRows) {
            dst->dict_codes.reserve(kColumnarChunkRows);
          }
        }
        dst->dict_codes.resize(base + count);
        uint32_t* __restrict out = dst->dict_codes.data() + base;
        if (!blk_col.has_null) {
          if (blk_col.is_const_code) {
            const uint32_t c = blk_col.const_code < entry_cnt
                                   ? blk_col.const_code
                                   : ColumnarColumn::kNullDictCode;
            for (size_t i = 0; i < count; ++i) {
              out[i] = c;
            }
          } else if (sel == nullptr) {
            for (size_t i = 0; i < count; ++i) {
              const uint32_t c = blk_col.DictionaryCodeAt(src_offset + i);
              out[i] = c < entry_cnt ? c : ColumnarColumn::kNullDictCode;
            }
          } else {
            for (size_t i = 0; i < count; ++i) {
              const uint32_t c = blk_col.DictionaryCodeAt(sel[i]);
              out[i] = c < entry_cnt ? c : ColumnarColumn::kNullDictCode;
            }
          }
        } else if (sel == nullptr) {
          for (size_t i = 0; i < count; ++i) {
            const size_t r = src_offset + i;
            const uint32_t c = blk_col.DictionaryCodeAt(r);
            out[i] = (blk_col.IsNull(r) || c >= entry_cnt)
                         ? ColumnarColumn::kNullDictCode
                         : c;
          }
        } else {
          for (size_t i = 0; i < count; ++i) {
            const uint32_t r = sel[i];
            const uint32_t c = blk_col.DictionaryCodeAt(r);
            out[i] = (blk_col.IsNull(r) || c >= entry_cnt)
                         ? ColumnarColumn::kNullDictCode
                         : c;
          }
        }
        return;
      }
    }
  }

  // Zero-copy Frame-of-Reference / constant / borrowed raw int slices.
  if ((blk_col.type == ValueType::kInt64 || blk_col.type == ValueType::kDate) &&
      dst->is_uniform && !dst->is_interval &&
      (dst->type == ValueType::kNull ||
       (dst->type == blk_col.type &&
        dst->is_unsigned == blk_col.is_unsigned))) {
    if (!blk_col.has_null && !blk_col.HasRawIntCells() &&
        blk_col.for_width == 0) {
      if (prev_rows == 0 && dst->IsFlat()) {
        dst->SetConstantInt(blk_col.type, blk_col.is_unsigned, blk_col.for_base,
                            count);
        return;
      }
      if (dst->encoding == ColumnarColumn::Encoding::kConstant &&
          !dst->const_is_null && dst->type == blk_col.type &&
          dst->is_unsigned == blk_col.is_unsigned &&
          dst->const_int == blk_col.for_base) {
        dst->const_rows = std::max(dst->const_rows, prev_rows);
        dst->const_rows += count;
        return;
      }
    }
    if (prev_rows == 0 && dst->IsFlat() && sel == nullptr &&
        (!blk_col.has_null || src_nulls != nullptr)) {
      if (!blk_col.HasRawIntCells() &&
          (blk_col.for_width == 1 || blk_col.for_width == 2 ||
           blk_col.for_width == 4) &&
          blk_col.for_bytes.size() >=
              (src_offset + count) * blk_col.for_width) {
        dst->SetBorrowedFrameOfReference(
            owner, blk_col.type, blk_col.is_unsigned, blk_col.for_width,
            blk_col.for_base,
            blk_col.for_bytes.data() + (src_offset * blk_col.for_width),
            blk_col.has_null,
            (blk_col.has_null && src_nulls != nullptr)
                ? (src_nulls + src_offset)
                : nullptr,
            count);
        return;
      }
      if (blk_col.HasRawIntCells() &&
          src_offset + count <= blk_col.int_cells.size()) {
        // Viewing the int cell array as bytes is the intended zero-copy path:
        // uint8_t (unsigned char) is the one type allowed to alias any object
        // representation, and `data() + src_offset` is already suitably
        // aligned for the 8-byte frame the callee reinterprets it as.
        dst->SetBorrowedFrameOfReference(
            owner, blk_col.type, blk_col.is_unsigned, 8, 0,
            reinterpret_cast<const uint8_t*>(blk_col.int_cells.data() +
                                             src_offset),
            blk_col.has_null,
            (blk_col.has_null && src_nulls != nullptr)
                ? (src_nulls + src_offset)
                : nullptr,
            count);
        return;
      }
    }
  }

  if (dst->encoding != ColumnarColumn::Encoding::kFlat) {
    dst->MaterializeToFlat(prev_rows);
  }
  const bool non_flat_type = blk_col.type == ValueType::kBytes;
  if (dst->is_uniform && dst->type == ValueType::kNull && !non_flat_type) {
    dst->UpgradeNullTo(blk_col.type, blk_col.is_unsigned, false, prev_rows);
  }
  const bool double_missing_cells =
      blk_col.type == ValueType::kDouble && blk_col.int_cells.empty();
  if (!dst->is_uniform || dst->type != blk_col.type ||
      dst->is_unsigned != blk_col.is_unsigned || dst->is_interval ||
      double_missing_cells || non_flat_type) {
    dst->DemoteToFallback(prev_rows);
    ReserveGeometric(dst->fallback, count);
    if (sel == nullptr) {
      for (size_t i = 0; i < count; ++i) {
        dst->fallback.push_back(ReadLSTableCellValue(
            blk_col, static_cast<uint32_t>(src_offset + i)));
      }
    } else {
      for (size_t i = 0; i < count; ++i) {
        dst->fallback.push_back(ReadLSTableCellValue(blk_col, sel[i]));
      }
    }
    return;
  }

  const bool accumulate_chunk =
      prev_rows > 0 || (sel != nullptr && count < kColumnarChunkRows);
  if (blk_col.has_null && src_nulls != nullptr) {
    if (accumulate_chunk && dst->nulls.capacity() < kColumnarChunkRows) {
      dst->nulls.reserve(kColumnarChunkRows);
    }
    dst->EnsureNullBitmap(prev_rows);
    const size_t nbase = dst->nulls.size();
    dst->nulls.resize(nbase + count);
    if (sel == nullptr) {
      std::memcpy(dst->nulls.data() + nbase, src_nulls + src_offset, count);
    } else {
      uint8_t* __restrict dn = dst->nulls.data() + nbase;
      for (size_t i = 0; i < count; ++i) {
        dn[i] = src_nulls[sel[i]];
      }
    }
  } else if (dst->has_null) {
    if (accumulate_chunk && dst->nulls.capacity() < kColumnarChunkRows) {
      dst->nulls.reserve(kColumnarChunkRows);
    }
    dst->nulls.resize(prev_rows + count, 0);
  }

  switch (blk_col.type) {
    case ValueType::kInt64:
    case ValueType::kDate: {
      const size_t base = dst->ints.size();
      if (accumulate_chunk && dst->ints.capacity() < kColumnarChunkRows) {
        dst->ints.reserve(kColumnarChunkRows);
      }
      dst->ints.resize(base + count);
      int64_t* __restrict di = dst->ints.data() + base;
      if (blk_col.HasRawIntCells()) {
        const int64_t* __restrict src = blk_col.int_cells.data();
        if (sel == nullptr) {
          std::memcpy(di, src + src_offset, count * sizeof(int64_t));
        } else {
          for (size_t i = 0; i < count; ++i) {
            di[i] = src[sel[i]];
          }
        }
      } else if (sel == nullptr) {
        blk_col.MaterializeIntSlice(src_offset, count, di);
      } else {
        const auto base_u = static_cast<uint64_t>(blk_col.for_base);
        switch (blk_col.for_width) {
          case 0:
            for (size_t i = 0; i < count; ++i) {
              di[i] = blk_col.for_base;
            }
            break;
          case 1: {
            const uint8_t* __restrict fb = blk_col.for_bytes.data();
            for (size_t i = 0; i < count; ++i) {
              di[i] = static_cast<int64_t>(base_u + fb[sel[i]]);
            }
            break;
          }
          case 2: {
            const uint8_t* __restrict fb = blk_col.for_bytes.data();
            for (size_t i = 0; i < count; ++i) {
              uint16_t v = 0;
              std::memcpy(&v, fb + (static_cast<size_t>(sel[i]) * 2),
                          sizeof(v));
              di[i] = static_cast<int64_t>(base_u + v);
            }
            break;
          }
          case 4: {
            const uint8_t* __restrict fb = blk_col.for_bytes.data();
            for (size_t i = 0; i < count; ++i) {
              uint32_t v = 0;
              std::memcpy(&v, fb + (static_cast<size_t>(sel[i]) * 4),
                          sizeof(v));
              di[i] = static_cast<int64_t>(base_u + v);
            }
            break;
          }
          default:
            std::memset(di, 0, count * sizeof(int64_t));
            break;
        }
      }
      break;
    }
    case ValueType::kDouble: {
      const size_t base = dst->doubles.size();
      if (accumulate_chunk && dst->doubles.capacity() < kColumnarChunkRows) {
        dst->doubles.reserve(kColumnarChunkRows);
      }
      dst->doubles.resize(base + count);
      double* __restrict dd = dst->doubles.data() + base;
      const int64_t* __restrict src = blk_col.int_cells.data();
      if (sel == nullptr) {
        std::memcpy(dd, src + src_offset, count * sizeof(double));
      } else {
        for (size_t i = 0; i < count; ++i) {
          dd[i] = std::bit_cast<double>(src[sel[i]]);
        }
      }
      break;
    }
    case ValueType::kVarChar:
    case ValueType::kBytes: {
      const size_t base = dst->strings.size();
      dst->strings.resize(base + count);
      std::string_view* ds = dst->strings.data() + base;
      if (!blk_col.has_null) {
        if (sel == nullptr) {
          for (size_t i = 0; i < count; ++i) {
            ds[i] = blk_col.VarcharAt(src_offset + i);
          }
        } else {
          for (size_t i = 0; i < count; ++i) {
            ds[i] = blk_col.VarcharAt(sel[i]);
          }
        }
      } else {
        if (sel == nullptr) {
          for (size_t i = 0; i < count; ++i) {
            const size_t r = src_offset + i;
            if (!blk_col.IsNull(r)) {
              ds[i] = blk_col.VarcharAt(r);
            }
          }
        } else {
          for (size_t i = 0; i < count; ++i) {
            const uint32_t r = sel[i];
            if (!blk_col.IsNull(r)) {
              ds[i] = blk_col.VarcharAt(r);
            }
          }
        }
      }
      break;
    }
    default:
      break;
  }
}

struct ColumnarScanScratch {
  std::vector<std::vector<int64_t>> int_cols;
  std::vector<std::vector<std::string_view>> str_cols;
  std::vector<uint8_t> all_null_buf;
  std::vector<BytecodeColumnView> blk_views;
  std::vector<BytecodeColumnView> slice_views;
  Row fallback_row;
};

Schema RefineSchemaFromColumnarTable(const Schema& base_schema,
                                     const ColumnarTable& table,
                                     bool* all_uniform_non_null) {
  const size_t ncols = base_schema.ColumnCount();
  std::vector<Column> cols;
  cols.reserve(ncols);
  for (size_t c = 0; c < ncols; ++c) {
    cols.push_back(base_schema.GetColumn(c));
  }
  bool uniform_non_null = ncols > 0 && table.total_rows > 0;
  if (table.total_rows > 0) {
    for (size_t c = 0; c < ncols; ++c) {
      bool saw_non_null = false;
      bool uniform = true;
      ValueType vt = ValueType::kNull;
      bool is_unsigned = false;
      bool is_interval = false;
      for (const ColumnarChunk& chunk : table.chunks) {
        if (chunk.rows == 0 || c >= chunk.columns.size()) {
          continue;
        }
        const ColumnarColumn& col = chunk.columns[c];
        if (!col.is_uniform) {
          Value v;
          for (size_t r = 0; r < chunk.rows; ++r) {
            col.WriteValueInto(r, &v);
            if (v.IsNull()) {
              continue;
            }
            if (!saw_non_null) {
              saw_non_null = true;
              vt = v.type;
              is_unsigned = v.IsUnsigned();
              is_interval = v.IsInterval();
            } else if (v.type != vt || v.IsUnsigned() != is_unsigned ||
                       v.IsInterval() != is_interval) {
              uniform = false;
              break;
            }
          }
          if (!uniform) {
            break;
          }
          continue;
        }
        if (col.type == ValueType::kNull || !col.AnyNonNull(chunk.rows)) {
          continue;
        }
        if (!saw_non_null) {
          saw_non_null = true;
          vt = col.type;
          is_unsigned = col.is_unsigned;
          is_interval = col.is_interval;
        } else if (col.type != vt || col.is_unsigned != is_unsigned ||
                   col.is_interval != is_interval) {
          uniform = false;
          break;
        }
      }
      if (!uniform) {
        cols[c] = Column(cols[c].Name(), ValueType::kNull);
        uniform_non_null = false;
      } else if (saw_non_null) {
        cols[c].SetType(vt);
        cols[c].SetUnsigned(is_unsigned);
        cols[c].SetInterval(is_interval);
      } else {
        uniform_non_null = false;
      }
    }
  } else {
    uniform_non_null = false;
  }
  if (all_uniform_non_null != nullptr) {
    *all_uniform_non_null = uniform_non_null;
  }
  return {base_schema.Name(), std::move(cols)};
}

bool TryBuildCompressedJitFromLSTableBlock(const LSTableColumnBlock& col,
                                           size_t row_off, size_t row_cnt,
                                           JitColumnEncodingSpec* out_spec,
                                           JitColumnInput* out_input) {
  if (col.type != ValueType::kInt64 || col.is_unsigned) {
    return false;
  }
  const uint8_t* null_ptr = nullptr;
  if (col.has_null) {
    const std::span<const uint8_t> ns = col.Nulls();
    if (ns.size() < row_off + row_cnt) {
      return false;
    }
    null_ptr = ns.data() + row_off;
  }
  const bool has_bounds = col.has_min_max && col.min_int <= col.max_int;
  if (col.HasRawIntCells() && col.int_cells.size() >= row_off + row_cnt) {
    *out_spec = {.encoding = JitColumnEncoding::kFlat,
                 .bit_width = 64,
                 .has_nulls = col.has_null};
    *out_input = {.values = col.int_cells.data() + row_off,
                  .nulls = null_ptr,
                  .has_nulls = col.has_null,
                  .has_bounds = has_bounds,
                  .min_value = has_bounds ? col.min_int : 0,
                  .max_value = has_bounds ? col.max_int : 0,
                  .encoding = JitColumnEncoding::kFlat,
                  .bit_width = 64};
    return true;
  }
  if (col.dict != nullptr && !col.dict->IntEntries().empty()) {
    const auto entries = col.dict->IntEntries();
    if (col.is_const_code) {
      if (col.const_code >= entries.size()) {
        return false;
      }
      const int64_t val = entries[col.const_code];
      *out_spec = {.encoding = JitColumnEncoding::kConstant,
                   .bit_width = 64,
                   .has_nulls = col.has_null};
      *out_input = {.nulls = null_ptr,
                    .has_nulls = col.has_null,
                    .has_bounds = true,
                    .min_value = val,
                    .max_value = val,
                    .encoding = JitColumnEncoding::kConstant,
                    .bit_width = 64,
                    .base_value = val};
      return true;
    }
    if (col.dict->active && col.dict_codes.size() >= row_off + row_cnt) {
      *out_spec = {.encoding = JitColumnEncoding::kDictInt64,
                   .bit_width = 8,
                   .has_nulls = col.has_null};
      *out_input = {.nulls = null_ptr,
                    .has_nulls = col.has_null,
                    .has_bounds = has_bounds,
                    .min_value = has_bounds ? col.min_int : 0,
                    .max_value = has_bounds ? col.max_int : 0,
                    .encoding = JitColumnEncoding::kDictInt64,
                    .bit_width = 8,
                    .packed_codes = col.dict_codes.data() + row_off,
                    .dict_values = entries.data(),
                    .dict_size = entries.size()};
      return true;
    }
    if (col.wide_code_count >= row_off + row_cnt) {
      const auto wc = col.dict->WideCodes();
      const size_t start_row = col.wide_code_begin + row_off;
      if (col.dict->packed_code_bits > 0 && col.dict->packed_code_bits <= 32) {
        const size_t bw = col.dict->packed_code_bits;
        if ((start_row * bw) % 8 == 0) {
          const size_t byte_off = (start_row * bw) / 8;
          const size_t need_bytes = ((row_cnt * bw) + 7) / 8;
          if (byte_off + need_bytes <= wc.size()) {
            *out_spec = {.encoding = JitColumnEncoding::kDictInt64,
                         .bit_width = static_cast<uint8_t>(bw),
                         .has_nulls = col.has_null};
            *out_input = {.nulls = null_ptr,
                          .has_nulls = col.has_null,
                          .has_bounds = has_bounds,
                          .min_value = has_bounds ? col.min_int : 0,
                          .max_value = has_bounds ? col.max_int : 0,
                          .encoding = JitColumnEncoding::kDictInt64,
                          .bit_width = static_cast<uint8_t>(bw),
                          .packed_codes = wc.data() + byte_off,
                          .dict_values = entries.data(),
                          .dict_size = entries.size()};
            return true;
          }
        }
      } else if (col.dict->wide_code_bytes == 2 ||
                 col.dict->wide_code_bytes == 4) {
        const size_t cb = col.dict->wide_code_bytes;
        const size_t byte_off = start_row * cb;
        const size_t need_bytes = row_cnt * cb;
        if (byte_off + need_bytes <= wc.size()) {
          const auto bw = static_cast<uint8_t>(cb * 8U);
          *out_spec = {.encoding = JitColumnEncoding::kDictInt64,
                       .bit_width = bw,
                       .has_nulls = col.has_null};
          *out_input = {.nulls = null_ptr,
                        .has_nulls = col.has_null,
                        .has_bounds = has_bounds,
                        .min_value = has_bounds ? col.min_int : 0,
                        .max_value = has_bounds ? col.max_int : 0,
                        .encoding = JitColumnEncoding::kDictInt64,
                        .bit_width = bw,
                        .packed_codes = wc.data() + byte_off,
                        .dict_values = entries.data(),
                        .dict_size = entries.size()};
          return true;
        }
      }
    }
  }
  if (col.for_width == 0) {
    *out_spec = {.encoding = JitColumnEncoding::kConstant,
                 .bit_width = 64,
                 .has_nulls = col.has_null};
    *out_input = {.nulls = null_ptr,
                  .has_nulls = col.has_null,
                  .has_bounds = true,
                  .min_value = col.for_base,
                  .max_value = col.for_base,
                  .encoding = JitColumnEncoding::kConstant,
                  .bit_width = 64,
                  .base_value = col.for_base};
    return true;
  }
  if ((col.for_width == 1 || col.for_width == 2 || col.for_width == 4) &&
      col.for_bytes.size() >= (row_off + row_cnt) * col.for_width) {
    const auto bw = static_cast<uint8_t>(col.for_width * 8U);
    *out_spec = {.encoding = JitColumnEncoding::kForBitPack,
                 .bit_width = bw,
                 .has_nulls = col.has_null};
    *out_input = {
        .nulls = null_ptr,
        .has_nulls = col.has_null,
        .has_bounds = has_bounds,
        .min_value = has_bounds ? col.min_int : 0,
        .max_value = has_bounds ? col.max_int : 0,
        .encoding = JitColumnEncoding::kForBitPack,
        .bit_width = bw,
        .base_value = col.for_base,
        .packed_codes = col.for_bytes.data() + (row_off * col.for_width)};
    return true;
  }
  return false;
}

}  // namespace

bool TryParallelTableScan(
    TransactionContext& context, Table& table,
    const std::vector<slot_t>* projection,
    const RuntimeFilterGroup* runtime_filter, ValueType runtime_filter_type,
    std::optional<slot_t> full_key_column, bool filter_during_scan,
    const CompiledScanFilter* scan_filter, const Schema& result_schema,
    const Scope* outer, const CteMap& ctes, Relation* result, Status* error,
    const ScanTupleFilter* tuple_filter, bool columnar_output,
    const PushedScanProjection* pushed_projection,
    bool* pushed_projection_applied) {
  if (pushed_projection_applied != nullptr) {
    *pushed_projection_applied = false;
  }
  // A page-wide table can have many morsels but few rows. Starting sixteen
  // threads for each 10k-row outer/inner scan costs more than the selective
  // semi-join itself. Statistics choose scheduling only, never scan bounds.
  constexpr size_t kRowsPerScanWorker = 8192;
  size_t row_workers = 64;
  auto stats = context.GetStats(table.GetSchema().Name());
  if (stats.HasValue() && stats.Value()->Rows() > 0) {
    row_workers =
        std::max<size_t>(1, stats.Value()->Rows() / kRowsPerScanWorker);
  }
  std::shared_ptr<const LSTableStore> lstable_store;
  const RuntimeFilterGroup* active_lstable_rf = nullptr;
  bool has_valid_int_rf = false;
  if (runtime_filter != nullptr && !runtime_filter->empty() &&
      full_key_column.has_value() &&
      *full_key_column < table.GetSchema().ColumnCount()) {
    const Column& col = table.GetSchema().GetColumn(*full_key_column);
    if ((col.Type() == ValueType::kInt64 || col.Type() == ValueType::kDate) &&
        !col.IsUnsigned() &&
        (runtime_filter_type == col.Type() ||
         (runtime_filter_type == ValueType::kNull &&
          runtime_filter->RejectsAll()))) {
      has_valid_int_rf = true;
    }
  }
  std::vector<std::pair<slot_t, const RuntimeFilterGroup*>> page_rfs;
  if (has_valid_int_rf) {
    page_rfs.emplace_back(*full_key_column, runtime_filter);
  }
  if (filter_during_scan && scan_filter != nullptr) {
    for (const PrebuiltMembershipPredicate& pm :
         scan_filter->prebuilt_membership) {
      if (pm.negated || pm.runtime_filter == nullptr ||
          pm.runtime_filter->empty()) {
        continue;
      }
      const slot_t full_col =
          (projection != nullptr && pm.column < projection->size())
              ? (*projection)[pm.column]
              : pm.column;
      if (full_col >= table.GetSchema().ColumnCount()) {
        continue;
      }
      const Column& col = table.GetSchema().GetColumn(full_col);
      if ((col.Type() == ValueType::kInt64 || col.Type() == ValueType::kDate) &&
          !col.IsUnsigned() &&
          (pm.domain_type == col.Type() ||
           (pm.domain_type == ValueType::kNull &&
            pm.runtime_filter->RejectsAll()))) {
        page_rfs.emplace_back(full_col, pm.runtime_filter.get());
      }
    }
  }
  auto is_batch_cmp_op = [](BinaryOperation op) {
    return op == BinaryOperation::kEquals ||
           op == BinaryOperation::kNotEquals ||
           op == BinaryOperation::kLessThan ||
           op == BinaryOperation::kLessThanEquals ||
           op == BinaryOperation::kGreaterThan ||
           op == BinaryOperation::kGreaterThanEquals;
  };
  bool morsel_schema_batch_ok = result_schema.ColumnCount() > 0;
  for (slot_t c = 0; c < result_schema.ColumnCount() && morsel_schema_batch_ok;
       ++c) {
    const Column& col = result_schema.GetColumn(c);
    const ValueType vt = col.Type();
    if (col.IsInterval() ||
        (vt != ValueType::kInt64 && vt != ValueType::kDate &&
         vt != ValueType::kDouble && vt != ValueType::kVarChar)) {
      morsel_schema_batch_ok = false;
    }
  }
  bool morsel_filter_batch_ok = true;
  if (filter_during_scan && scan_filter != nullptr) {
    if (scan_filter->compile_decided_reject ||
        scan_filter->needs_unsigned_tagging ||
        !scan_filter->prefix_in.empty() ||
        !scan_filter->prebuilt_scalar_compare.empty() ||
        !scan_filter->residual.empty() ||
        !scan_filter->disjunctive_branches.empty()) {
      morsel_filter_batch_ok = false;
    }
    for (const SimpleComparePredicate& pred : scan_filter->simple) {
      if (!morsel_filter_batch_ok) {
        break;
      }
      if (pred.column_payload || pred.column >= result_schema.ColumnCount() ||
          !is_batch_cmp_op(pred.op)) {
        morsel_filter_batch_ok = false;
        break;
      }
      const Column& col = result_schema.GetColumn(pred.column);
      const bool int_ok =
          pred.int_payload && !pred.constant.IsNull() &&
          !pred.constant.IsUnsigned() && !col.IsUnsigned() &&
          (col.Type() == ValueType::kInt64 || col.Type() == ValueType::kDate);
      const bool dbl_ok =
          pred.double_payload && col.Type() == ValueType::kDouble;
      if (!int_ok && !dbl_ok) {
        morsel_filter_batch_ok = false;
        break;
      }
    }
    for (const PrebuiltMembershipPredicate& pm :
         scan_filter->prebuilt_membership) {
      if (!morsel_filter_batch_ok) {
        break;
      }
      if (pm.negated || pm.packed_pair_col2.has_value() ||
          pm.column >= result_schema.ColumnCount() ||
          (pm.runtime_filter == nullptr && pm.values == nullptr)) {
        morsel_filter_batch_ok = false;
        break;
      }
      const Column& col = result_schema.GetColumn(pm.column);
      if (col.IsUnsigned() ||
          (col.Type() != ValueType::kInt64 && col.Type() != ValueType::kDate) ||
          (pm.domain_type != col.Type() &&
           pm.domain_type != ValueType::kNull)) {
        morsel_filter_batch_ok = false;
        break;
      }
    }
  }
  // Avoid eagerly materializing multi-GiB uncompressed LSTableStore caches for
  // selective scans on large clean TLCS tables (>= 1M rows) when the 2-stage
  // streaming TLCS -> ColumnarTable fast path below can prune blocks by
  // ZoneMap and decode only surviving rows on the fly.
  const auto integer_peeks =
      filter_during_scan && scan_filter != nullptr
          ? BuildIntegerPeeks(*scan_filter, projection, table.GetSchema())
          : std::vector<IntegerPeekCompare>{};
  const auto is_exact_runtime_filter =
      [](const RuntimeFilterGroup* rf) -> bool {
    if (rf == nullptr) {
      return false;
    }
    return rf->RejectsAll() || rf->has_dense_bits() ||
           (rf->ExactKeys() != nullptr && rf->PartCount() == 1 &&
            rf->Has(RuntimeFilterKind::kExactSet));
  };
  bool prefer_direct_tlcs_stream = false;
  if (!::tinylamb::platform::EnvTruthy("TINYLAMB_DISABLE_DIRECT_TLCS_STREAM") &&
      columnar_output && pushed_projection == nullptr &&
      tuple_filter == nullptr && result->rows.empty() && !result->HasSpill() &&
      result->columnar == nullptr && Relation::HasAmpleMemoryBudget()) {
    bool tlcs_pm_ok = true;
    bool has_tlcs_extra_rf = false;
    if (filter_during_scan && scan_filter != nullptr &&
        !scan_filter->prebuilt_membership.empty()) {
      for (const auto& pm : scan_filter->prebuilt_membership) {
        const bool negated_ok =
            !pm.negated || ((!pm.contains_null || pm.existence) &&
                            is_exact_runtime_filter(pm.runtime_filter.get()));
        if (!negated_ok || pm.runtime_filter == nullptr ||
            (pm.domain_type != ValueType::kInt64 &&
             pm.domain_type != ValueType::kDate)) {
          tlcs_pm_ok = false;
          break;
        }
        has_tlcs_extra_rf = true;
      }
    }
    const std::vector<NullPeekCompare> tlcs_null_peeks =
        (filter_during_scan && scan_filter != nullptr &&
         !scan_filter->residual.empty())
            ? BuildNullPeeks(*scan_filter, result_schema, projection,
                             table.GetSchema())
            : std::vector<NullPeekCompare>{};
    const bool tlcs_stage1_preds_ok =
        !filter_during_scan || scan_filter == nullptr ||
        (!scan_filter->compile_decided_reject &&
         !scan_filter->needs_unsigned_tagging &&
         scan_filter->prebuilt_scalar_compare.empty() &&
         tlcs_null_peeks.size() == scan_filter->residual.size() &&
         scan_filter->prefix_in.empty() &&
         scan_filter->disjunctive_branches.empty() && tlcs_pm_ok &&
         scan_filter->simple.size() == integer_peeks.size());
    const bool tlcs_post_filter_ok =
        !tlcs_stage1_preds_ok && filter_during_scan && scan_filter != nullptr &&
        runtime_filter != nullptr && runtime_filter->DistinctKeys() > 0 &&
        !scan_filter->compile_decided_reject &&
        !scan_filter->needs_unsigned_tagging &&
        scan_filter->prebuilt_scalar_compare.empty();
    const bool tlcs_preds_ok = tlcs_stage1_preds_ok || tlcs_post_filter_ok;
    const bool tlcs_rf_ok = runtime_filter == nullptr ||
                            (full_key_column.has_value() &&
                             (runtime_filter_type == ValueType::kInt64 ||
                              runtime_filter_type == ValueType::kDate));
    bool tlcs_schema_ok = result_schema.ColumnCount() > 0;
    for (slot_t k = 0; k < result_schema.ColumnCount() && tlcs_schema_ok; ++k) {
      const Column& col = result_schema.GetColumn(k);
      const ValueType vt = col.Type();
      if ((vt != ValueType::kInt64 && vt != ValueType::kDate &&
           vt != ValueType::kDouble && vt != ValueType::kVarChar) ||
          col.IsUnsigned()) {
        tlcs_schema_ok = false;
      }
    }
    const bool has_selective_filter = !integer_peeks.empty() ||
                                      runtime_filter != nullptr ||
                                      has_tlcs_extra_rf;
    if (tlcs_preds_ok && tlcs_rf_ok && tlcs_schema_ok && has_selective_filter) {
      std::shared_ptr<const TlcsFile> clean_tlcs =
          ResolveCleanBackingTlcs(table, context);
      if (clean_tlcs != nullptr && clean_tlcs->BlockCount() > 0 &&
          clean_tlcs->TotalRows() >= 1000000 &&
          clean_tlcs->ResidentStore() == nullptr &&
          (tlcs_stage1_preds_ok ||
           runtime_filter->DistinctKeys() <= clean_tlcs->TotalRows() / 2)) {
        prefer_direct_tlcs_stream = true;
      }
    }
  }
  if (!prefer_direct_tlcs_stream) {
    std::vector<slot_t> needed;
    if (projection != nullptr) {
      needed = *projection;
      if (full_key_column) {
        needed.push_back(*full_key_column);
      }
    }
    std::shared_ptr<const LSTableStore> store = GetOrBuildLSTableStore(
        context.txn_, table, true, projection != nullptr ? &needed : nullptr,
        /*allow_block_lazy=*/true);
    if (store != nullptr &&
        store->layout_generation == table.LayoutGeneration() &&
        store->first_pid == table.FirstPageId()) {
      bool valid = true;
      if (store->uncommitted_owner_txn != 0) {
        valid = (store->uncommitted_owner_txn == context.txn_.ID());
      } else if (!context.txn_.IsReadOnly() && !context.txn_.WriteSetEmpty()) {
        valid = false;
      } else if (context.txn_.HasAnyPageVersionChains()) {
        for (const page_id_t pid : store->page_ids) {
          if (context.txn_.HasPageVersionChains(pid) ||
              store->FindBlock(pid) == nullptr) {
            valid = false;
            break;
          }
        }
      }
      if (valid) {
        lstable_store = std::move(store);
        if (has_valid_int_rf) {
          active_lstable_rf = runtime_filter;
        }
      }
    }
  }

  // A proof over another scan image cannot justify pruning this scan.
  if (tuple_filter != nullptr && tuple_filter->store != lstable_store) {
    tuple_filter = nullptr;
  }

  // Compressed-domain PaxChunk LLVM ORC JIT prefilter for selective scans with
  // OR-of-AND disjunctive filters (e.g. TPC-H Q19's 3-branch lineitem filter).
  // Extracts predicates provably implied by EVERY disjunctive branch (superset
  // filter: zero false negatives), runs PaxCompressedJit::FilterRowIndices in
  // parallel over compressed OpDict/BitWeave/ALP encodings, and materializes +
  // re-verifies MatchScanFilter only on the surviving rows.
  if (PaxCompressedJit::IsAvailable() &&
      !::tinylamb::platform::EnvTruthy("TINYLAMB_DISABLE_PAX_JIT") &&
      lstable_store != nullptr && filter_during_scan &&
      scan_filter != nullptr && !scan_filter->compile_decided_reject &&
      !scan_filter->needs_unsigned_tagging && !scan_filter->residual.empty() &&
      pushed_projection == nullptr && tuple_filter == nullptr &&
      result->rows.empty() && !result->HasSpill() &&
      result->columnar == nullptr) {
    const uint64_t min_rows = ParsePaxJitMinRowsEnv();
    if (lstable_store->total_rows >= min_rows) {
      const auto& tschema = table.GetSchema();
      auto to_pax_col = [&](slot_t proj_c) -> std::optional<slot_t> {
        const slot_t full_c =
            (projection != nullptr && proj_c < projection->size())
                ? (*projection)[proj_c]
                : proj_c;
        if (full_c >= tschema.ColumnCount() ||
            tschema.GetColumn(full_c).IsUnsigned() ||
            !lstable_store->HasColumn(full_c) ||
            (full_c < lstable_store->column_has_null.size() &&
             lstable_store->column_has_null[full_c] != 0)) {
          return std::nullopt;
        }
        return static_cast<slot_t>(full_c + 1);
      };

      std::vector<PaxIntRangePred> int_preds;
      std::vector<PaxDoubleRangePred> dbl_preds;
      std::vector<PaxVarcharInPred> str_preds;

      // 1) Extract top-level conjunctive predicates.
      for (const auto& sp : scan_filter->simple) {
        if (sp.column_payload || sp.constant.IsNull()) {
          continue;
        }
        const auto pcol = to_pax_col(sp.column);
        if (!pcol) {
          continue;
        }
        if (sp.plain_string_payload && sp.op == BinaryOperation::kEquals &&
            sp.constant.type == ValueType::kVarChar &&
            !sp.constant.IsCaseInsensitive()) {
          str_preds.push_back(
              {.col = *pcol,
               .values = {std::string(sp.constant.value.varchar_value)}});
        }
      }
      for (const auto& pm : scan_filter->prebuilt_membership) {
        if (pm.negated || pm.string_values == nullptr ||
            pm.string_values->empty()) {
          continue;
        }
        const auto pcol = to_pax_col(pm.column);
        if (!pcol) {
          continue;
        }
        std::vector<std::string> vals(pm.string_values->begin(),
                                      pm.string_values->end());
        str_preds.push_back({.col = *pcol, .values = std::move(vals)});
      }

      // 2) Extract disjunctive-branch common superset constraints:
      //    a column constrained in EVERY branch yields the union of allowed
      //    string sets or bounding interval [min_lo, max_hi].
      const auto& branches = scan_filter->disjunctive_branches;
      const size_t nb = branches.size();
      std::unordered_map<slot_t,
                         std::pair<size_t, std::unordered_set<std::string>>>
          branch_str_union;
      struct DblEnv {
        size_t lo_cnt{0};
        size_t hi_cnt{0};
        double min_lo{std::numeric_limits<double>::infinity()};
        double max_hi{-std::numeric_limits<double>::infinity()};
      };
      std::unordered_map<slot_t, DblEnv> branch_dbl_env;
      for (const auto& br : branches) {
        std::unordered_map<slot_t, std::unordered_set<std::string>> local_str;
        std::unordered_map<
            slot_t, std::pair<std::optional<double>, std::optional<double>>>
            local_dbl;
        for (const auto& sp : br.simple) {
          if (sp.column_payload || sp.constant.IsNull()) {
            continue;
          }
          const auto pcol = to_pax_col(sp.column);
          if (!pcol) {
            continue;
          }
          if (sp.plain_string_payload && sp.op == BinaryOperation::kEquals &&
              sp.constant.type == ValueType::kVarChar &&
              !sp.constant.IsCaseInsensitive()) {
            local_str[*pcol].insert(
                std::string(sp.constant.value.varchar_value));
          } else if (sp.double_payload) {
            auto& ld = local_dbl[*pcol];
            const double v = sp.double_constant;
            if (sp.op == BinaryOperation::kGreaterThan ||
                sp.op == BinaryOperation::kGreaterThanEquals ||
                sp.op == BinaryOperation::kEquals) {
              ld.first = ld.first ? std::max(*ld.first, v) : v;
            }
            if (sp.op == BinaryOperation::kLessThan ||
                sp.op == BinaryOperation::kLessThanEquals ||
                sp.op == BinaryOperation::kEquals) {
              ld.second = ld.second ? std::min(*ld.second, v) : v;
            }
          }
        }
        for (const auto& pm : br.prebuilt_membership) {
          if (pm.negated || pm.string_values == nullptr ||
              pm.string_values->empty()) {
            continue;
          }
          const auto pcol = to_pax_col(pm.column);
          if (!pcol) {
            continue;
          }
          auto& s = local_str[*pcol];
          s.insert(pm.string_values->begin(), pm.string_values->end());
        }
        for (auto& [pcol, s] : local_str) {
          auto& u = branch_str_union[pcol];
          ++u.first;
          u.second.insert(s.begin(), s.end());
        }
        for (auto& [pcol, ld] : local_dbl) {
          auto& env = branch_dbl_env[pcol];
          if (ld.first) {
            ++env.lo_cnt;
            env.min_lo = std::min(env.min_lo, *ld.first);
          }
          if (ld.second) {
            ++env.hi_cnt;
            env.max_hi = std::max(env.max_hi, *ld.second);
          }
        }
      }
      for (const auto& [pcol, u] : branch_str_union) {
        if (u.first == nb && !u.second.empty() && u.second.size() <= 32) {
          str_preds.push_back({.col = pcol,
                               .values = std::vector<std::string>(
                                   u.second.begin(), u.second.end())});
        }
      }
      for (const auto& [pcol, env] : branch_dbl_env) {
        if (env.lo_cnt == nb || env.hi_cnt == nb) {
          PaxDoubleRangePred dp{.col = pcol};
          if (env.lo_cnt == nb) {
            dp.has_lo = true;
            dp.lo_inclusive = true;
            dp.lo = env.min_lo;
          }
          if (env.hi_cnt == nb) {
            dp.has_hi = true;
            dp.hi_inclusive = true;
            dp.hi = env.max_hi;
          }
          dbl_preds.push_back(dp);
        }
      }

      // 3) Extract superset constraints from residual AST predicates (including
      //    OR-of-AND trees such as TPC-H Q19's 3-branch lineitem/part filters).
      if (!scan_filter->residual.empty()) {
        auto resolve_ast_col = [&](const Expression& expr)
            -> std::optional<std::pair<slot_t, ValueType>> {
          if (expr == nullptr || expr->NodeKind() != TypeTag::kColumnValue) {
            return std::nullopt;
          }
          const auto& cv = expr->AsColumnValue();
          const int idx = result_schema.Offset(cv.GetColumnName());
          if (idx < 0) {
            return std::nullopt;
          }
          const auto pcol = to_pax_col(static_cast<slot_t>(idx));
          if (!pcol) {
            return std::nullopt;
          }
          const slot_t full_c = *pcol - 1;
          return std::make_pair(*pcol, tschema.GetColumn(full_c).Type());
        };
        auto is_byte_eq_string = [](std::string_view s) {
          if (PlainStringComparable(s)) {
            return true;
          }
          if (s.empty() ||
              std::isspace(static_cast<unsigned char>(s.front())) != 0 ||
              std::isspace(static_cast<unsigned char>(s.back())) != 0) {
            return false;
          }
          if (s.front() == '{' || s.front() == '[') {
            return false;
          }
          return std::ranges::all_of(
              s, [](unsigned char ch) { return std::isdigit(ch) == 0; });
        };
        auto eval_const = [](const Expression& expr) -> std::optional<Value> {
          if (expr == nullptr) {
            return std::nullopt;
          }
          if (expr->NodeKind() == TypeTag::kConstantValue) {
            const Value& v = expr->AsConstantValue().GetValue();
            if (v.IsNull()) {
              return std::nullopt;
            }
            return v;
          }
          if (!expr->TouchedColumns().empty() || ContainsVolatileCall(expr) ||
              ContainsParameterSlot(expr) || ContainsQuery(expr)) {
            return std::nullopt;
          }
          auto val_or = expr->TryEvaluate(Row{}, Schema{});
          if (!val_or.HasValue() || val_or.Value().IsNull()) {
            return std::nullopt;
          }
          return val_or.MoveValue();
        };
        std::function<void(const Expression&, BinaryOperation,
                           std::vector<Expression>&)>
            flatten_op = [&](const Expression& e, BinaryOperation op,
                             std::vector<Expression>& out) {
              if (e == nullptr) {
                return;
              }
              if (e->NodeKind() == TypeTag::kBinaryExp) {
                const auto& be = e->AsBinaryExpression();
                if (be.Op() == op) {
                  flatten_op(be.Left(), op, out);
                  flatten_op(be.Right(), op, out);
                  return;
                }
              }
              out.push_back(e);
            };

        for (const Expression& res_expr : scan_filter->residual) {
          std::vector<Expression> conjuncts;
          flatten_op(res_expr, BinaryOperation::kAnd, conjuncts);
          for (const Expression& conj : conjuncts) {
            std::vector<Expression> or_branches;
            flatten_op(conj, BinaryOperation::kOr, or_branches);
            if (or_branches.empty() || or_branches.size() > 16) {
              continue;
            }

            const size_t rnb = or_branches.size();
            std::unordered_map<
                slot_t, std::pair<size_t, std::unordered_set<std::string>>>
                r_str_union;
            std::unordered_map<slot_t, DblEnv> r_dbl_env;
            struct IntEnv {
              size_t lo_cnt{0};
              size_t hi_cnt{0};
              int64_t min_lo{std::numeric_limits<int64_t>::max()};
              int64_t max_hi{std::numeric_limits<int64_t>::min()};
            };
            std::unordered_map<slot_t, IntEnv> r_int_env;

            for (const Expression& br_expr : or_branches) {
              std::vector<Expression> atoms;
              flatten_op(br_expr, BinaryOperation::kAnd, atoms);
              std::unordered_map<slot_t, std::unordered_set<std::string>>
                  local_str;
              std::unordered_map<slot_t, std::pair<std::optional<double>,
                                                   std::optional<double>>>
                  local_dbl;
              std::unordered_map<slot_t, std::pair<std::optional<int64_t>,
                                                   std::optional<int64_t>>>
                  local_int;

              for (const Expression& atom : atoms) {
                if (atom == nullptr) {
                  continue;
                }
                if (atom->NodeKind() == TypeTag::kInExp) {
                  const auto& in_e = atom->AsInExpression();
                  const auto col_info = resolve_ast_col(in_e.child_);
                  if (!col_info || col_info->second != ValueType::kVarChar ||
                      in_e.list_.empty() || in_e.list_.size() > 32) {
                    continue;
                  }
                  std::unordered_set<std::string> vals;
                  bool all_plain = true;
                  for (const Expression& item : in_e.list_) {
                    auto cv = eval_const(item);
                    if (!cv || cv->type != ValueType::kVarChar ||
                        cv->IsCaseInsensitive() ||
                        !is_byte_eq_string(cv->value.varchar_value)) {
                      all_plain = false;
                      break;
                    }
                    vals.emplace(cv->value.varchar_value);
                  }
                  if (all_plain && !vals.empty()) {
                    auto it = local_str.find(col_info->first);
                    if (it == local_str.end() ||
                        vals.size() < it->second.size()) {
                      local_str[col_info->first] = std::move(vals);
                    }
                  }
                } else if (atom->NodeKind() == TypeTag::kBinaryExp) {
                  const auto& be = atom->AsBinaryExpression();
                  BinaryOperation op = be.Op();
                  auto col_info = resolve_ast_col(be.Left());
                  std::optional<Value> cval;
                  if (col_info) {
                    cval = eval_const(be.Right());
                  } else {
                    col_info = resolve_ast_col(be.Right());
                    if (col_info) {
                      cval = eval_const(be.Left());
                      switch (op) {
                        case BinaryOperation::kLessThan:
                          op = BinaryOperation::kGreaterThan;
                          break;
                        case BinaryOperation::kLessThanEquals:
                          op = BinaryOperation::kGreaterThanEquals;
                          break;
                        case BinaryOperation::kGreaterThan:
                          op = BinaryOperation::kLessThan;
                          break;
                        case BinaryOperation::kGreaterThanEquals:
                          op = BinaryOperation::kLessThanEquals;
                          break;
                        default:
                          break;
                      }
                    }
                  }
                  if (!col_info || !cval) {
                    continue;
                  }
                  const slot_t pcol = col_info->first;
                  const ValueType vt = col_info->second;
                  if (vt == ValueType::kVarChar &&
                      op == BinaryOperation::kEquals &&
                      cval->type == ValueType::kVarChar &&
                      !cval->IsCaseInsensitive() &&
                      is_byte_eq_string(cval->value.varchar_value)) {
                    std::unordered_set<std::string> s;
                    s.emplace(cval->value.varchar_value);
                    local_str[pcol] = std::move(s);
                  } else if (vt == ValueType::kDouble &&
                             (cval->type == ValueType::kDouble ||
                              cval->type == ValueType::kInt64)) {
                    const double dv =
                        (cval->type == ValueType::kDouble)
                            ? cval->value.double_value
                            : static_cast<double>(cval->value.int_value);
                    if (std::isnan(dv)) {
                      continue;
                    }
                    auto& ld = local_dbl[pcol];
                    if (op == BinaryOperation::kGreaterThan ||
                        op == BinaryOperation::kGreaterThanEquals ||
                        op == BinaryOperation::kEquals) {
                      ld.first = ld.first ? std::max(*ld.first, dv) : dv;
                    }
                    if (op == BinaryOperation::kLessThan ||
                        op == BinaryOperation::kLessThanEquals ||
                        op == BinaryOperation::kEquals) {
                      ld.second = ld.second ? std::min(*ld.second, dv) : dv;
                    }
                  } else if ((vt == ValueType::kInt64 ||
                              vt == ValueType::kDate) &&
                             (cval->type == ValueType::kInt64 ||
                              cval->type == ValueType::kDate)) {
                    const int64_t iv = cval->value.int_value;
                    auto& li = local_int[pcol];
                    if (op == BinaryOperation::kGreaterThan ||
                        op == BinaryOperation::kGreaterThanEquals ||
                        op == BinaryOperation::kEquals) {
                      li.first = li.first ? std::max(*li.first, iv) : iv;
                    }
                    if (op == BinaryOperation::kLessThan ||
                        op == BinaryOperation::kLessThanEquals ||
                        op == BinaryOperation::kEquals) {
                      li.second = li.second ? std::min(*li.second, iv) : iv;
                    }
                  }
                }
              }

              for (auto& [pcol, s] : local_str) {
                auto& u = r_str_union[pcol];
                ++u.first;
                u.second.insert(s.begin(), s.end());
              }
              for (auto& [pcol, ld] : local_dbl) {
                auto& env = r_dbl_env[pcol];
                if (ld.first) {
                  ++env.lo_cnt;
                  env.min_lo = std::min(env.min_lo, *ld.first);
                }
                if (ld.second) {
                  ++env.hi_cnt;
                  env.max_hi = std::max(env.max_hi, *ld.second);
                }
              }
              for (auto& [pcol, li] : local_int) {
                auto& env = r_int_env[pcol];
                if (li.first) {
                  ++env.lo_cnt;
                  env.min_lo = std::min(env.min_lo, *li.first);
                }
                if (li.second) {
                  ++env.hi_cnt;
                  env.max_hi = std::max(env.max_hi, *li.second);
                }
              }
            }

            for (const auto& [pcol, u] : r_str_union) {
              if (u.first == rnb && !u.second.empty() &&
                  u.second.size() <= 32) {
                str_preds.push_back({.col = pcol,
                                     .values = std::vector<std::string>(
                                         u.second.begin(), u.second.end())});
              }
            }
            for (const auto& [pcol, env] : r_dbl_env) {
              if (env.lo_cnt == rnb || env.hi_cnt == rnb) {
                PaxDoubleRangePred dp{.col = pcol};
                if (env.lo_cnt == rnb) {
                  dp.has_lo = true;
                  dp.lo_inclusive = true;
                  dp.lo = env.min_lo;
                }
                if (env.hi_cnt == rnb) {
                  dp.has_hi = true;
                  dp.hi_inclusive = true;
                  dp.hi = env.max_hi;
                }
                dbl_preds.push_back(dp);
              }
            }
            for (const auto& [pcol, env] : r_int_env) {
              if (env.lo_cnt == rnb || env.hi_cnt == rnb) {
                PaxIntRangePred ip{.col = pcol};
                if (env.lo_cnt == rnb) {
                  ip.has_lo = true;
                  ip.lo_inclusive = true;
                  ip.lo = env.min_lo;
                }
                if (env.hi_cnt == rnb) {
                  ip.has_hi = true;
                  ip.hi_inclusive = true;
                  ip.hi = env.max_hi;
                }
                int_preds.push_back(ip);
              }
            }
          }
        }
      }

      if (!str_preds.empty() || !dbl_preds.empty() || !int_preds.empty()) {
        const auto pax_t0 = std::chrono::steady_clock::now();
        const int threads = ParsePaxJitThreadsEnv(static_cast<int>(
            ParallelWorkerCount(std::numeric_limits<size_t>::max())));

        // Prefer zero-copy direct execution on `.tlcs` mmap `pax_native_bytes`
        // or in-memory `pax_native` blocks without rebuilding a `PaxChunk`.
        std::optional<PaxJitFilterRowsResult> filtered_opt;
        if (!lstable_store->blocks.empty()) {
          std::vector<slot_t> needed_pcols;
          needed_pcols.reserve(int_preds.size() + dbl_preds.size() +
                               str_preds.size());
          for (const auto& p : int_preds) {
            needed_pcols.push_back(p.col);
          }
          for (const auto& p : dbl_preds) {
            needed_pcols.push_back(p.col);
          }
          for (const auto& p : str_preds) {
            needed_pcols.push_back(p.col);
          }
          std::sort(needed_pcols.begin(), needed_pcols.end());
          needed_pcols.erase(
              std::unique(needed_pcols.begin(), needed_pcols.end()),
              needed_pcols.end());

          const size_t nblocks = lstable_store->blocks.size();
          const size_t stride = tschema.ColumnCount() + 1;
          bool all_native = !needed_pcols.empty();
          std::vector<uint32_t> block_rows(nblocks, 0);
          std::vector<PaxNativeColBlockRef> grid_cols;
          if (all_native) {
            grid_cols.resize(nblocks * stride);
            for (size_t bi = 0; bi < nblocks && all_native; ++bi) {
              const auto& blk = lstable_store->blocks[bi];
              block_rows[bi] = blk.row_count;
              if (blk.row_count == 0) {
                continue;
              }
              for (const slot_t pcol : needed_pcols) {
                if (pcol == 0) {
                  all_native = false;
                  break;
                }
                const auto full_c = static_cast<size_t>(pcol - 1);
                if (!blk.columns.Contains(full_c)) {
                  all_native = false;
                  break;
                }
                const auto& col = blk.columns[full_c];
                if (col.has_null || (col.pax_native_bytes.empty() &&
                                     col.pax_native == nullptr)) {
                  all_native = false;
                  break;
                }
                auto& ref = grid_cols[(bi * stride) + pcol];
                ref.raw_bytes = col.pax_native_bytes;
                ref.owned_block = col.pax_native.get();
                ref.has_null = col.has_null;
                ref.has_min_max = col.has_min_max;
                ref.has_double_min_max = col.has_double_min_max && !col.has_nan;
                ref.min_int = col.min_int;
                ref.max_int = col.max_int;
                ref.min_double = col.min_double;
                ref.max_double = col.max_double;
              }
            }
          }
          if (all_native) {
            PaxNativeGrid grid{
                .block_count = static_cast<uint32_t>(nblocks),
                .col_count = static_cast<uint32_t>(stride),
                .block_rows = block_rows.data(),
                .cols = grid_cols.data(),
            };
            filtered_opt = PaxCompressedJit::FilterRowIndicesNativeGrid(
                grid, int_preds, dbl_preds, str_preds, threads);
            if (filtered_opt && !filtered_opt->status.ok()) {
              if (error != nullptr) {
                *error = filtered_opt->status;
              }
              return true;
            }
          }
        }
        if (!filtered_opt) {
          if (auto pax = lstable_store->TryGetCachedFullPaxChunk()) {
            filtered_opt = PaxCompressedJit::FilterRowIndices(
                *pax, int_preds, dbl_preds, str_preds, threads);
            if (filtered_opt && !filtered_opt->status.ok()) {
              if (error != nullptr) {
                *error = filtered_opt->status;
              }
              return true;
            }
          }
        }
        if (filtered_opt) {
          if (!filtered_opt->status.ok()) {
            if (error != nullptr) {
              *error = filtered_opt->status;
            }
            return true;
          }
          const auto& filtered = *filtered_opt;
          const auto pax_t1 = std::chrono::steady_clock::now();
          const size_t nsurv = filtered.row_indices.size();
          // Always reuse the already-computed surviving row indices instead
          // of discarding them when selectivity > 1/4 and re-scanning the
          // entire store.
          {
            const size_t ncols = result_schema.ColumnCount();
            std::vector<slot_t> proj_to_full(ncols);
            for (size_t c = 0; c < ncols; ++c) {
              proj_to_full[c] =
                  (projection != nullptr && c < projection->size())
                      ? (*projection)[c]
                      : static_cast<slot_t>(c);
            }
            std::vector<slot_t> needed_cols = proj_to_full;
            if (active_lstable_rf != nullptr && full_key_column.has_value()) {
              needed_cols.push_back(*full_key_column);
            }
            std::sort(needed_cols.begin(), needed_cols.end());
            needed_cols.erase(
                std::unique(needed_cols.begin(), needed_cols.end()),
                needed_cols.end());

            std::vector<uint64_t> block_starts(lstable_store->blocks.size() + 1,
                                               0);
            for (size_t b = 0; b < lstable_store->blocks.size(); ++b) {
              block_starts[b + 1] =
                  block_starts[b] + lstable_store->blocks[b].row_count;
            }

            bool use_columnar_gather = columnar_output && ncols > 0 &&
                                       Relation::HasAmpleMemoryBudget();
            for (size_t c = 0; c < ncols && use_columnar_gather; ++c) {
              const Column& col = result_schema.GetColumn(c);
              const ValueType vt = col.Type();
              if ((vt != ValueType::kInt64 && vt != ValueType::kDate &&
                   vt != ValueType::kDouble && vt != ValueType::kVarChar) ||
                  col.IsUnsigned()) {
                use_columnar_gather = false;
              }
            }
            const bool can_try_bc_filter =
                use_columnar_gather && scan_filter->simple.empty() &&
                scan_filter->prefix_in.empty() &&
                scan_filter->prebuilt_membership.empty() &&
                scan_filter->prebuilt_scalar_compare.empty() &&
                scan_filter->disjunctive_branches.empty() &&
                scan_filter->residual_bytecode.has_value() &&
                scan_filter->residual_bytecode->FastInterpretable();

            const size_t nmat_workers =
                (threads > 1 && nsurv >= 256)
                    ? std::min<size_t>(static_cast<size_t>(threads),
                                       (nsurv + 255) / 256)
                    : 1;
            std::vector<std::vector<Row>> shard_rows(
                use_columnar_gather ? 0 : nmat_workers);
            std::vector<ColumnarTable> shard_columnar(
                use_columnar_gather ? nmat_workers : 0);
            std::vector<Status> shard_err(nmat_workers, Status::kSuccess);

            auto mat_worker = [&](size_t wid) {
              const size_t begin = (wid * nsurv) / nmat_workers;
              const size_t end = ((wid + 1) * nsurv) / nmat_workers;
              if (begin >= end) {
                return;
              }
              LSTableStore::LazyBlockScratch scratch;
              const uint32_t first_gi = filtered.row_indices[begin];
              auto it =
                  std::upper_bound(block_starts.begin(), block_starts.end(),
                                   static_cast<uint64_t>(first_gi));
              size_t bi =
                  (it == block_starts.begin())
                      ? 0
                      : static_cast<size_t>((it - block_starts.begin()) - 1);
              const LSTablePageBlock* cur_blk = nullptr;
              size_t cur_blk_idx = std::numeric_limits<size_t>::max();
              ColumnLookupCache lookup_cache;
              std::vector<Value> row_vals;
              row_vals.reserve(ncols);
              Status filter_status = Status::kSuccess;

              if (use_columnar_gather) {
                ColumnarChunk cur_chunk;
                bool cur_init = false;
                auto flush_chunk = [&]() -> bool {
                  if (!cur_init || cur_chunk.rows == 0) {
                    return true;
                  }
                  const Status append_st =
                      shard_columnar[wid].TryAppendChunkStatus(
                          std::move(cur_chunk));
                  cur_chunk = ColumnarChunk{};
                  cur_init = false;
                  if (!append_st.ok()) {
                    shard_err[wid] = append_st;
                    return false;
                  }
                  return true;
                };

                std::vector<uint32_t> blk_sel;
                std::vector<uint32_t> passed_sel;
                std::vector<BytecodeColumnView> bc_views;
                std::vector<int64_t> bc_out_ints;
                std::vector<uint8_t> bc_out_nulls;
                std::vector<Value> bc_out_fallback;

                auto process_block = [&](const LSTablePageBlock& blk) -> bool {
                  if (blk_sel.empty()) {
                    return true;
                  }
                  passed_sel.clear();
                  bool filtered_by_bc = false;
                  if (can_try_bc_filter) {
                    bc_views.resize(ncols);
                    bool views_ok = true;
                    for (size_t c = 0; c < ncols; ++c) {
                      const auto& cb = blk.columns[proj_to_full[c]];
                      const ValueType vt = result_schema.GetColumn(c).Type();
                      BytecodeColumnView v{};
                      if (cb.type == ValueType::kNull) {
                        v.type = ValueType::kNull;
                        v.has_null = true;
                        v.is_uniform = true;
                      } else if (cb.is_unsigned || !cb.HasRawIntCells() ||
                                 cb.type != vt ||
                                 (vt != ValueType::kInt64 &&
                                  vt != ValueType::kDate &&
                                  vt != ValueType::kDouble)) {
                        views_ok = false;
                        break;
                      } else {
                        v.type = vt;
                        v.is_uniform = true;
                        v.has_null = cb.has_null;
                        if (cb.has_null) {
                          v.nulls = !cb.nulls_view.empty()
                                        ? cb.nulls_view.data()
                                        : (cb.nulls.empty() ? nullptr
                                                            : cb.nulls.data());
                          if (v.nulls == nullptr) {
                            views_ok = false;
                            break;
                          }
                        }
                        if (vt == ValueType::kDouble) {
                          v.raw_double_bits = cb.int_cells.data();
                        } else {
                          v.ints = cb.int_cells.data();
                        }
                      }
                      bc_views[c] = v;
                    }
                    if (views_ok) {
                      bc_out_ints.clear();
                      bc_out_nulls.clear();
                      bc_out_fallback.clear();
                      BytecodeColumnSink sink;
                      sink.ints = &bc_out_ints;
                      sink.nulls = &bc_out_nulls;
                      sink.fallback = &bc_out_fallback;
                      Status bc_err = Status::kSuccess;
                      const auto st = scan_filter->residual_bytecode
                                          ->TryEvaluateColumnarBatch(
                                              bc_views, blk_sel.data(),
                                              blk_sel.size(), &sink, &bc_err);
                      if (st == BytecodeProgram::FastEval::kDone) {
                        filtered_by_bc = true;
                        passed_sel.reserve(blk_sel.size());
                        if (sink.is_uniform && sink.type == ValueType::kInt64 &&
                            bc_out_ints.size() == blk_sel.size()) {
                          if (!sink.has_null) {
                            for (size_t i = 0; i < blk_sel.size(); ++i) {
                              if (bc_out_ints[i] != 0) {
                                passed_sel.push_back(blk_sel[i]);
                              }
                            }
                          } else {
                            for (size_t i = 0; i < blk_sel.size(); ++i) {
                              if (bc_out_nulls[i] == 0 && bc_out_ints[i] != 0) {
                                passed_sel.push_back(blk_sel[i]);
                              }
                            }
                          }
                        } else if (!sink.is_uniform &&
                                   bc_out_fallback.size() == blk_sel.size()) {
                          for (size_t i = 0; i < blk_sel.size(); ++i) {
                            if (!bc_out_fallback[i].IsNull() &&
                                bc_out_fallback[i].Truthy()) {
                              passed_sel.push_back(blk_sel[i]);
                            }
                          }
                        }
                      }
                      // On kError or kUnsupported, fall through to
                      // MatchScanFilter so tolerant-WHERE error suppression
                      // and canonical fallback semantics are preserved.
                    }
                  }
                  if (!filtered_by_bc) {
                    passed_sel.reserve(blk_sel.size());
                    for (const uint32_t lr : blk_sel) {
                      row_vals.clear();
                      for (size_t c = 0; c < ncols; ++c) {
                        const auto& cb = blk.columns[proj_to_full[c]];
                        if (cb.type == ValueType::kNull || cb.IsNull(lr)) {
                          row_vals.emplace_back();
                          continue;
                        }
                        switch (result_schema.GetColumn(c).Type()) {
                          case ValueType::kInt64: {
                            Value v(cb.IntAt(lr));
                            if (cb.is_unsigned) {
                              v.SetUnsigned();
                            }
                            row_vals.push_back(std::move(v));
                            break;
                          }
                          case ValueType::kDate:
                            row_vals.push_back(
                                Value::DateFromDays(cb.IntAt(lr)));
                            break;
                          case ValueType::kDouble: {
                            const int64_t bits = cb.IntAt(lr);
                            double d = 0.0;
                            std::memcpy(&d, &bits, sizeof(d));
                            row_vals.emplace_back(d);
                            break;
                          }
                          case ValueType::kVarChar:
                            row_vals.emplace_back(
                                std::string(cb.VarcharAt(lr)));
                            break;
                          default:
                            row_vals.emplace_back();
                            break;
                        }
                      }
                      Row row(row_vals);
                      if (MatchScanFilter(row, result_schema, *scan_filter,
                                          outer, context, ctes, &filter_status,
                                          &lookup_cache)) {
                        passed_sel.push_back(lr);
                      } else if (filter_status != Status::kSuccess) {
                        shard_err[wid] = filter_status;
                        return false;
                      }
                    }
                  }
                  if (passed_sel.empty()) {
                    return true;
                  }

                  // Gather surviving rows directly into typed ColumnarColumn
                  // buffers (preserving dictionary/zero-copy slices for
                  // resident blocks, and arena-backed strings for lazy blocks).
                  size_t off = 0;
                  while (off < passed_sel.size()) {
                    if (!cur_init) {
                      cur_chunk.InitFromSchema(result_schema, 0);
                      cur_init = true;
                    }
                    const size_t prev_rows = cur_chunk.rows;
                    const size_t n = std::min(kColumnarChunkRows - prev_rows,
                                              passed_sel.size() - off);
                    const uint32_t* sel_slice = passed_sel.data() + off;
                    if (!lstable_store->is_block_lazy) {
                      cur_chunk.AppendKeepaliveUnique(lstable_store);
                      for (size_t c = 0; c < ncols; ++c) {
                        AppendLSTableColumnSlice(
                            blk.columns[proj_to_full[c]], lstable_store, 0,
                            sel_slice, n, &cur_chunk.columns[c], prev_rows);
                      }
                    } else {
                      for (size_t c = 0; c < ncols; ++c) {
                        const auto& cb = blk.columns[proj_to_full[c]];
                        ColumnarColumn& dst = cur_chunk.columns[c];
                        if (cb.type == ValueType::kNull) {
                          for (size_t i = 0; i < n; ++i) {
                            dst.AppendNull(prev_rows + i);
                          }
                          continue;
                        }
                        if (dst.type == ValueType::kInt64 ||
                            dst.type == ValueType::kDate) {
                          if (dst.ints.capacity() < prev_rows + n) {
                            dst.ints.reserve(
                                std::max(kColumnarChunkRows, prev_rows + n));
                          }
                        } else if (dst.type == ValueType::kDouble) {
                          if (dst.doubles.capacity() < prev_rows + n) {
                            dst.doubles.reserve(
                                std::max(kColumnarChunkRows, prev_rows + n));
                          }
                        } else if (dst.type == ValueType::kVarChar) {
                          if (dst.strings.capacity() < prev_rows + n) {
                            dst.strings.reserve(
                                std::max(kColumnarChunkRows, prev_rows + n));
                          }
                        }
                        for (size_t i = 0; i < n; ++i) {
                          const uint32_t lr = sel_slice[i];
                          if (cb.IsNull(lr)) {
                            dst.AppendNull(prev_rows + i);
                            continue;
                          }
                          if (dst.has_null) {
                            dst.nulls.push_back(0);
                          }
                          if (dst.type == ValueType::kInt64 ||
                              dst.type == ValueType::kDate) {
                            dst.ints.push_back(cb.IntAt(lr));
                          } else if (dst.type == ValueType::kDouble) {
                            dst.doubles.push_back(
                                std::bit_cast<double>(cb.IntAt(lr)));
                          } else if (dst.type == ValueType::kVarChar) {
                            dst.strings.push_back(dst.EnsureLocalArena()->Store(
                                cb.VarcharAt(lr)));
                          }
                        }
                      }
                    }
                    cur_chunk.rows += n;
                    off += n;
                    if (cur_chunk.rows >= kColumnarChunkRows) {
                      if (!flush_chunk()) {
                        return false;
                      }
                    }
                  }
                  return true;
                };

                size_t idx = begin;
                while (idx < end && shard_err[wid].ok()) {
                  const uint32_t first_block_gi = filtered.row_indices[idx];
                  while (bi < lstable_store->blocks.size() &&
                         first_block_gi >= block_starts[bi + 1]) {
                    ++bi;
                  }
                  if (bi >= lstable_store->blocks.size()) {
                    break;
                  }
                  if (const Status ts =
                          Transaction::CheckThreadStatementTimeout();
                      ts != Status::kSuccess) {
                    shard_err[wid] = ts;
                    return;
                  }
                  cur_blk = lstable_store->is_block_lazy
                                ? lstable_store->MaterializeBlockView(
                                      bi, &scratch, needed_cols)
                                : &lstable_store->blocks[bi];
                  const uint64_t blk_begin_gi = block_starts[bi];
                  const uint64_t blk_end_gi = block_starts[bi + 1];
                  blk_sel.clear();
                  while (idx < end && filtered.row_indices[idx] < blk_end_gi) {
                    const auto lr = static_cast<uint32_t>(
                        filtered.row_indices[idx] - blk_begin_gi);
                    ++idx;
                    if (cur_blk == nullptr) {
                      continue;
                    }
                    if (active_lstable_rf != nullptr &&
                        full_key_column.has_value()) {
                      const auto& kcol = cur_blk->columns[*full_key_column];
                      if (kcol.IsNull(lr) ||
                          active_lstable_rf->Reject(kcol.IntAt(lr))) {
                        continue;
                      }
                    }
                    blk_sel.push_back(lr);
                  }
                  if (cur_blk != nullptr && !process_block(*cur_blk)) {
                    return;
                  }
                }
                flush_chunk();
                return;
              }

              auto& out_rows = shard_rows[wid];
              out_rows.reserve(end - begin);

              for (size_t idx = begin; idx < end; ++idx) {
                const uint32_t gi = filtered.row_indices[idx];
                while (bi < lstable_store->blocks.size() &&
                       gi >= block_starts[bi + 1]) {
                  ++bi;
                }
                if (bi >= lstable_store->blocks.size()) {
                  break;
                }
                if (cur_blk_idx != bi) {
                  if (const Status ts =
                          Transaction::CheckThreadStatementTimeout();
                      ts != Status::kSuccess) {
                    shard_err[wid] = ts;
                    return;
                  }
                  cur_blk = lstable_store->is_block_lazy
                                ? lstable_store->MaterializeBlockView(
                                      bi, &scratch, needed_cols)
                                : &lstable_store->blocks[bi];
                  cur_blk_idx = bi;
                }
                if (cur_blk == nullptr) {
                  continue;
                }
                const auto lr = static_cast<uint32_t>(gi - block_starts[bi]);
                if (active_lstable_rf != nullptr &&
                    full_key_column.has_value()) {
                  const auto& kcol = cur_blk->columns[*full_key_column];
                  if (kcol.IsNull(lr) ||
                      active_lstable_rf->Reject(kcol.IntAt(lr))) {
                    continue;
                  }
                }
                row_vals.clear();
                for (size_t c = 0; c < ncols; ++c) {
                  const auto& cb = cur_blk->columns[proj_to_full[c]];
                  if (cb.IsNull(lr)) {
                    row_vals.emplace_back();
                    continue;
                  }
                  switch (result_schema.GetColumn(c).Type()) {
                    case ValueType::kInt64: {
                      Value v(cb.IntAt(lr));
                      if (cb.is_unsigned) {
                        v.SetUnsigned();
                      }
                      row_vals.push_back(std::move(v));
                      break;
                    }
                    case ValueType::kDate:
                      row_vals.push_back(Value::DateFromDays(cb.IntAt(lr)));
                      break;
                    case ValueType::kDouble: {
                      const int64_t bits = cb.IntAt(lr);
                      double d = 0.0;
                      std::memcpy(&d, &bits, sizeof(d));
                      row_vals.emplace_back(d);
                      break;
                    }
                    case ValueType::kVarChar:
                      row_vals.emplace_back(std::string(cb.VarcharAt(lr)));
                      break;
                    default:
                      row_vals.emplace_back();
                      break;
                  }
                }
                Row row(row_vals);
                if (MatchScanFilter(row, result_schema, *scan_filter, outer,
                                    context, ctes, &filter_status,
                                    &lookup_cache)) {
                  out_rows.push_back(std::move(row));
                } else if (filter_status != Status::kSuccess) {
                  shard_err[wid] = filter_status;
                  return;
                }
              }
            };

            if (nmat_workers == 1) {
              mat_worker(0);
            } else {
              const Status par_st = RunParallelTasks(nmat_workers, mat_worker);
              (void)par_st;
            }

            for (size_t w = 0; w < nmat_workers; ++w) {
              if (shard_err[w] != Status::kSuccess) {
                if (error != nullptr) {
                  *error = shard_err[w];
                }
                return true;
              }
            }
            size_t total_out = 0;
            if (use_columnar_gather) {
              auto merged = std::make_shared<ColumnarTable>();
              for (size_t w = 0; w < nmat_workers; ++w) {
                const Status merge_st =
                    merged->TryAppendTableStatus(std::move(shard_columnar[w]));
                if (!merge_st.ok()) {
                  if (error != nullptr && error->ok()) {
                    *error = merge_st;
                  }
                  return true;
                }
              }
              total_out = merged->total_rows;
              bool all_uniform_non_null = false;
              if (total_out > 0) {
                result->schema = RefineSchemaFromColumnarTable(
                    result_schema, *merged, &all_uniform_non_null);
              } else {
                result->schema = result_schema;
              }
              result->SetColumnarTable(std::move(merged), all_uniform_non_null);
              result->peak_intermediate_rows =
                  std::max(result->peak_intermediate_rows, total_out);
            } else {
              for (const auto& sr : shard_rows) {
                total_out += sr.size();
              }
              result->schema = result_schema;
              result->rows.reserve(total_out);
              for (auto& sr : shard_rows) {
                for (auto& r : sr) {
                  result->AddRow(std::move(r));
                }
              }
            }
            if (::tinylamb::platform::EnvTruthy("TINYLAMB_FUSION_DEBUG")) {
              const double jit_ms =
                  std::chrono::duration<double, std::milli>(pax_t1 - pax_t0)
                      .count();
              const double mat_ms =
                  std::chrono::duration<double, std::milli>(
                      std::chrono::steady_clock::now() - pax_t1)
                      .count();
              // NOLINTNEXTLINE(cert-err33-c)
              std::fprintf(
                  stderr,
                  "[pax-jit-scan] rows=%llu surv=%zu out=%zu "
                  "jit_ms=%.3f mat_ms=%.3f str=%zu dbl=%zu int=%zu\n",
                  static_cast<unsigned long long>(lstable_store->total_rows),
                  nsurv, total_out, jit_ms, mat_ms, str_preds.size(),
                  dbl_preds.size(), int_preds.size());
            }
            if (context.execution_runtime() != nullptr) {
              context.execution_runtime()->scan_rows +=
                  lstable_store->total_rows;
              context.execution_runtime()->scan_output_rows += total_out;
            }
            return true;
          }
        }
      }
    }
  }

  std::vector<Table::ScanMorsel> morsels;
  TableLease scan_lease;
  size_t workers = 1;
  bool zm_pruned = false;
  size_t lstable_blocks_per_morsel = 8;
  enum class PageMorselsOutcome : uint8_t { kReady, kEmptyTrue, kBailFalse };
  const auto prepare_page_morsels = [&]() -> PageMorselsOutcome {
    Status morsel_status = Status::kSuccess;
    morsels = table.BuildScanMorsels(context.txn_, 8, &morsel_status);
    if (morsel_status != Status::kSuccess) {
      if (error != nullptr) {
        *error = std::move(morsel_status);
      }
      return PageMorselsOutcome::kBailFalse;
    }
    // Lean proof: lean/TinylambOpt/VectorizedJoinAndPruning.lean
    //   (page_zone_map_rf_prune_sound, page_zone_map_list_prune_sound)
    if (!page_rfs.empty() && context.txn_.IsReadOnly() &&
        !context.txn_.IsFailed() && !table.RowsRewrittenInPlace() &&
        !context.txn_.HasAnyPageVersionChains()) {
      std::shared_ptr<const TablePageDirectory> dir =
          table.GetCleanPageDirectory();
      if (dir != nullptr && dir->layout_generation != 0 &&
          dir->layout_generation == table.LayoutGeneration() &&
          dir->first_pid == table.FirstPageId() && dir->page_ids.size() >= 64) {
        slot_t build_col = page_rfs[0].first;
        uint64_t best_span = std::numeric_limits<uint64_t>::max();
        for (const auto& [fcol, rf] : page_rfs) {
          const uint64_t span = rf->has_bounds() && rf->Hi() >= rf->Lo()
                                    ? static_cast<uint64_t>(rf->Hi()) -
                                          static_cast<uint64_t>(rf->Lo())
                                    : std::numeric_limits<uint64_t>::max() - 1;
          if (span < best_span) {
            best_span = span;
            build_col = fcol;
          }
        }
        if (dir->GetColIntBounds(build_col) == nullptr) {
          // Lazily compute per-page [min, max] for this integer/date column
          // once per table layout generation in parallel.
          const size_t total_pages = dir->page_ids.size();
          auto built = std::make_shared<TablePageDirectory::IntBoundsVec>(
              total_pages,
              std::pair<int64_t, int64_t>{std::numeric_limits<int64_t>::max(),
                                          std::numeric_limits<int64_t>::min()});
          const std::optional<std::vector<slot_t>> one_col_proj(
              std::vector<slot_t>{build_col});
          const Column& kc = table.GetSchema().GetColumn(build_col);
          const std::vector<ValueType> one_types{kc.Type()};
          const std::vector<bool> one_unsigned{kc.IsUnsigned()};
          const size_t zm_workers = std::max<size_t>(
              1,
              std::min<size_t>(total_pages, ParallelWorkerCount(total_pages)));
          std::atomic<size_t> next_pi{0};
          std::vector<Status> zm_errs(zm_workers, Status::kSuccess);
          const Status par_st = RunParallelTasks(zm_workers, [&](size_t w) {
            TypedCellBatch batch;
            batch.Configure(1, one_types, one_unsigned);
            Table::ScanMorsel one_page(1);
            while (zm_errs[w].ok()) {
              const size_t p0 =
                  next_pi.fetch_add(32, std::memory_order_relaxed);
              if (p0 >= total_pages) {
                break;
              }
              const size_t p1 = std::min(total_pages, p0 + 32);
              for (size_t pi = p0; pi < p1 && zm_errs[w].ok(); ++pi) {
                one_page[0] = dir->page_ids[pi];
                int64_t pmin = std::numeric_limits<int64_t>::max();
                int64_t pmax = std::numeric_limits<int64_t>::min();
                Iterator iter = table.BeginMorselScan(
                    context.txn_, one_page, one_col_proj, nullptr, std::nullopt,
                    nullptr, nullptr, ValueType::kNull);
                while (iter.IsValid()) {
                  batch.Reset();
                  const size_t n = iter.DecodeNextTypedBatch(&batch, 2048);
                  if (n == 0) {
                    // End of scan or a decode failure: the iterator keeps a
                    // sticky Status, checked just below via iter.GetStatus()
                    // and propagated into zm_errs. A zero-row batch is never
                    // mistaken for a successful read of corrupt input.
                    break;
                  }
                  const int64_t* cp = batch.cells.data();
                  const uint8_t* np = batch.nulls.data();
                  for (size_t r = 0; r < n; ++r) {
                    if (np[r] == 0) {
                      const int64_t v = cp[r];
                      pmin = std::min(v, pmin);
                      pmax = std::max(v, pmax);
                    }
                  }
                }
                const Status ist = iter.GetStatus();
                if (!ist.ok()) {
                  zm_errs[w] = ist;
                  break;
                }
                (*built)[pi] = {pmin, pmax};
              }
            }
          });
          Status zm_err = par_st;
          if (zm_err.ok()) {
            for (const Status& e : zm_errs) {
              if (!e.ok()) {
                zm_err = e;
                break;
              }
            }
          }
          if (!zm_err.ok()) {
            if (error != nullptr) {
              *error = std::move(zm_err);
            }
            return PageMorselsOutcome::kBailFalse;
          }
          if (table.LayoutGeneration() == dir->layout_generation) {
            dir->SetColIntBounds(build_col, built);
          }
        }
        std::vector<
            std::pair<std::shared_ptr<const TablePageDirectory::IntBoundsVec>,
                      const RuntimeFilterGroup*>>
            active_zm_rfs;
        for (const auto& [fcol, rf] : page_rfs) {
          auto b = dir->GetColIntBounds(fcol);
          if (b != nullptr && b->size() == dir->page_ids.size()) {
            active_zm_rfs.emplace_back(std::move(b), rf);
          }
        }
        if (!active_zm_rfs.empty()) {
          std::vector<page_id_t> surviving;
          for (size_t pi = 0; pi < dir->page_ids.size(); ++pi) {
            bool rejected = false;
            for (const auto& [b, rf] : active_zm_rfs) {
              const auto [bmin, bmax] = (*b)[pi];
              if (bmin > bmax || rf->RejectRange(bmin, bmax)) {
                rejected = true;
                break;
              }
            }
            if (!rejected) {
              surviving.push_back(dir->page_ids[pi]);
            }
          }
          if (surviving.empty()) {
            result->schema = result_schema;
            if (columnar_output) {
              result->columnar = std::make_shared<ColumnarTable>();
            }
            return PageMorselsOutcome::kEmptyTrue;
          }
          const size_t ppm = std::clamp<size_t>(surviving.size() / 64, 1, 8);
          std::vector<Table::ScanMorsel> pruned;
          pruned.reserve((surviving.size() + ppm - 1) / ppm);
          for (const page_id_t pid : surviving) {
            if (pruned.empty() || pruned.back().size() == ppm) {
              pruned.emplace_back();
              pruned.back().reserve(ppm);
            }
            pruned.back().push_back(pid);
          }
          morsels = std::move(pruned);
          zm_pruned = true;
        }
      }
    }
    workers = ParallelWorkerCount(
        std::min<size_t>(std::max<size_t>(1, morsels.size()), row_workers));
    if (!zm_pruned && (workers <= 1 || morsels.size() < 2)) {
      return PageMorselsOutcome::kBailFalse;
    }
    workers = std::max<size_t>(1, workers);
    return PageMorselsOutcome::kReady;
  };
  if (lstable_store != nullptr) {
    lstable_blocks_per_morsel =
        std::clamp<size_t>(lstable_store->blocks.size() / 64, 1, 8);
    const size_t block_morsels = std::max<size_t>(
        1, (lstable_store->blocks.size() + lstable_blocks_per_morsel - 1) /
               lstable_blocks_per_morsel);
    if (lstable_store->total_rows < 4096 || block_morsels < 2) {
      workers = 1;
    } else {
      const size_t lstable_row_workers =
          std::max<size_t>(2, lstable_store->total_rows / 4096);
      workers = ParallelWorkerCount(
          std::min<size_t>(block_morsels, lstable_row_workers));
    }
  } else {
    if (!prefer_direct_tlcs_stream && row_workers <= 1) {
      return false;
    }
    StatusOr<TableLease> acquired_lease = table.AcquireLease(context.txn_.ID());
    if (!acquired_lease.HasValue()) {
      if (error != nullptr) {
        *error = acquired_lease.GetStatus();
      }
      return false;
    }
    scan_lease = acquired_lease.MoveValue();
    if (!prefer_direct_tlcs_stream) {
      const PageMorselsOutcome outcome = prepare_page_morsels();
      if (outcome == PageMorselsOutcome::kEmptyTrue) {
        return true;
      }
      if (outcome == PageMorselsOutcome::kBailFalse) {
        return false;
      }
    }
  }

  std::vector<Relation> shards(workers);
  // These counters are updated for every accepted/rejected row. Adjacent
  // size_t arrays make workers invalidate the same cache line continuously.
  struct alignas(64) ScanCounters {
    size_t seen{0};
    size_t out{0};
    size_t transfer_tested{0};
    size_t transfer_rejected{0};
  };
  std::vector<ScanCounters> shard_counts(workers);
  std::vector<uint8_t> worker_uniform_ok(workers,
                                         lstable_store != nullptr ? 1 : 0);
  // When every non-simple filter component compiled to context-free
  // bytecode, workers decide rows themselves; only rows whose program
  // raised are deferred for a contextual MatchScanFilter re-check.
  // Simple-only filters keep the original tight inline loop: the generic
  // worker evaluator adds measurable per-row overhead on multi-million-row
  // scans with nothing non-simple to evaluate.
  const bool worker_filter_disabled =
      ::tinylamb::platform::EnvTruthy("TINYLAMB_DISABLE_WORKER_FILTER");
  const bool has_post_simple_filter =
      filter_during_scan && scan_filter != nullptr &&
      (scan_filter->compile_decided_reject ||
       scan_filter->needs_unsigned_tagging || !scan_filter->prefix_in.empty() ||
       !scan_filter->prebuilt_membership.empty() ||
       !scan_filter->prebuilt_scalar_compare.empty() ||
       !scan_filter->residual.empty() ||
       !scan_filter->disjunctive_branches.empty());
  const WorkerScanFilterPrograms worker_programs =
      has_post_simple_filter && !worker_filter_disabled
          ? CompileWorkerFilter(*scan_filter, result_schema)
          : WorkerScanFilterPrograms{};
  std::vector<Relation> deferred_rows(worker_programs.complete ? workers : 0);
  for (Relation& deferred : deferred_rows) {
    deferred.schema = result_schema;
  }
  std::mutex error_mu;
  Status error_ex{Status::kSuccess};
  std::optional<std::vector<slot_t>> proj_opt;
  if (projection != nullptr) {
    proj_opt = *projection;
  }

  if (lstable_store != nullptr &&
      std::ranges::any_of(integer_peeks, [&](const auto& compare) {
        return compare.op == BinaryOperation::kEquals &&
               !lstable_store->MayContainInteger(compare.column,
                                                 compare.constant);
      })) {
    result->schema = result_schema;
    if (error != nullptr) {
      *error = Status::kSuccess;
    }
    return true;
  }

  struct ScanIntInterval {
    slot_t column;
    int64_t lo{std::numeric_limits<int64_t>::min()};
    int64_t hi{std::numeric_limits<int64_t>::max()};
    bool empty{false};
  };
  std::vector<ScanIntInterval> scan_intervals;
  scan_intervals.reserve(integer_peeks.size());
  for (const auto& peek : integer_peeks) {
    if (peek.op == BinaryOperation::kNotEquals) {
      continue;
    }
    auto it = std::ranges::find(scan_intervals, peek.column,
                                &ScanIntInterval::column);
    if (it == scan_intervals.end()) {
      scan_intervals.push_back({peek.column});
      it = std::prev(scan_intervals.end());
    }
    const int64_t k = peek.constant;
    switch (peek.op) {
      case BinaryOperation::kEquals:
        it->lo = std::max(it->lo, k);
        it->hi = std::min(it->hi, k);
        break;
      case BinaryOperation::kGreaterThanEquals:
        it->lo = std::max(it->lo, k);
        break;
      case BinaryOperation::kLessThanEquals:
        it->hi = std::min(it->hi, k);
        break;
      case BinaryOperation::kGreaterThan:
        if (k == std::numeric_limits<int64_t>::max()) {
          it->empty = true;
        } else {
          it->lo = std::max(it->lo, k + 1);
        }
        break;
      case BinaryOperation::kLessThan:
        if (k == std::numeric_limits<int64_t>::min()) {
          it->empty = true;
        } else {
          it->hi = std::min(it->hi, k - 1);
        }
        break;
      default:
        break;
    }
    it->empty = it->empty || it->lo > it->hi;
  }

  struct LSTableDictColFilter {
    slot_t column{0};
    bool allow_null{false};
    std::array<uint64_t, 4> pass_mask{};
    std::array<uint8_t, 256> pass{};
  };
  struct LSTableWideDictFilter {
    slot_t column{0};
    bool allow_null{false};
    std::vector<uint8_t> pass;
  };
  struct DisjBranchFilter {
    std::vector<LSTableDictColFilter> narrow_cols;
    std::vector<LSTableWideDictFilter> wide_cols;
  };
  struct LSTableDoubleZonePredicate {
    slot_t column{0};
    BinaryOperation op{BinaryOperation::kEquals};
    double constant{0.0};
  };
  struct LSTableIntColCompare {
    slot_t left_col{0};
    slot_t right_col{0};
    BinaryOperation op{BinaryOperation::kEquals};
  };
  struct LSTableExtraRf {
    slot_t column{0};
    const RuntimeFilterGroup* group{nullptr};
    bool negated{false};
    bool allow_null{false};
  };
  std::vector<LSTableDictColFilter> lstable_dict_filters;
  std::vector<LSTableWideDictFilter> lstable_wide_filters;
  lstable_wide_filters.reserve(
      (scan_filter != nullptr) ? scan_filter->simple.size() : 0);
  std::vector<DisjBranchFilter> lstable_disj_branches;
  std::vector<LSTableDoubleZonePredicate> lstable_double_zones;
  lstable_double_zones.reserve(
      (scan_filter != nullptr) ? scan_filter->simple.size() : 0);
  std::vector<LSTableIntColCompare> lstable_col_compares;
  lstable_col_compares.reserve(
      (scan_filter != nullptr) ? scan_filter->simple.size() : 0);
  std::vector<LSTableExtraRf> lstable_extra_rfs;
  std::vector<uint8_t> simple_covered_by_dict;
  std::vector<uint8_t> prefix_covered_by_dict;
  std::vector<uint8_t> prebuilt_membership_covered;
  bool disjunctive_covered_by_dict = false;

  const auto to_full_col = [&](slot_t proj_slot) -> slot_t {
    return projection != nullptr ? (*projection)[proj_slot] : proj_slot;
  };
  const auto eval_string_membership =
      [](std::string_view sv, const PrebuiltMembershipPredicate& pm) -> bool {
    const MembershipStringSet& strings = *pm.string_values;
    bool found = false;
    if (PlainStringComparable(sv)) {
      found = strings.contains(sv);
    } else {
      const Value probe{std::string(sv)};
      for (const std::string& member : strings) {
        StatusOr<Value> equal = TryBinary(BinaryOperation::kEquals, probe,
                                          Value(std::string(member)));
        if (equal.HasValue() && equal.Value().Truthy()) {
          found = true;
          break;
        }
      }
    }
    return found ? !pm.negated : (!pm.contains_null && pm.negated);
  };
  const auto eval_pm_null_pass =
      [](const PrebuiltMembershipPredicate& pm) noexcept -> bool {
    if (pm.string_values != nullptr) {
      return pm.string_values->empty() && !pm.contains_null && pm.negated;
    }
    if (pm.values != nullptr && pm.values->Empty() && !pm.contains_null) {
      return pm.negated;
    }
    return pm.existence && pm.negated;
  };
  const auto can_eval_pm_on_dict = [&](const PrebuiltMembershipPredicate& pm,
                                       const LSTableColumnDictionary& dict,
                                       const Column& col) noexcept -> bool {
    if (pm.runtime_filter != nullptr || pm.distinct_witness_minmax != nullptr ||
        pm.packed_pair_col2.has_value() || col.IsUnsigned() ||
        col.IsInterval()) {
      return false;
    }
    if (pm.string_values != nullptr) {
      return dict.value_type == ValueType::kVarChar;
    }
    if (pm.values == nullptr) {
      return false;
    }
    return (pm.domain_type == ValueType::kInt64 ||
            pm.domain_type == ValueType::kDate) &&
           dict.value_type == pm.domain_type;
  };
  const auto eval_pm_on_dict_code = [&](const PrebuiltMembershipPredicate& pm,
                                        const LSTableColumnDictionary& dict,
                                        size_t code) -> bool {
    if (pm.string_values != nullptr) {
      return eval_string_membership(dict.entries[code], pm);
    }
    const FlatIntSet& values = *pm.values;
    if (values.Empty() && !pm.contains_null) {
      return pm.negated;
    }
    const bool found = values.Contains(dict.IntEntryAt(code));
    return found ? !pm.negated : (!pm.contains_null && pm.negated);
  };
  const bool can_predecide_lstable =
      lstable_store != nullptr && filter_during_scan &&
      scan_filter != nullptr && !scan_filter->compile_decided_reject &&
      !scan_filter->needs_unsigned_tagging;
  // NULL tests depend only on the validated snapshot's null bitmap. Decide
  // them before allocating projected rows, including NOT (col IS NULL).
  const auto null_tests = can_predecide_lstable
                              ? BuildNullPeeks(*scan_filter, result_schema,
                                               projection, table.GetSchema())
                              : std::vector<NullPeekCompare>{};
  const bool residual_decided_by_null_tests =
      can_predecide_lstable &&
      null_tests.size() == scan_filter->residual.size();
  if (can_predecide_lstable) {
    simple_covered_by_dict.assign(scan_filter->simple.size(), 0);
    prefix_covered_by_dict.assign(scan_filter->prefix_in.size(), 0);
    prebuilt_membership_covered.assign(scan_filter->prebuilt_membership.size(),
                                       0);
    // size_t throughout: the vector is indexed by a slot_t column id and its
    // values are indices into lstable_dict_filters, so an int (with its
    // signed/unsigned narrowing cast) is both unnecessary and lossy.
    std::vector<size_t> col_to_df(table.GetSchema().ColumnCount(),
                                  std::numeric_limits<size_t>::max());
    const auto dict_size_of =
        [](const LSTableColumnDictionary& dict) noexcept -> size_t {
      if (dict.value_type == ValueType::kInt64 ||
          dict.value_type == ValueType::kDate) {
        return dict.IntEntryCount();
      }
      if (dict.value_type == ValueType::kDouble) {
        return dict.DoubleEntryCount();
      }
      return dict.StringEntryCount();
    };
    auto get_or_init_df = [&](slot_t full_col) -> LSTableDictColFilter& {
      if (col_to_df[full_col] == std::numeric_limits<size_t>::max()) {
        col_to_df[full_col] = lstable_dict_filters.size();
        LSTableDictColFilter df;
        df.column = full_col;
        df.allow_null = true;
        const auto& dict = lstable_store->dictionaries[full_col];
        const size_t ncodes = dict_size_of(dict);
        for (size_t code = 0; code < ncodes; ++code) {
          df.pass[code] = 1;
          df.pass_mask[code >> 6] |= uint64_t{1} << (code & 63);
        }
        lstable_dict_filters.push_back(df);
      }
      return lstable_dict_filters[col_to_df[full_col]];
    };
    const auto eval_pred_on_dict_code = [&](const SimpleComparePredicate& pred,
                                            const LSTableColumnDictionary& dict,
                                            size_t code,
                                            bool* supported) noexcept -> bool {
      *supported = false;
      if (pred.column_payload || pred.constant.IsNull()) {
        return false;
      }
      if (dict.value_type == ValueType::kVarChar &&
          pred.constant.type == ValueType::kVarChar &&
          !pred.constant.IsCaseInsensitive() &&
          (pred.op == BinaryOperation::kLike ||
           pred.op == BinaryOperation::kNotLike || pred.plain_string_payload)) {
        *supported = true;
        // `code` 0 doubles as the "is this predicate dictionary-decidable"
        // probe, so an empty dictionary (every row NULL, or a store built
        // under a tiny columnar budget) must not be indexed.
        if (code >= dict.StringEntryCount()) {
          return false;
        }
        const std::string_view text = dict.StringEntryAt(code);
        const std::string_view pat = pred.constant.value.varchar_value;
        if (pred.op == BinaryOperation::kLike ||
            pred.op == BinaryOperation::kNotLike) {
          const bool matched = FastLikeMatch(text, pat);
          return pred.op == BinaryOperation::kLike ? matched : !matched;
        }
        return ComparePositional(pred.op, text, pat);
      }
      if (dict.value_type == ValueType::kInt64 && pred.int_payload &&
          !pred.constant.IsUnsigned()) {
        *supported = true;
        const auto entries = dict.IntEntries();
        if (code >= entries.size()) {
          return false;
        }
        return ComparePositional(pred.op, entries[code], pred.int_constant);
      }
      if (dict.value_type == ValueType::kDouble && pred.double_payload) {
        *supported = true;
        const auto entries = dict.DoubleEntries();
        if (code >= entries.size()) {
          return false;
        }
        return ComparePositional(pred.op, entries[code], pred.double_constant);
      }
      return false;
    };
    for (size_t si = 0; si < scan_filter->simple.size(); ++si) {
      const SimpleComparePredicate& pred = scan_filter->simple[si];
      if (pred.column_payload) {
        const slot_t lfull = to_full_col(pred.column);
        const slot_t rfull = to_full_col(pred.right_column);
        if (lfull < table.GetSchema().ColumnCount() &&
            rfull < table.GetSchema().ColumnCount()) {
          const Column& lc = table.GetSchema().GetColumn(lfull);
          const Column& rc = table.GetSchema().GetColumn(rfull);
          if ((lc.Type() == ValueType::kInt64 ||
               lc.Type() == ValueType::kDate) &&
              (rc.Type() == ValueType::kInt64 ||
               rc.Type() == ValueType::kDate) &&
              !lc.IsUnsigned() && !rc.IsUnsigned()) {
            lstable_col_compares.push_back(LSTableIntColCompare{
                .left_col = lfull, .right_col = rfull, .op = pred.op});
            simple_covered_by_dict[si] = 1;
          }
        }
        continue;
      }
      if (pred.constant.IsNull()) {
        continue;
      }
      const slot_t full_col = to_full_col(pred.column);
      if (full_col >= table.GetSchema().ColumnCount()) {
        continue;
      }
      if (!pred.double_payload &&
          !table.GetSchema().GetColumn(full_col).IsUnsigned() &&
          (pred.constant.type == ValueType::kInt64 ||
           pred.constant.type == ValueType::kDate ||
           (pred.date_string_payload &&
            table.GetSchema().GetColumn(full_col).Type() ==
                ValueType::kDate))) {
        for (const IntegerPeekCompare& pk : integer_peeks) {
          if (pk.column == full_col && pk.op == pred.op &&
              pk.constant == pred.int_constant) {
            simple_covered_by_dict[si] = 1;
            break;
          }
        }
      }
      // Integer peeks are exact for this predicate and already run on raw
      // cells (including NULL rejection). Do not also decode packed dictionary
      // codes and test the same comparison for every surviving row.
      if (simple_covered_by_dict[si] != 0) {
        continue;
      }
      if (full_col < lstable_store->dictionaries.size() &&
          lstable_store->dictionaries[full_col].wide_code_bytes != 0) {
        const auto& dictionary = lstable_store->dictionaries[full_col];
        bool supported = false;
        (void)eval_pred_on_dict_code(pred, dictionary, 0, &supported);
        if (supported) {
          LSTableWideDictFilter filter;
          filter.column = full_col;
          filter.pass.resize(dict_size_of(dictionary));
          for (size_t code = 0; code < filter.pass.size(); ++code) {
            filter.pass[code] = static_cast<uint8_t>(
                eval_pred_on_dict_code(pred, dictionary, code, &supported));
          }
          lstable_wide_filters.push_back(std::move(filter));
          simple_covered_by_dict[si] = 1;
          continue;
        }
      }
      if (pred.double_payload &&
          table.GetSchema().GetColumn(full_col).Type() == ValueType::kDouble) {
        lstable_double_zones.push_back(
            LSTableDoubleZonePredicate{.column = full_col,
                                       .op = pred.op,
                                       .constant = pred.double_constant});
      }
      if (full_col < lstable_store->dictionaries.size() &&
          lstable_store->dictionaries[full_col].active &&
          !table.GetSchema().GetColumn(full_col).IsUnsigned()) {
        const auto& dict = lstable_store->dictionaries[full_col];
        bool supported = false;
        (void)eval_pred_on_dict_code(pred, dict, 0, &supported);
        if (supported) {
          LSTableDictColFilter& df = get_or_init_df(full_col);
          df.allow_null = false;
          df.pass_mask = {0ULL, 0ULL, 0ULL, 0ULL};
          const size_t ncodes = dict_size_of(dict);
          for (size_t code = 0; code < ncodes; ++code) {
            if (df.pass[code] == 0) {
              continue;
            }
            bool code_sup = false;
            if (!eval_pred_on_dict_code(pred, dict, code, &code_sup)) {
              df.pass[code] = 0;
            } else {
              df.pass_mask[code >> 6] |= uint64_t{1} << (code & 63);
            }
          }
          simple_covered_by_dict[si] = 1;
        }
      }
    }
    {
      for (size_t pi = 0; pi < scan_filter->prefix_in.size(); ++pi) {
        const PrefixInPredicate& pred = scan_filter->prefix_in[pi];
        const slot_t full_col = to_full_col(pred.column);
        if (full_col < lstable_store->dictionaries.size() &&
            lstable_store->dictionaries[full_col].active &&
            lstable_store->dictionaries[full_col].value_type ==
                ValueType::kVarChar) {
          LSTableDictColFilter& df = get_or_init_df(full_col);
          df.allow_null = false;
          const auto& dict = lstable_store->dictionaries[full_col];
          df.pass_mask = {0ULL, 0ULL, 0ULL, 0ULL};
          for (size_t code = 0; code < dict.entries.size(); ++code) {
            if (df.pass[code] == 0) {
              continue;
            }
            const std::string_view text = dict.entries[code];
            const bool ok = pred.Matches(text);
            if (!ok) {
              df.pass[code] = 0;
            } else {
              df.pass_mask[code >> 6] |= uint64_t{1} << (code & 63);
            }
          }
          prefix_covered_by_dict[pi] = 1;
        }
      }
      if (!scan_filter->disjunctive_branches.empty()) {
        // Lean proof:
        // lean/TinylambOpt/ResearchProofs/NullOrLikeDictBitmapPrefilter.lean
        // (sound) Strictly recognizes pure `(col IS NULL)` branches (never
        // `AND` or `NOT (col = x)`) so `(col IS NULL OR col LIKE pat)`
        // evaluates in a single dictionary bitmap pass without falling back to
        // row bytecode.
        const auto extract_pure_is_null_col =
            [&](const CompiledScanFilter::DisjunctiveBranch& br,
                slot_t* out_full_col) -> bool {
          if (!br.simple.empty() || !br.prefix_in.empty() ||
              !br.prebuilt_membership.empty() || br.residual.size() != 1 ||
              !br.residual[0]) {
            return false;
          }
          const Expression& rx = br.residual[0];
          if (rx->Type() != TypeTag::kUnaryExp) {
            return false;
          }
          const auto& unary = rx->AsUnaryExpression();
          if (unary.Op() != UnaryOperation::kIsNull || !unary.Child() ||
              unary.Child()->Type() != TypeTag::kColumnValue) {
            return false;
          }
          const auto off = LocalColumnOffset(
              result_schema, unary.Child()->AsColumnValue().GetColumnName());
          if (!off.has_value()) {
            return false;
          }
          *out_full_col = to_full_col(static_cast<slot_t>(*off));
          return true;
        };
        std::optional<slot_t> common_col;
        bool single_dict_col_or = true;
        bool any_is_null_branch = false;
        for (const auto& br : scan_filter->disjunctive_branches) {
          slot_t null_fc = 0;
          if (extract_pure_is_null_col(br, &null_fc)) {
            if (!common_col.has_value()) {
              common_col = null_fc;
            } else if (*common_col != null_fc) {
              single_dict_col_or = false;
              break;
            }
            if (null_fc >= lstable_store->dictionaries.size() ||
                !lstable_store->dictionaries[null_fc].active ||
                table.GetSchema().GetColumn(null_fc).IsUnsigned()) {
              single_dict_col_or = false;
              break;
            }
            any_is_null_branch = true;
            continue;
          }
          if (!br.prefix_in.empty() || !br.prebuilt_membership.empty() ||
              !br.residual.empty() || br.simple.empty()) {
            single_dict_col_or = false;
            break;
          }
          for (const SimpleComparePredicate& sp : br.simple) {
            const slot_t fc = to_full_col(sp.column);
            if (!common_col.has_value()) {
              common_col = fc;
            } else if (*common_col != fc) {
              single_dict_col_or = false;
              break;
            }
            if (fc >= lstable_store->dictionaries.size() ||
                !lstable_store->dictionaries[fc].active ||
                table.GetSchema().GetColumn(fc).IsUnsigned()) {
              single_dict_col_or = false;
              break;
            }
            bool sup = false;
            (void)eval_pred_on_dict_code(sp, lstable_store->dictionaries[fc], 0,
                                         &sup);
            if (!sup) {
              single_dict_col_or = false;
              break;
            }
          }
          if (!single_dict_col_or) {
            break;
          }
        }
        if (single_dict_col_or && common_col.has_value()) {
          const slot_t fc = *common_col;
          LSTableDictColFilter& df = get_or_init_df(fc);
          // Conjunction with any earlier conjunct on `fc`: OR permits NULL iff
          // an OR branch is `fc IS NULL`, AND earlier conjuncts allow NULL.
          df.allow_null = df.allow_null && any_is_null_branch;
          const auto& dict = lstable_store->dictionaries[fc];
          const size_t ncodes = dict_size_of(dict);
          df.pass_mask = {0ULL, 0ULL, 0ULL, 0ULL};
          for (size_t code = 0; code < ncodes; ++code) {
            if (df.pass[code] == 0) {
              continue;
            }
            bool any_br_ok = false;
            for (const auto& br : scan_filter->disjunctive_branches) {
              slot_t null_fc = 0;
              if (extract_pure_is_null_col(br, &null_fc)) {
                // Non-null `code` makes `col IS NULL` FALSE; try next branch.
                continue;
              }
              bool br_ok = true;
              for (const SimpleComparePredicate& sp : br.simple) {
                bool sup = false;
                if (!eval_pred_on_dict_code(sp, dict, code, &sup)) {
                  br_ok = false;
                  break;
                }
              }
              if (br_ok) {
                any_br_ok = true;
                break;
              }
            }
            if (!any_br_ok) {
              df.pass[code] = 0;
            } else {
              df.pass_mask[code >> 6] |= uint64_t{1} << (code & 63);
            }
          }
          disjunctive_covered_by_dict = true;
        } else {
          auto get_branch_narrow = [&](DisjBranchFilter& db,
                                       slot_t fc) -> LSTableDictColFilter& {
            for (LSTableDictColFilter& df : db.narrow_cols) {
              if (df.column == fc) {
                return df;
              }
            }
            LSTableDictColFilter df;
            df.column = fc;
            df.allow_null = true;
            const size_t ncodes = dict_size_of(lstable_store->dictionaries[fc]);
            for (size_t code = 0; code < ncodes; ++code) {
              df.pass[code] = 1;
              df.pass_mask[code >> 6] |= uint64_t{1} << (code & 63);
            }
            db.narrow_cols.push_back(df);
            return db.narrow_cols.back();
          };
          auto get_branch_wide = [&](DisjBranchFilter& db,
                                     slot_t fc) -> LSTableWideDictFilter& {
            for (LSTableWideDictFilter& wf : db.wide_cols) {
              if (wf.column == fc) {
                return wf;
              }
            }
            LSTableWideDictFilter wf;
            wf.column = fc;
            wf.allow_null = true;
            wf.pass.assign(dict_size_of(lstable_store->dictionaries[fc]), 1);
            db.wide_cols.push_back(std::move(wf));
            return db.wide_cols.back();
          };
          std::vector<DisjBranchFilter> built_branches;
          built_branches.reserve(scan_filter->disjunctive_branches.size());
          bool all_branches_dict_covered = true;
          for (const auto& br : scan_filter->disjunctive_branches) {
            slot_t null_fc = 0;
            if (extract_pure_is_null_col(br, &null_fc)) {
              if (null_fc >= table.GetSchema().ColumnCount() ||
                  table.GetSchema().GetColumn(null_fc).IsUnsigned() ||
                  null_fc >= lstable_store->dictionaries.size()) {
                all_branches_dict_covered = false;
                break;
              }
              const auto& dict = lstable_store->dictionaries[null_fc];
              if (dict.active) {
                DisjBranchFilter db;
                LSTableDictColFilter& df = get_branch_narrow(db, null_fc);
                df.allow_null = true;
                df.pass.fill(0);
                df.pass_mask = {0ULL, 0ULL, 0ULL, 0ULL};
                built_branches.push_back(std::move(db));
                continue;
              }
              if (dict.wide_code_bytes != 0) {
                DisjBranchFilter db;
                LSTableWideDictFilter& wf = get_branch_wide(db, null_fc);
                wf.allow_null = true;
                std::fill(wf.pass.begin(), wf.pass.end(), 0);
                built_branches.push_back(std::move(db));
                continue;
              }
              all_branches_dict_covered = false;
              break;
            }
            if (!br.residual.empty() ||
                (br.simple.empty() && br.prefix_in.empty() &&
                 br.prebuilt_membership.empty())) {
              all_branches_dict_covered = false;
              break;
            }
            DisjBranchFilter db;
            auto apply_to_col = [&](slot_t fc, bool allow_null,
                                    const auto& pred_fn,
                                    bool supported) -> bool {
              if (!supported || fc >= table.GetSchema().ColumnCount() ||
                  table.GetSchema().GetColumn(fc).IsUnsigned() ||
                  fc >= lstable_store->dictionaries.size()) {
                return false;
              }
              const auto& dict = lstable_store->dictionaries[fc];
              if (dict.active) {
                LSTableDictColFilter& df = get_branch_narrow(db, fc);
                df.allow_null = df.allow_null && allow_null;
                df.pass_mask = {0ULL, 0ULL, 0ULL, 0ULL};
                const size_t ncodes = dict_size_of(dict);
                for (size_t code = 0; code < ncodes; ++code) {
                  if (df.pass[code] == 0) {
                    continue;
                  }
                  if (!pred_fn(dict, code)) {
                    df.pass[code] = 0;
                  } else {
                    df.pass_mask[code >> 6] |= uint64_t{1} << (code & 63);
                  }
                }
                return true;
              }
              if (dict.wide_code_bytes != 0) {
                LSTableWideDictFilter& wf = get_branch_wide(db, fc);
                wf.allow_null = wf.allow_null && allow_null;
                const size_t ncodes = wf.pass.size();
                for (size_t code = 0; code < ncodes; ++code) {
                  if (wf.pass[code] != 0 && !pred_fn(dict, code)) {
                    wf.pass[code] = 0;
                  }
                }
                return true;
              }
              return false;
            };
            bool br_ok = true;
            for (const SimpleComparePredicate& sp : br.simple) {
              const slot_t fc = to_full_col(sp.column);
              bool sup = false;
              if (fc < lstable_store->dictionaries.size()) {
                (void)eval_pred_on_dict_code(
                    sp, lstable_store->dictionaries[fc], 0, &sup);
              }
              if (!apply_to_col(
                      fc, false,
                      [&](const LSTableColumnDictionary& dict, size_t code) {
                        bool code_sup = false;
                        return eval_pred_on_dict_code(sp, dict, code,
                                                      &code_sup);
                      },
                      sup)) {
                br_ok = false;
                break;
              }
            }
            if (br_ok) {
              for (const PrefixInPredicate& pp : br.prefix_in) {
                const slot_t fc = to_full_col(pp.column);
                const bool sup = fc < lstable_store->dictionaries.size() &&
                                 lstable_store->dictionaries[fc].value_type ==
                                     ValueType::kVarChar;
                if (!apply_to_col(
                        fc, false,
                        [&](const LSTableColumnDictionary& dict, size_t code) {
                          return pp.Matches(dict.entries[code]);
                        },
                        sup)) {
                  br_ok = false;
                  break;
                }
              }
            }
            if (br_ok) {
              for (const PrebuiltMembershipPredicate& pm :
                   br.prebuilt_membership) {
                const slot_t fc = to_full_col(pm.column);
                const bool sup =
                    fc < lstable_store->dictionaries.size() &&
                    fc < table.GetSchema().ColumnCount() &&
                    can_eval_pm_on_dict(pm, lstable_store->dictionaries[fc],
                                        table.GetSchema().GetColumn(fc));
                if (!apply_to_col(
                        fc, eval_pm_null_pass(pm),
                        [&](const LSTableColumnDictionary& dict, size_t code) {
                          return eval_pm_on_dict_code(pm, dict, code);
                        },
                        sup)) {
                  br_ok = false;
                  break;
                }
              }
            }
            if (!br_ok) {
              all_branches_dict_covered = false;
              break;
            }
            built_branches.push_back(std::move(db));
          }
          if (all_branches_dict_covered && !built_branches.empty()) {
            lstable_disj_branches = std::move(built_branches);
            disjunctive_covered_by_dict = true;
          }
        }
      }
      for (size_t mi = 0; mi < scan_filter->prebuilt_membership.size(); ++mi) {
        const PrebuiltMembershipPredicate& pred =
            scan_filter->prebuilt_membership[mi];
        const slot_t full_col = to_full_col(pred.column);
        if (pred.runtime_filter != nullptr) {
          const bool negated_ok =
              !pred.negated ||
              ((!pred.contains_null || pred.existence) &&
               is_exact_runtime_filter(pred.runtime_filter.get()));
          if (negated_ok && full_col < table.GetSchema().ColumnCount()) {
            const Column& col = table.GetSchema().GetColumn(full_col);
            if (col.Type() == pred.domain_type &&
                (col.Type() == ValueType::kInt64 ||
                 col.Type() == ValueType::kDate) &&
                !col.IsUnsigned()) {
              lstable_extra_rfs.push_back(LSTableExtraRf{
                  .column = full_col,
                  .group = pred.runtime_filter.get(),
                  .negated = pred.negated,
                  .allow_null =
                      pred.negated &&
                      (pred.existence || pred.runtime_filter->RejectsAll()),
              });
              prebuilt_membership_covered[mi] = 1;
            }
          }
          continue;
        }
        if (full_col < table.GetSchema().ColumnCount() &&
            full_col < lstable_store->dictionaries.size()) {
          const Column& col = table.GetSchema().GetColumn(full_col);
          const auto& dict = lstable_store->dictionaries[full_col];
          if (can_eval_pm_on_dict(pred, dict, col)) {
            if (dict.active) {
              LSTableDictColFilter& df = get_or_init_df(full_col);
              df.allow_null = df.allow_null && eval_pm_null_pass(pred);
              df.pass_mask = {0ULL, 0ULL, 0ULL, 0ULL};
              const size_t ncodes = dict_size_of(dict);
              for (size_t code = 0; code < ncodes; ++code) {
                if (df.pass[code] == 0) {
                  continue;
                }
                if (!eval_pm_on_dict_code(pred, dict, code)) {
                  df.pass[code] = 0;
                } else {
                  df.pass_mask[code >> 6] |= uint64_t{1} << (code & 63);
                }
              }
              prebuilt_membership_covered[mi] = 1;
            } else if (dict.wide_code_bytes != 0) {
              LSTableWideDictFilter filter;
              filter.column = full_col;
              filter.allow_null = eval_pm_null_pass(pred);
              filter.pass.resize(dict_size_of(dict));
              for (size_t code = 0; code < filter.pass.size(); ++code) {
                filter.pass[code] = static_cast<uint8_t>(
                    eval_pm_on_dict_code(pred, dict, code));
              }
              lstable_wide_filters.push_back(std::move(filter));
              prebuilt_membership_covered[mi] = 1;
            }
          }
        }
      }
    }
  }
  const auto eval_simple_on_lstable =
      [&](const LSTablePageBlock& blk, uint32_t r,
          const SimpleComparePredicate& pred, bool* checked) -> bool {
    *checked = true;
    const slot_t full_col = to_full_col(pred.column);
    if (full_col >= blk.columns.size()) {
      *checked = false;
      return true;
    }
    const LSTableColumnBlock& col = blk.columns[full_col];
    if (col.IsNull(r)) {
      return false;
    }
    if (pred.column_payload) {
      const slot_t rfull_col = to_full_col(pred.right_column);
      if (rfull_col >= blk.columns.size()) {
        *checked = false;
        return true;
      }
      const LSTableColumnBlock& rcol = blk.columns[rfull_col];
      if (rcol.IsNull(r)) {
        return false;
      }
      if ((col.type == ValueType::kInt64 || col.type == ValueType::kDate) &&
          (rcol.type == ValueType::kInt64 || rcol.type == ValueType::kDate) &&
          !col.is_unsigned && !rcol.is_unsigned) {
        return ComparePositional(pred.op, col.int_cells[r], rcol.int_cells[r]);
      }
      if (col.type == ValueType::kDouble && rcol.type == ValueType::kDouble) {
        return ComparePositional(pred.op,
                                 std::bit_cast<double>(col.int_cells[r]),
                                 std::bit_cast<double>(rcol.int_cells[r]));
      }
      if (col.type == ValueType::kVarChar && rcol.type == ValueType::kVarChar) {
        return ComparePositional(pred.op, col.VarcharAt(r), rcol.VarcharAt(r));
      }
      *checked = false;
      return true;
    }
    if (pred.constant.IsNull()) {
      return false;
    }
    if (pred.date_string_payload && col.type == ValueType::kDate &&
        !col.is_unsigned) {
      return ComparePositional(pred.op, col.int_cells[r], pred.int_constant);
    }
    if (pred.int_payload &&
        (col.type == ValueType::kInt64 || col.type == ValueType::kDate) &&
        !col.is_unsigned && !pred.constant.IsUnsigned()) {
      return ComparePositional(pred.op, col.int_cells[r], pred.int_constant);
    }
    if (pred.double_payload && col.type == ValueType::kDouble) {
      return ComparePositional(pred.op, std::bit_cast<double>(col.int_cells[r]),
                               pred.double_constant);
    }
    if (col.type == ValueType::kVarChar &&
        pred.constant.type == ValueType::kVarChar &&
        !pred.constant.IsCaseInsensitive()) {
      const std::string_view text = col.VarcharAt(r);
      const std::string_view pat = pred.constant.value.varchar_value;
      if (pred.op == BinaryOperation::kLike ||
          pred.op == BinaryOperation::kNotLike) {
        const bool matched = FastLikeMatch(text, pat);
        return pred.op == BinaryOperation::kLike ? matched : !matched;
      }
      if (pred.plain_string_payload) {
        return ComparePositional(pred.op, text, pat);
      }
    }
    *checked = false;
    return true;
  };
  const auto eval_prebuilt_membership_on_lstable =
      [&](const LSTablePageBlock& blk, uint32_t r,
          const PrebuiltMembershipPredicate& pred) -> bool {
    if (pred.packed_pair_col2.has_value()) {
      if (pred.values == nullptr ||
          (pred.values->Empty() && !pred.contains_null)) {
        return pred.negated;
      }
      const slot_t fc0 = to_full_col(pred.column);
      const slot_t fc1 = to_full_col(*pred.packed_pair_col2);
      if (fc0 >= blk.columns.size() || fc1 >= blk.columns.size()) {
        return pred.negated;
      }
      const LSTableColumnBlock& c0 = blk.columns[fc0];
      const LSTableColumnBlock& c1 = blk.columns[fc1];
      if (c0.IsNull(r) || c1.IsNull(r) || c0.type != pred.domain_type ||
          c1.type != pred.packed_pair_type2 || c0.is_unsigned ||
          c1.is_unsigned) {
        return pred.negated;
      }
      const int64_t k0 = c0.int_cells[r];
      const int64_t k1 = c1.int_cells[r];
      if (!std::in_range<int32_t>(k0) || !std::in_range<int32_t>(k1)) {
        return pred.negated;
      }
      const uint64_t packed = (static_cast<uint64_t>(static_cast<uint32_t>(
                                   static_cast<int32_t>(k0)))
                               << 32) |
                              static_cast<uint32_t>(static_cast<int32_t>(k1));
      const bool found = pred.values->Contains(std::bit_cast<int64_t>(packed));
      return pred.negated ? !found : found;
    }
    if (pred.distinct_witness_minmax != nullptr) {
      const slot_t fk = to_full_col(pred.column);
      const slot_t fw = to_full_col(pred.witness_column);
      if (fk >= blk.columns.size() || fw >= blk.columns.size()) {
        return pred.negated;
      }
      const LSTableColumnBlock& ck = blk.columns[fk];
      const LSTableColumnBlock& cw = blk.columns[fw];
      if (ck.IsNull(r) || cw.IsNull(r) || ck.type != pred.domain_type ||
          cw.type != pred.witness_type || ck.is_unsigned || cw.is_unsigned) {
        return pred.negated;
      }
      const auto* mm = pred.distinct_witness_minmax->Find(ck.int_cells[r]);
      const int64_t ow = cw.int_cells[r];
      const bool found =
          (mm != nullptr) && (mm->first != ow || mm->second != ow);
      return pred.negated ? !found : found;
    }
    if (pred.runtime_filter != nullptr) {
      const slot_t full_col = to_full_col(pred.column);
      if (full_col >= blk.columns.size()) {
        return false;
      }
      const LSTableColumnBlock& col = blk.columns[full_col];
      if (col.IsNull(r)) {
        if (!pred.negated) {
          return false;
        }
        return pred.existence ||
               (!pred.contains_null && pred.runtime_filter->RejectsAll());
      }
      if (col.type != pred.domain_type) {
        return false;
      }
      const bool in_set = !pred.runtime_filter->Reject(col.int_cells[r]);
      if (!pred.negated) {
        return in_set;
      }
      if (in_set) {
        return false;
      }
      return !pred.contains_null || pred.existence;
    }
    if (pred.string_values != nullptr) {
      if (pred.string_values->empty() && !pred.contains_null) {
        return pred.negated;
      }
      const slot_t full_col = to_full_col(pred.column);
      if (full_col >= blk.columns.size()) {
        return false;
      }
      const LSTableColumnBlock& col = blk.columns[full_col];
      if (col.IsNull(r) || col.type != ValueType::kVarChar) {
        return false;
      }
      return eval_string_membership(col.VarcharAt(r), pred);
    }
    const FlatIntSet& values = *pred.values;
    if (values.Empty() && !pred.contains_null) {
      return pred.negated;
    }
    const slot_t full_col = to_full_col(pred.column);
    if (full_col >= blk.columns.size()) {
      return false;
    }
    const LSTableColumnBlock& col = blk.columns[full_col];
    if (col.IsNull(r)) {
      return pred.existence && pred.negated;
    }
    if (col.type != pred.domain_type) {
      return false;
    }
    const bool found = values.Contains(col.int_cells[r]);
    return found ? !pred.negated : (!pred.contains_null && pred.negated);
  };
  const auto match_lstable_pre_materialize = [&](const LSTablePageBlock& blk,
                                                 uint32_t r,
                                                 bool* fully_decided) -> bool {
    *fully_decided = false;
    if (!filter_during_scan || scan_filter == nullptr) {
      *fully_decided = true;
      return true;
    }
    if (scan_filter->compile_decided_reject) {
      *fully_decided = true;
      return false;
    }
    if (!can_predecide_lstable) {
      return true;
    }
    bool all_simple_checked = true;
    for (size_t si = 0; si < scan_filter->simple.size(); ++si) {
      if (si < simple_covered_by_dict.size() &&
          simple_covered_by_dict[si] != 0) {
        continue;
      }
      bool checked = false;
      if (!eval_simple_on_lstable(blk, r, scan_filter->simple[si], &checked)) {
        return false;
      }
      if (!checked) {
        all_simple_checked = false;
      }
    }
    bool all_disjunctive_checked = scan_filter->disjunctive_branches.empty() ||
                                   disjunctive_covered_by_dict;
    {
      for (size_t pi = 0; pi < scan_filter->prefix_in.size(); ++pi) {
        if (pi < prefix_covered_by_dict.size() &&
            prefix_covered_by_dict[pi] != 0) {
          continue;
        }
        const PrefixInPredicate& pred = scan_filter->prefix_in[pi];
        const slot_t full_col = to_full_col(pred.column);
        if (full_col >= blk.columns.size()) {
          return false;
        }
        const LSTableColumnBlock& col = blk.columns[full_col];
        if (col.IsNull(r) || col.type != ValueType::kVarChar) {
          return false;
        }
        const std::string_view text = col.VarcharAt(r);
        if (!pred.Matches(text)) {
          return false;
        }
      }
      if (!scan_filter->disjunctive_branches.empty() &&
          !disjunctive_covered_by_dict) {
        bool any_branch_possible = false;
        bool every_branch_complete = true;
        for (const auto& br : scan_filter->disjunctive_branches) {
          if (!br.residual.empty()) {
            every_branch_complete = false;
          }
          bool branch_ok = true;
          for (const SimpleComparePredicate& sp : br.simple) {
            bool checked = false;
            if (!eval_simple_on_lstable(blk, r, sp, &checked)) {
              branch_ok = false;
              break;
            }
            if (!checked) {
              every_branch_complete = false;
            }
          }
          if (branch_ok) {
            for (const PrefixInPredicate& pp : br.prefix_in) {
              const slot_t fc = to_full_col(pp.column);
              if (fc >= blk.columns.size()) {
                every_branch_complete = false;
                continue;
              }
              const LSTableColumnBlock& pcol = blk.columns[fc];
              if (pcol.IsNull(r) || pcol.type != ValueType::kVarChar) {
                branch_ok = false;
                break;
              }
              const std::string_view text = pcol.VarcharAt(r);
              if (!pp.Matches(text)) {
                branch_ok = false;
                break;
              }
            }
          }
          if (branch_ok) {
            for (const PrebuiltMembershipPredicate& pm :
                 br.prebuilt_membership) {
              if (!eval_prebuilt_membership_on_lstable(blk, r, pm)) {
                branch_ok = false;
                break;
              }
            }
          }
          if (branch_ok) {
            any_branch_possible = true;
            if (every_branch_complete && br.residual.empty()) {
              break;
            }
          }
        }
        if (!any_branch_possible) {
          return false;
        }
        all_disjunctive_checked = every_branch_complete;
      }
      for (size_t mi = 0; mi < scan_filter->prebuilt_membership.size(); ++mi) {
        if (mi < prebuilt_membership_covered.size() &&
            prebuilt_membership_covered[mi] != 0) {
          continue;
        }
        if (!eval_prebuilt_membership_on_lstable(
                blk, r, scan_filter->prebuilt_membership[mi])) {
          return false;
        }
      }
    }
    *fully_decided =
        all_simple_checked &&
        (!has_post_simple_filter ||
         (worker_programs.complete &&
          scan_filter->prebuilt_scalar_compare.empty() &&
          all_disjunctive_checked && residual_decided_by_null_tests));
    return true;
  };
  const bool lstable_fast_loop_decides_all = [&]() {
    if (lstable_store == nullptr) {
      return false;
    }
    if (!filter_during_scan || scan_filter == nullptr) {
      return true;
    }
    if (scan_filter->compile_decided_reject ||
        scan_filter->needs_unsigned_tagging) {
      return false;
    }
    for (size_t si = 0; si < scan_filter->simple.size(); ++si) {
      if (si >= simple_covered_by_dict.size() ||
          simple_covered_by_dict[si] == 0) {
        return false;
      }
    }
    for (size_t pi = 0; pi < scan_filter->prefix_in.size(); ++pi) {
      if (pi >= prefix_covered_by_dict.size() ||
          prefix_covered_by_dict[pi] == 0) {
        return false;
      }
    }
    if (!scan_filter->disjunctive_branches.empty() &&
        !disjunctive_covered_by_dict) {
      return false;
    }
    for (size_t mi = 0; mi < scan_filter->prebuilt_membership.size(); ++mi) {
      if (mi >= prebuilt_membership_covered.size() ||
          prebuilt_membership_covered[mi] == 0) {
        return false;
      }
    }
    if (!has_post_simple_filter) {
      return true;
    }
    return worker_programs.complete &&
           scan_filter->prebuilt_scalar_compare.empty() &&
           residual_decided_by_null_tests;
  }();
  // Lean proof: lean/TinylambOpt/VectorizedJoinAndPruning.lean
  //   (filterColumnAtATime_eq_row_at_a_time, filter_skip_always_true)
  // Direct streaming TLCS -> ColumnarTable fast path when the projected table
  // exceeds LSTableStore::kBuildByteLimit (e.g. 5-6 columns of 60M-row
  // lineitem in TPC-H Q7/Q8/Q9). Avoids Row heap allocations by decoding
  // filter columns first (with ZoneMap pruning) and gathering surviving rows
  // directly into flat ColumnarChunks.
  if (!::tinylamb::platform::EnvTruthy("TINYLAMB_DISABLE_DIRECT_TLCS_STREAM") &&
      lstable_store == nullptr && columnar_output &&
      pushed_projection == nullptr && result->rows.empty() &&
      !result->HasSpill() && result->columnar == nullptr &&
      Relation::HasAmpleMemoryBudget()) {
    struct TlcsExtraRf {
      slot_t col{0};
      const RuntimeFilterGroup* rf{nullptr};
      bool negated{false};
      bool allow_null{false};
    };
    bool tlcs_pm_ok = true;
    std::vector<TlcsExtraRf> tlcs_extra_rfs;
    if (filter_during_scan && scan_filter != nullptr &&
        !scan_filter->prebuilt_membership.empty()) {
      for (const auto& pm : scan_filter->prebuilt_membership) {
        const bool negated_ok =
            !pm.negated || ((!pm.contains_null || pm.existence) &&
                            is_exact_runtime_filter(pm.runtime_filter.get()));
        if (!negated_ok || pm.runtime_filter == nullptr ||
            (pm.domain_type != ValueType::kInt64 &&
             pm.domain_type != ValueType::kDate)) {
          tlcs_pm_ok = false;
          break;
        }
        const slot_t fc =
            projection != nullptr ? (*projection)[pm.column] : pm.column;
        tlcs_extra_rfs.push_back(TlcsExtraRf{
            .col = fc,
            .rf = pm.runtime_filter.get(),
            .negated = pm.negated,
            .allow_null =
                pm.negated && (pm.existence || pm.runtime_filter->RejectsAll()),
        });
      }
    }
    const std::vector<NullPeekCompare> tlcs_null_peeks =
        (filter_during_scan && scan_filter != nullptr &&
         !scan_filter->residual.empty())
            ? BuildNullPeeks(*scan_filter, result_schema, projection,
                             table.GetSchema())
            : std::vector<NullPeekCompare>{};
    const bool tlcs_stage1_preds_ok =
        !filter_during_scan || scan_filter == nullptr ||
        (!scan_filter->compile_decided_reject &&
         !scan_filter->needs_unsigned_tagging &&
         scan_filter->prebuilt_scalar_compare.empty() &&
         tlcs_null_peeks.size() == scan_filter->residual.size() &&
         scan_filter->prefix_in.empty() &&
         scan_filter->disjunctive_branches.empty() && tlcs_pm_ok &&
         scan_filter->simple.size() == integer_peeks.size());
    const bool tlcs_post_filter_ok =
        !tlcs_stage1_preds_ok && filter_during_scan && scan_filter != nullptr &&
        runtime_filter != nullptr && runtime_filter->DistinctKeys() > 0 &&
        !scan_filter->compile_decided_reject &&
        !scan_filter->needs_unsigned_tagging &&
        scan_filter->prebuilt_scalar_compare.empty();
    const bool tlcs_preds_ok = tlcs_stage1_preds_ok || tlcs_post_filter_ok;
    const bool tlcs_rf_ok = runtime_filter == nullptr ||
                            (full_key_column.has_value() &&
                             (runtime_filter_type == ValueType::kInt64 ||
                              runtime_filter_type == ValueType::kDate));
    bool tlcs_schema_ok = result_schema.ColumnCount() > 0;
    for (slot_t k = 0; k < result_schema.ColumnCount() && tlcs_schema_ok; ++k) {
      const Column& col = result_schema.GetColumn(k);
      const ValueType vt = col.Type();
      if ((vt != ValueType::kInt64 && vt != ValueType::kDate &&
           vt != ValueType::kDouble && vt != ValueType::kVarChar) ||
          col.IsUnsigned()) {
        tlcs_schema_ok = false;
      }
    }
    if (tlcs_preds_ok && tlcs_rf_ok && tlcs_schema_ok) {
      std::shared_ptr<const TlcsFile> clean_tlcs =
          ResolveCleanBackingTlcs(table, context);
      if (clean_tlcs != nullptr && clean_tlcs->BlockCount() > 0 &&
          clean_tlcs->TotalRows() > 0 &&
          (tlcs_stage1_preds_ok ||
           runtime_filter->DistinctKeys() <= clean_tlcs->TotalRows() / 2)) {
        const size_t out_cols = result_schema.ColumnCount();
        std::vector<slot_t> proj_full_cols(out_cols);
        for (size_t k = 0; k < out_cols; ++k) {
          proj_full_cols[k] =
              projection != nullptr ? (*projection)[k] : static_cast<slot_t>(k);
        }
        // Build unique stage-1 (filter) column list and stage-2 (payload) list.
        std::vector<slot_t> stage1_cols;
        auto add_unique = [](std::vector<slot_t>& vec, slot_t c) {
          if (std::ranges::find(vec, c) == vec.end()) {
            vec.push_back(c);
          }
        };
        if (runtime_filter != nullptr && full_key_column.has_value()) {
          add_unique(stage1_cols, *full_key_column);
        }
        for (const TlcsExtraRf& ef : tlcs_extra_rfs) {
          add_unique(stage1_cols, ef.col);
        }
        for (const IntegerPeekCompare& pk : integer_peeks) {
          add_unique(stage1_cols, pk.column);
        }
        std::vector<uint8_t> out_needed_by_filter(out_cols, 0);
        if (tlcs_post_filter_ok && scan_filter != nullptr) {
          bool unresolved_residual = false;
          auto mark_col = [&](slot_t c) {
            if (c < out_cols) {
              out_needed_by_filter[c] = 1;
            }
          };
          auto mark_expr_cols = [&](const Expression& root) {
            std::vector<const ExpressionBase*> stack;
            if (root) {
              stack.push_back(root.get());
            }
            while (!stack.empty() && !unresolved_residual) {
              const ExpressionBase* node = stack.back();
              stack.pop_back();
              if (node->Type() == TypeTag::kQueryExp) {
                unresolved_residual = true;
                break;
              }
              for (const ColumnName& cn : node->TouchedColumns()) {
                bool found = false;
                for (size_t k = 0; k < out_cols; ++k) {
                  if (IdentifierEquals(result_schema.GetColumn(k).Name().name,
                                       cn.name)) {
                    out_needed_by_filter[k] = 1;
                    found = true;
                  }
                }
                if (!found) {
                  unresolved_residual = true;
                  break;
                }
              }
            }
          };
          auto mark_simple = [&](const SimpleComparePredicate& sp) {
            mark_col(sp.column);
            if (sp.column_payload) {
              mark_col(sp.right_column);
            }
          };
          auto mark_pm = [&](const PrebuiltMembershipPredicate& pm) {
            mark_col(pm.column);
            if (pm.distinct_witness_minmax != nullptr) {
              mark_col(pm.witness_column);
            }
            if (pm.packed_pair_col2.has_value()) {
              mark_col(*pm.packed_pair_col2);
            }
          };
          for (const auto& sp : scan_filter->simple) {
            mark_simple(sp);
          }
          for (const auto& pi : scan_filter->prefix_in) {
            mark_col(pi.column);
          }
          for (const auto& pm : scan_filter->prebuilt_membership) {
            mark_pm(pm);
          }
          for (const auto& rex : scan_filter->residual) {
            mark_expr_cols(rex);
          }
          for (const auto& br : scan_filter->disjunctive_branches) {
            for (const auto& rex : br.residual) {
              mark_expr_cols(rex);
            }
            for (const auto& sp : br.simple) {
              mark_simple(sp);
            }
            for (const auto& pi : br.prefix_in) {
              mark_col(pi.column);
            }
            for (const auto& pm : br.prebuilt_membership) {
              mark_pm(pm);
            }
          }
          if (unresolved_residual) {
            out_needed_by_filter.assign(out_cols, 1);
          }
        }
        std::vector<slot_t> stage2_cols;
        std::vector<slot_t> stage3_cols;
        std::vector<int8_t> out_in_stage1(out_cols, 0);
        std::vector<int8_t> out_stage(out_cols, 2);
        std::vector<size_t> out_stage_idx(out_cols, 0);
        for (size_t k = 0; k < out_cols; ++k) {
          const slot_t fc = proj_full_cols[k];
          auto it1 = std::ranges::find(stage1_cols, fc);
          if (it1 != stage1_cols.end()) {
            out_in_stage1[k] = 1;
            out_stage[k] = 1;
            out_stage_idx[k] =
                static_cast<size_t>(std::distance(stage1_cols.begin(), it1));
          } else if (tlcs_post_filter_ok && out_needed_by_filter[k] == 0) {
            out_stage[k] = 3;
            auto it3 = std::ranges::find(stage3_cols, fc);
            if (it3 == stage3_cols.end()) {
              out_stage_idx[k] = stage3_cols.size();
              stage3_cols.push_back(fc);
            } else {
              out_stage_idx[k] =
                  static_cast<size_t>(std::distance(stage3_cols.begin(), it3));
            }
          } else {
            out_stage[k] = 2;
            auto it2 = std::ranges::find(stage2_cols, fc);
            if (it2 == stage2_cols.end()) {
              out_stage_idx[k] = stage2_cols.size();
              stage2_cols.push_back(fc);
            } else {
              out_stage_idx[k] =
                  static_cast<size_t>(std::distance(stage2_cols.begin(), it2));
            }
          }
        }
        struct TlcsNullPeekSpec {
          bool in_stage1{false};
          size_t stage_idx{0};
          bool is_null{false};
        };
        std::vector<TlcsNullPeekSpec> tlcs_null_peek_specs;
        if (tlcs_stage1_preds_ok && !tlcs_null_peeks.empty()) {
          tlcs_null_peek_specs.reserve(tlcs_null_peeks.size());
          for (const NullPeekCompare& np : tlcs_null_peeks) {
            auto it1 = std::ranges::find(stage1_cols, np.column);
            if (it1 != stage1_cols.end()) {
              tlcs_null_peek_specs.push_back(
                  TlcsNullPeekSpec{.in_stage1 = true,
                                   .stage_idx = static_cast<size_t>(
                                       std::distance(stage1_cols.begin(), it1)),
                                   .is_null = np.expect_null});
            } else {
              auto it2 = std::ranges::find(stage2_cols, np.column);
              size_t s2_idx = 0;
              if (it2 == stage2_cols.end()) {
                s2_idx = stage2_cols.size();
                stage2_cols.push_back(np.column);
              } else {
                s2_idx = static_cast<size_t>(
                    std::distance(stage2_cols.begin(), it2));
              }
              tlcs_null_peek_specs.push_back(
                  TlcsNullPeekSpec{.in_stage1 = false,
                                   .stage_idx = s2_idx,
                                   .is_null = np.expect_null});
            }
          }
        }
        const uint32_t total_blocks = clean_tlcs->BlockCount();
        const size_t tworkers = ParallelWorkerCount(total_blocks);
        struct alignas(64) WorkerTimingCounters {
          uint64_t seen{0};
          uint64_t out{0};
          uint64_t jit_blks{0};
          uint64_t fb_blks{0};
          uint64_t s1_gath{0};
          uint64_t s2_gath{0};
        };
        std::vector<WorkerTimingCounters> t_counters(tworkers);
        std::vector<PaxJitStats> t_jit_stats(tworkers);
        std::vector<QueryMemoryCharge> t_charges(tworkers);
        std::atomic<bool> abort_tlcs{false};
        std::mutex tlcs_err_mu;
        Status tlcs_err{Status::kSuccess};

        const bool rf_has_dense =
            runtime_filter != nullptr && runtime_filter->has_dense_bits();
        const int64_t rf_lo = rf_has_dense ? runtime_filter->Lo() : 0;
        const uint64_t rf_span =
            rf_has_dense ? (static_cast<uint64_t>(runtime_filter->Hi()) -
                            static_cast<uint64_t>(runtime_filter->Lo()) + 1ULL)
                         : 0ULL;
        const uint64_t* rf_bits =
            rf_has_dense ? runtime_filter->dense_bits_data() : nullptr;

        // Precompute whether Stage 1 can execute directly in the compressed
        // domain via PaxCompressedJit (zero full-column decode before filter).
        bool any_stage1_in_output = false;
        std::vector<uint8_t> stage1_in_output(stage1_cols.size(), 0);
        for (size_t k = 0; k < out_cols; ++k) {
          if (out_in_stage1[k] != 0) {
            any_stage1_in_output = true;
            stage1_in_output[out_stage_idx[k]] = 1;
          }
        }
        // Build a selectivity-ordered Stage-1 RF list so the fallback path
        // evaluates the tightest filter first and can sparse-gather (or skip)
        // the remaining Stage-1 columns.
        struct Stage1RfItem {
          size_t s1_idx{0};
          slot_t col{0};
          const RuntimeFilterGroup* rf{nullptr};
          double est_sel{1.0};
          bool negated{false};
          bool allow_null{false};
        };
        std::vector<Stage1RfItem> stage1_rfs_ordered;
        {
          std::shared_ptr<const TlcsFile::DirGroup> dg0;
          if (total_blocks > 0) {
            auto dg0_or = clean_tlcs->GetDirGroup(0);
            if (dg0_or.HasValue() && !dg0_or.Value()->blocks.empty()) {
              dg0 = dg0_or.MoveValue();
            }
          }
          auto est_rf_sel = [&](slot_t col,
                                const RuntimeFilterGroup* rf) -> double {
            if (rf == nullptr) {
              return 1.0;
            }
            double keys = 0.0;
            if (const auto* ek = rf->ExactKeys(); ek != nullptr) {
              keys = static_cast<double>(ek->size());
            } else if (rf->has_dense_bits() &&
                       rf->dense_bits_word_count() <= 65536) {
              const uint64_t* bits = rf->dense_bits_data();
              const size_t nw = rf->dense_bits_word_count();
              uint64_t pop = 0;
              for (size_t wi = 0; wi < nw; ++wi) {
                pop += static_cast<uint64_t>(std::popcount(bits[wi]));
              }
              keys = static_cast<double>(pop);
            } else if (rf->has_bounds() && rf->Hi() >= rf->Lo()) {
              keys =
                  static_cast<double>(static_cast<uint64_t>(rf->Hi()) -
                                      static_cast<uint64_t>(rf->Lo()) + 1ULL);
            } else {
              return 1.0;
            }
            double domain = 0.0;
            if (dg0 != nullptr && col < dg0->blocks[0].columns.size() &&
                dg0->blocks[0].columns[col].has_min_max &&
                dg0->blocks[0].columns[col].max_int >=
                    dg0->blocks[0].columns[col].min_int) {
              domain = static_cast<double>(
                  static_cast<uint64_t>(dg0->blocks[0].columns[col].max_int) -
                  static_cast<uint64_t>(dg0->blocks[0].columns[col].min_int) +
                  1ULL);
            }
            if (domain <= 0.0) {
              if (rf->has_bounds() && rf->Hi() >= rf->Lo()) {
                domain =
                    static_cast<double>(static_cast<uint64_t>(rf->Hi()) -
                                        static_cast<uint64_t>(rf->Lo()) + 1ULL);
              } else {
                return 1.0;
              }
            }
            return std::min(1.0, keys / std::max(1.0, domain));
          };
          if (runtime_filter != nullptr && !stage1_cols.empty()) {
            stage1_rfs_ordered.push_back(Stage1RfItem{
                .s1_idx = 0,
                .col = stage1_cols[0],
                .rf = runtime_filter,
                .est_sel = est_rf_sel(stage1_cols[0], runtime_filter)});
          }
          for (const TlcsExtraRf& ef : tlcs_extra_rfs) {
            const auto s1_idx = static_cast<size_t>(std::distance(
                stage1_cols.begin(), std::ranges::find(stage1_cols, ef.col)));
            const double raw_sel = est_rf_sel(ef.col, ef.rf);
            stage1_rfs_ordered.push_back(
                Stage1RfItem{.s1_idx = s1_idx,
                             .col = ef.col,
                             .rf = ef.rf,
                             .est_sel = ef.negated ? (1.0 - raw_sel) : raw_sel,
                             .negated = ef.negated,
                             .allow_null = ef.allow_null});
          }
          std::ranges::stable_sort(
              stage1_rfs_ordered,
              [](const Stage1RfItem& a, const Stage1RfItem& b) {
                return a.est_sel < b.est_sel;
              });
        }
        bool stage1_pax_jit_eligible =
            PaxCompressedJit::IsAvailable() && !stage1_cols.empty() &&
            (runtime_filter == nullptr || rf_has_dense);
        if (stage1_pax_jit_eligible) {
          for (const TlcsExtraRf& ef : tlcs_extra_rfs) {
            if (ef.rf == nullptr || !ef.rf->has_dense_bits()) {
              stage1_pax_jit_eligible = false;
              break;
            }
          }
        }
        // Merge integer_peeks per column into one closed/half-open
        // PaxIntRangePred so BETWEEN (lo + hi) runs in a single compressed
        // pass.
        std::vector<PaxIntRangePred> merged_peek_preds;
        std::vector<size_t> merged_peek_s1_idx;
        if (stage1_pax_jit_eligible && !integer_peeks.empty()) {
          for (const IntegerPeekCompare& pk : integer_peeks) {
            if (pk.op != BinaryOperation::kEquals &&
                pk.op != BinaryOperation::kLessThan &&
                pk.op != BinaryOperation::kLessThanEquals &&
                pk.op != BinaryOperation::kGreaterThan &&
                pk.op != BinaryOperation::kGreaterThanEquals) {
              stage1_pax_jit_eligible = false;
              break;
            }
            const auto s1_idx = static_cast<size_t>(
                std::distance(stage1_cols.begin(),
                              std::ranges::find(stage1_cols, pk.column)));
            size_t pi = merged_peek_s1_idx.size();
            for (size_t i = 0; i < merged_peek_s1_idx.size(); ++i) {
              if (merged_peek_s1_idx[i] == s1_idx) {
                pi = i;
                break;
              }
            }
            if (pi == merged_peek_s1_idx.size()) {
              PaxIntRangePred np;
              np.col = pk.column;
              merged_peek_preds.push_back(np);
              merged_peek_s1_idx.push_back(s1_idx);
            }
            PaxIntRangePred& mp = merged_peek_preds[pi];
            auto tighten_lo = [&](int64_t v, bool inc) {
              if (!mp.has_lo || v > mp.lo ||
                  (v == mp.lo && !inc && mp.lo_inclusive)) {
                mp.has_lo = true;
                mp.lo = v;
                mp.lo_inclusive = inc;
              }
            };
            auto tighten_hi = [&](int64_t v, bool inc) {
              if (!mp.has_hi || v < mp.hi ||
                  (v == mp.hi && !inc && mp.hi_inclusive)) {
                mp.has_hi = true;
                mp.hi = v;
                mp.hi_inclusive = inc;
              }
            };
            switch (pk.op) {
              case BinaryOperation::kEquals:
                tighten_lo(pk.constant, true);
                tighten_hi(pk.constant, true);
                break;
              case BinaryOperation::kGreaterThan:
                tighten_lo(pk.constant, false);
                break;
              case BinaryOperation::kGreaterThanEquals:
                tighten_lo(pk.constant, true);
                break;
              case BinaryOperation::kLessThan:
                tighten_hi(pk.constant, false);
                break;
              case BinaryOperation::kLessThanEquals:
                tighten_hi(pk.constant, true);
                break;
              default:
                break;
            }
          }
        }
        std::vector<size_t> extra_rf_s1_idx;
        if (stage1_pax_jit_eligible) {
          extra_rf_s1_idx.reserve(tlcs_extra_rfs.size());
          for (const TlcsExtraRf& ef : tlcs_extra_rfs) {
            extra_rf_s1_idx.push_back(static_cast<size_t>(std::distance(
                stage1_cols.begin(), std::ranges::find(stage1_cols, ef.col))));
          }
        }

        // Pre-filter blocks by zone maps so clustered/sorted tables (e.g.
        // catalog_sales filtered by cs_sold_date_sk) distribute surviving
        // blocks evenly across all workers instead of leaving 6-7 cores idle.
        std::vector<uint32_t> candidate_blocks;
        const bool has_zm_filters = runtime_filter != nullptr ||
                                    !tlcs_extra_rfs.empty() ||
                                    !integer_peeks.empty();
        if (has_zm_filters) {
          candidate_blocks.reserve(total_blocks);
          const auto* peeks_ptr =
              integer_peeks.empty() ? nullptr : &integer_peeks;
          for (uint32_t b = 0; b < total_blocks; ++b) {
            if (!clean_tlcs->BlockMatchesZoneMaps(b, peeks_ptr, runtime_filter,
                                                  full_key_column)) {
              continue;
            }
            bool extra_zm_ok = true;
            for (const TlcsExtraRf& ef : tlcs_extra_rfs) {
              if (!ef.negated && !clean_tlcs->BlockMatchesZoneMaps(
                                     b, nullptr, ef.rf, ef.col)) {
                extra_zm_ok = false;
                break;
              }
            }
            if (extra_zm_ok) {
              candidate_blocks.push_back(b);
            }
          }
        }
        const size_t work_blocks =
            has_zm_filters ? candidate_blocks.size() : total_blocks;
        const size_t active_tworkers =
            std::min(tworkers, std::max<size_t>(1, work_blocks));
        const size_t tlcs_morsel_blocks = std::clamp<size_t>(
            work_blocks / std::max<size_t>(1, active_tworkers * 8), 1, 4);
        const size_t tlcs_num_morsels =
            work_blocks == 0
                ? 0
                : (work_blocks + tlcs_morsel_blocks - 1) / tlcs_morsel_blocks;
        std::vector<ColumnarTable> morsel_columnar(tlcs_num_morsels);
        alignas(64) std::atomic<size_t> next_tlcs_morsel{0};

        auto tlcs_worker = [&](size_t w) {
          if (tlcs_num_morsels == 0) {
            return;
          }
          TlcsFile::DecodedBlock blk1;
          TlcsFile::DecodedBlock blk2;
          TlcsFile::DecodedBlock blk3;
          TlcsFile::DecodedBlock blk_tmp;
          std::vector<uint8_t> stage1_col_gathered(stage1_cols.size(), 0);
          std::vector<uint8_t> s1_full_decoded(stage1_cols.size(), 0);
          std::vector<uint8_t> stage2_col_gathered(stage2_cols.size(), 0);
          std::vector<uint8_t> stage3_col_gathered(stage3_cols.size(), 0);
          std::vector<slot_t> fallback_s2_cols;
          std::vector<size_t> fallback_s2_pos;
          std::vector<uint32_t> sel_passed_i;
          std::vector<uint32_t> sel_passed_row;
          std::vector<uint8_t> io_scratch;
          std::vector<uint32_t> sel;
          sel.reserve(65536);
          std::vector<uint64_t> pax_mask_words;
          std::vector<uint64_t> anti_mask_words;
          std::vector<TlcsFile::MmapPaxNativeColumn> s1_pax_cols(
              stage1_cols.size());
          std::vector<std::vector<uint8_t>> s1_data_scratch(stage1_cols.size());
          std::vector<std::vector<uint8_t>> s1_nulls_scratch(
              stage1_cols.size());
          std::vector<uint8_t> pax_null_buf;
          TlcsFile::MmapReadContext s1_read_ctx;
          ColumnarChunk cur_chunk;
          bool cur_init = false;
          Row post_row(tlcs_post_filter_ok ? std::vector<Value>(out_cols)
                                           : std::vector<Value>{});
          ColumnLookupCache post_lookup_cache;
          size_t tlcs_row_bytes = 0;
          for (size_t k = 0; k < out_cols; ++k) {
            const ValueType vt = result_schema.GetColumn(k).Type();
            tlcs_row_bytes +=
                (vt == ValueType::kInt64 || vt == ValueType::kDate ||
                 vt == ValueType::kDouble)
                    ? size_t{9}
                    : size_t{32};
          }
          tlcs_row_bytes = std::max<size_t>(8, tlcs_row_bytes);
          size_t cur_morsel = 0;
          auto flush_chunk = [&]() -> bool {
            if (!cur_init || cur_chunk.rows == 0) {
              return true;
            }
            const size_t approx_bytes = cur_chunk.rows * tlcs_row_bytes;
            if (!t_charges[w].TryAdd(approx_bytes) ||
                !morsel_columnar[cur_morsel].TryAppendChunk(
                    std::move(cur_chunk))) {
              abort_tlcs.store(true, std::memory_order_relaxed);
              cur_chunk = ColumnarChunk{};
              cur_init = false;
              return false;
            }
            cur_chunk = ColumnarChunk{};
            cur_init = false;
            return true;
          };

          while (!abort_tlcs.load(std::memory_order_relaxed)) {
            const size_t m =
                next_tlcs_morsel.fetch_add(1, std::memory_order_relaxed);
            if (m >= tlcs_num_morsels) {
              break;
            }
            cur_morsel = m;
            const size_t idx_begin = m * tlcs_morsel_blocks;
            const size_t idx_end =
                std::min(work_blocks, idx_begin + tlcs_morsel_blocks);
            for (size_t block_index = idx_begin; block_index < idx_end;
                 ++block_index) {
              if (abort_tlcs.load(std::memory_order_relaxed)) {
                return;
              }
              const uint32_t b = has_zm_filters
                                     ? candidate_blocks[block_index]
                                     : static_cast<uint32_t>(block_index);
              const bool all_match_peek =
                  integer_peeks.empty() ||
                  clean_tlcs->BlockAllRowsMatchPeek(b, integer_peeks);
              uint32_t rc = 0;
              bool select_all = false;
              stage1_col_gathered.assign(stage1_cols.size(), 0);
              bool stage2_gathered = false;
              if (runtime_filter == nullptr && tlcs_extra_rfs.empty() &&
                  all_match_peek) {
                // Decode all stage1 + stage2 columns directly; all rows pass.
                if (!stage1_cols.empty()) {
                  const Status st = clean_tlcs->DecodeBlockColumns(
                      b, stage1_cols, table.GetSchema(), &blk1, true,
                      &io_scratch,
                      /*allow_zero_copy_cache=*/true);
                  if (!st.ok()) {
                    std::scoped_lock lk(tlcs_err_mu);
                    if (tlcs_err.ok()) {
                      tlcs_err = st;
                    }
                    abort_tlcs.store(true, std::memory_order_relaxed);
                    return;
                  }
                  rc = blk1.row_count;
                }
                if (!stage2_cols.empty()) {
                  const Status st = clean_tlcs->DecodeBlockColumns(
                      b, stage2_cols, table.GetSchema(), &blk2, true,
                      &io_scratch,
                      /*allow_zero_copy_cache=*/true);
                  if (!st.ok()) {
                    std::scoped_lock lk(tlcs_err_mu);
                    if (tlcs_err.ok()) {
                      tlcs_err = st;
                    }
                    abort_tlcs.store(true, std::memory_order_relaxed);
                    return;
                  }
                  rc = blk2.row_count;
                }
                t_counters[w].seen += rc;
                if (rc == 0) {
                  continue;
                }
                select_all = true;
              } else {
                // Stage 1: try direct compressed-domain LLVM JIT over
                // mmap/paged `kPaxNativeNumeric` and `kFor` bytes (zero
                // full-column decompression).
                bool stage1_pax_done = false;
                if (stage1_pax_jit_eligible) {
                  auto eval_for_dense =
                      [](const TlcsFile::MmapPaxNativeColumn& mc,
                         const PaxDenseBitsetPred& pred, bool and_mode,
                         uint64_t* mask_words, uint32_t* alive_out) -> bool {
                    const uint32_t n = mc.row_count;
                    const uint32_t nw = (n + 63) / 64;
                    const auto base_u = static_cast<uint64_t>(mc.for_base);
                    const auto lo_u = static_cast<uint64_t>(pred.lo);
                    auto hit_v = [&](int64_t v) noexcept -> bool {
                      const uint64_t off = static_cast<uint64_t>(v) - lo_u;
                      return off < pred.span &&
                             ((pred.bits[off >> 6] >> (off & 63)) &
                              uint64_t{1}) != 0;
                    };
                    if (mc.for_width == 0) {
                      if (!hit_v(mc.for_base)) {
                        std::memset(mask_words, 0, nw * sizeof(uint64_t));
                        *alive_out = 0;
                        return true;
                      }
                      if (!and_mode) {
                        for (uint32_t wi = 0; wi < nw; ++wi) {
                          const uint32_t rem = n - (wi * 64);
                          mask_words[wi] = (rem >= 64)
                                               ? ~0ULL
                                               : ((uint64_t{1} << rem) - 1ULL);
                        }
                        *alive_out = n;
                        return true;
                      }
                      uint32_t al = 0;
                      for (uint32_t wi = 0; wi < nw; ++wi) {
                        al += static_cast<uint32_t>(
                            std::popcount(mask_words[wi]));
                      }
                      *alive_out = al;
                      return true;
                    }
                    const uint8_t* dp = mc.raw_bytes.data();
                    if (mc.raw_bytes.size() !=
                        static_cast<size_t>(n) * mc.for_width) {
                      return false;
                    }
                    // Width-specialized tight dense-bitset loop.
                    auto run_dense_typed = [&]<typename T>() -> uint32_t {
                      if (pred.span == 0 || pred.bits == nullptr) {
                        std::memset(mask_words, 0, nw * sizeof(uint64_t));
                        return 0;
                      }
                      const uint64_t bmlo = base_u - lo_u;
                      const auto* tp = reinterpret_cast<const T*>(dp);
                      uint32_t al = 0;
                      for (uint32_t wi = 0; wi < nw; ++wi) {
                        const uint32_t rbase = wi * 64;
                        const uint32_t wlen = std::min<uint32_t>(64, n - rbase);
                        uint64_t wmask = 0;
                        if (and_mode) {
                          uint64_t prev = mask_words[wi];
                          if (prev == 0) {
                            continue;
                          }
                          while (prev != 0) {
                            const auto bi =
                                static_cast<uint32_t>(std::countr_zero(prev));
                            prev &= prev - 1;
                            const uint64_t off =
                                (sizeof(T) == 8
                                     ? (static_cast<uint64_t>(tp[rbase + bi]) -
                                        lo_u)
                                     : (static_cast<uint64_t>(tp[rbase + bi]) +
                                        bmlo));
                            const uint64_t safe_wi =
                                off < pred.span ? (off >> 6) : 0ULL;
                            const bool hit =
                                off < pred.span &&
                                ((pred.bits[safe_wi] >> (off & 63)) & 1ULL) !=
                                    0;
                            wmask |= static_cast<uint64_t>(hit) << bi;
                          }
                        } else {
                          for (uint32_t bi = 0; bi < wlen; ++bi) {
                            const uint64_t off =
                                (sizeof(T) == 8
                                     ? (static_cast<uint64_t>(tp[rbase + bi]) -
                                        lo_u)
                                     : (static_cast<uint64_t>(tp[rbase + bi]) +
                                        bmlo));
                            const uint64_t safe_wi =
                                off < pred.span ? (off >> 6) : 0ULL;
                            const bool hit =
                                off < pred.span &&
                                ((pred.bits[safe_wi] >> (off & 63)) & 1ULL) !=
                                    0;
                            wmask |= static_cast<uint64_t>(hit) << bi;
                          }
                        }
                        mask_words[wi] = wmask;
                        al += static_cast<uint32_t>(std::popcount(wmask));
                      }
                      return al;
                    };
                    if (mc.for_width == 1) {
                      *alive_out =
                          run_dense_typed.template operator()<uint8_t>();
                    } else if (mc.for_width == 2) {
                      *alive_out =
                          run_dense_typed.template operator()<uint16_t>();
                    } else if (mc.for_width == 4) {
                      *alive_out =
                          run_dense_typed.template operator()<uint32_t>();
                    } else if (mc.for_width == 8) {
                      *alive_out =
                          run_dense_typed.template operator()<uint64_t>();
                    } else {
                      return false;
                    }
                    return true;
                  };
                  auto eval_for_range =
                      [](const TlcsFile::MmapPaxNativeColumn& mc,
                         const PaxIntRangePred& pred, bool and_mode,
                         uint64_t* mask_words, uint32_t* alive_out) -> bool {
                    const uint32_t n = mc.row_count;
                    const uint32_t nw = (n + 63) / 64;
                    const auto base_u = static_cast<uint64_t>(mc.for_base);
                    auto hit_v = [&](int64_t v) noexcept -> bool {
                      if (pred.has_lo && (pred.lo_inclusive ? (v < pred.lo)
                                                            : (v <= pred.lo))) {
                        return false;
                      }
                      if (pred.has_hi && (pred.hi_inclusive ? (v > pred.hi)
                                                            : (v >= pred.hi))) {
                        return false;
                      }
                      return true;
                    };
                    if (mc.for_width == 0) {
                      if (!hit_v(mc.for_base)) {
                        std::memset(mask_words, 0, nw * sizeof(uint64_t));
                        *alive_out = 0;
                        return true;
                      }
                      if (!and_mode) {
                        for (uint32_t wi = 0; wi < nw; ++wi) {
                          const uint32_t rem = n - (wi * 64);
                          mask_words[wi] = (rem >= 64)
                                               ? ~0ULL
                                               : ((uint64_t{1} << rem) - 1ULL);
                        }
                        *alive_out = n;
                        return true;
                      }
                      uint32_t al = 0;
                      for (uint32_t wi = 0; wi < nw; ++wi) {
                        al += static_cast<uint32_t>(
                            std::popcount(mask_words[wi]));
                      }
                      *alive_out = al;
                      return true;
                    }
                    const uint8_t* dp = mc.raw_bytes.data();
                    if (mc.raw_bytes.size() !=
                        static_cast<size_t>(n) * mc.for_width) {
                      return false;
                    }
                    // Width-specialized tight loop (no per-row
                    // switch/branches).
                    auto run_range_typed = [&]<typename T>() -> uint32_t {
                      int64_t lo = std::numeric_limits<int64_t>::min();
                      int64_t hi = std::numeric_limits<int64_t>::max();
                      if (pred.has_lo) {
                        if (!pred.lo_inclusive &&
                            pred.lo == std::numeric_limits<int64_t>::max()) {
                          std::memset(mask_words, 0, nw * sizeof(uint64_t));
                          return 0;
                        }
                        lo = pred.lo_inclusive ? pred.lo : (pred.lo + 1);
                      }
                      if (pred.has_hi) {
                        if (!pred.hi_inclusive &&
                            pred.hi == std::numeric_limits<int64_t>::min()) {
                          std::memset(mask_words, 0, nw * sizeof(uint64_t));
                          return 0;
                        }
                        hi = pred.hi_inclusive ? pred.hi : (pred.hi - 1);
                      }
                      if (lo > hi) {
                        std::memset(mask_words, 0, nw * sizeof(uint64_t));
                        return 0;
                      }
                      const auto lo_u = static_cast<uint64_t>(lo);
                      const uint64_t rspan = static_cast<uint64_t>(hi) - lo_u;
                      const uint64_t bmlo = base_u - lo_u;
                      const auto* tp = reinterpret_cast<const T*>(dp);
                      uint32_t al = 0;
                      for (uint32_t wi = 0; wi < nw; ++wi) {
                        const uint32_t rbase = wi * 64;
                        const uint32_t wlen = std::min<uint32_t>(64, n - rbase);
                        uint64_t wmask = 0;
                        if (and_mode) {
                          uint64_t prev = mask_words[wi];
                          if (prev == 0) {
                            continue;
                          }
                          if (prev == ~uint64_t{0} && wlen == 64) {
                            for (uint32_t bi = 0; bi < 64; ++bi) {
                              const uint64_t off =
                                  (sizeof(T) == 8 ? (static_cast<uint64_t>(
                                                         tp[rbase + bi]) -
                                                     lo_u)
                                                  : (static_cast<uint64_t>(
                                                         tp[rbase + bi]) +
                                                     bmlo));
                              wmask |= static_cast<uint64_t>(off <= rspan)
                                       << bi;
                            }
                          } else {
                            while (prev != 0) {
                              const auto bi =
                                  static_cast<uint32_t>(std::countr_zero(prev));
                              prev &= prev - 1;
                              const uint64_t off =
                                  (sizeof(T) == 8 ? (static_cast<uint64_t>(
                                                         tp[rbase + bi]) -
                                                     lo_u)
                                                  : (static_cast<uint64_t>(
                                                         tp[rbase + bi]) +
                                                     bmlo));
                              wmask |= static_cast<uint64_t>(off <= rspan)
                                       << bi;
                            }
                          }
                        } else {
                          for (uint32_t bi = 0; bi < wlen; ++bi) {
                            const uint64_t off =
                                (sizeof(T) == 8
                                     ? (static_cast<uint64_t>(tp[rbase + bi]) -
                                        lo_u)
                                     : (static_cast<uint64_t>(tp[rbase + bi]) +
                                        bmlo));
                            wmask |= static_cast<uint64_t>(off <= rspan) << bi;
                          }
                        }
                        mask_words[wi] = wmask;
                        al += static_cast<uint32_t>(std::popcount(wmask));
                      }
                      return al;
                    };
                    if (mc.for_width == 1) {
                      *alive_out =
                          run_range_typed.template operator()<uint8_t>();
                    } else if (mc.for_width == 2) {
                      *alive_out =
                          run_range_typed.template operator()<uint16_t>();
                    } else if (mc.for_width == 4) {
                      *alive_out =
                          run_range_typed.template operator()<uint32_t>();
                    } else if (mc.for_width == 8) {
                      *alive_out =
                          run_range_typed.template operator()<uint64_t>();
                    } else {
                      return false;
                    }
                    return true;
                  };

                  auto eval_ndict_pred =
                      [](const TlcsFile::MmapPaxNativeColumn& mc, auto&& hit_v,
                         bool and_mode, uint64_t* mask_words,
                         uint32_t* alive_out) -> bool {
                    if (mc.dict == nullptr || mc.type == ValueType::kDouble ||
                        mc.type == ValueType::kVarChar) {
                      return false;
                    }
                    const uint32_t n = mc.row_count;
                    const uint32_t nw = (n + 63) / 64;
                    const auto entries = mc.dict->IntEntries();
                    if (mc.is_const_code && mc.raw_bytes.empty()) {
                      const bool ok =
                          mc.const_code != LSTableColumnDictionary::kNullCode &&
                          mc.const_code < entries.size() &&
                          hit_v(entries[mc.const_code]);
                      if (!ok) {
                        std::memset(mask_words, 0, nw * sizeof(uint64_t));
                        *alive_out = 0;
                        return true;
                      }
                      if (!and_mode) {
                        for (uint32_t wi = 0; wi < nw; ++wi) {
                          const uint32_t rem = n - (wi * 64);
                          mask_words[wi] = (rem >= 64)
                                               ? ~0ULL
                                               : ((uint64_t{1} << rem) - 1ULL);
                        }
                        *alive_out = n;
                        return true;
                      }
                      uint32_t al = 0;
                      for (uint32_t wi = 0; wi < nw; ++wi) {
                        al += static_cast<uint32_t>(
                            std::popcount(mask_words[wi]));
                      }
                      *alive_out = al;
                      return true;
                    }
                    if (mc.raw_bytes.size() != n) {
                      return false;
                    }
                    std::array<uint64_t, 4> pass_bits{0, 0, 0, 0};
                    bool any_pass = false;
                    const size_t nent = std::min<size_t>(entries.size(), 255);
                    for (size_t c = 0; c < nent; ++c) {
                      if (c == LSTableColumnDictionary::kNullCode) {
                        continue;
                      }
                      if (hit_v(entries[c])) {
                        pass_bits[c >> 6] |= (uint64_t{1} << (c & 63));
                        any_pass = true;
                      }
                    }
                    if (!any_pass) {
                      std::memset(mask_words, 0, nw * sizeof(uint64_t));
                      *alive_out = 0;
                      return true;
                    }
                    const uint8_t* dp = mc.raw_bytes.data();
                    uint32_t al = 0;
                    for (uint32_t wi = 0; wi < nw; ++wi) {
                      const uint32_t rbase = wi * 64;
                      const uint32_t wlen = std::min<uint32_t>(64, n - rbase);
                      uint64_t wmask = 0;
                      if (and_mode) {
                        uint64_t prev = mask_words[wi];
                        if (prev == 0) {
                          continue;
                        }
                        while (prev != 0) {
                          const auto bi =
                              static_cast<uint32_t>(std::countr_zero(prev));
                          prev &= prev - 1;
                          const uint8_t c = dp[rbase + bi];
                          if (((pass_bits[c >> 6] >> (c & 63)) & 1ULL) != 0) {
                            wmask |= (uint64_t{1} << bi);
                          }
                        }
                      } else {
                        for (uint32_t bi = 0; bi < wlen; ++bi) {
                          const uint8_t c = dp[rbase + bi];
                          if (((pass_bits[c >> 6] >> (c & 63)) & 1ULL) != 0) {
                            wmask |= (uint64_t{1} << bi);
                          }
                        }
                      }
                      mask_words[wi] = wmask;
                      al += static_cast<uint32_t>(std::popcount(wmask));
                    }
                    *alive_out = al;
                    return true;
                  };

                  auto eval_col_dense =
                      [&](const TlcsFile::MmapPaxNativeColumn& mc,
                          const PaxDenseBitsetPred& pred, bool and_mode,
                          uint64_t* mask_words, uint32_t* alive_out) -> bool {
                    if (mc.encoding == TlcsColumnEncoding::kPaxNativeNumeric) {
                      return PaxCompressedJit::FilterDenseBitsetNativeBlock(
                          mc.raw_bytes, mc.row_count, pred, and_mode,
                          mask_words, alive_out, &t_jit_stats[w]);
                    }
                    if (mc.encoding == TlcsColumnEncoding::kFor) {
                      return eval_for_dense(mc, pred, and_mode, mask_words,
                                            alive_out);
                    }
                    if (mc.encoding == TlcsColumnEncoding::kNarrowDict) {
                      const auto lo_u = static_cast<uint64_t>(pred.lo);
                      return eval_ndict_pred(
                          mc,
                          [&](int64_t v) noexcept {
                            const uint64_t off =
                                static_cast<uint64_t>(v) - lo_u;
                            return off < pred.span &&
                                   ((pred.bits[off >> 6] >> (off & 63)) &
                                    uint64_t{1}) != 0;
                          },
                          and_mode, mask_words, alive_out);
                    }
                    return false;
                  };
                  auto eval_col_range =
                      [&](const TlcsFile::MmapPaxNativeColumn& mc,
                          const PaxIntRangePred& pred, bool and_mode,
                          uint64_t* mask_words, uint32_t* alive_out) -> bool {
                    if (mc.encoding == TlcsColumnEncoding::kPaxNativeNumeric) {
                      return PaxCompressedJit::FilterRangeNativeBlock(
                          mc.raw_bytes, mc.row_count, pred, and_mode,
                          mask_words, alive_out, &t_jit_stats[w]);
                    }
                    if (mc.encoding == TlcsColumnEncoding::kFor) {
                      return eval_for_range(mc, pred, and_mode, mask_words,
                                            alive_out);
                    }
                    if (mc.encoding == TlcsColumnEncoding::kNarrowDict) {
                      return eval_ndict_pred(
                          mc,
                          [&](int64_t v) noexcept {
                            if (pred.has_lo &&
                                (pred.lo_inclusive ? (v < pred.lo)
                                                   : (v <= pred.lo))) {
                              return false;
                            }
                            if (pred.has_hi &&
                                (pred.hi_inclusive ? (v > pred.hi)
                                                   : (v >= pred.hi))) {
                              return false;
                            }
                            return true;
                          },
                          and_mode, mask_words, alive_out);
                    }
                    return false;
                  };

                  // Load Stage 1 columns lazily on demand so blocks pruned to 0
                  // rows by the first filter never even read subsequent
                  // columns.
                  std::array<uint8_t, 16> s1_loaded{};
                  auto ensure_s1_col = [&](size_t idx) -> bool {
                    if (idx < s1_loaded.size() && s1_loaded[idx] != 0) {
                      return true;
                    }
                    if (!clean_tlcs->TryGetMmapPaxNativeColumn(
                            b, stage1_cols[idx], &s1_pax_cols[idx],
                            &s1_data_scratch[idx], &s1_nulls_scratch[idx],
                            &s1_read_ctx) ||
                        s1_pax_cols[idx].is_unsigned) {
                      return false;
                    }
                    if (idx < s1_loaded.size()) {
                      s1_loaded[idx] = 1;
                    }
                    return true;
                  };

                  bool ok_jit = true;
                  bool has_mask = false;
                  uint32_t alive = 0;
                  uint32_t nwords = 0;
                  if (runtime_filter != nullptr) {
                    if (!ensure_s1_col(0)) {
                      ok_jit = false;
                    } else {
                      rc = s1_pax_cols[0].row_count;
                      nwords = (rc + 63) / 64;
                      pax_mask_words.resize(nwords);
                      alive = rc;
                      if (rc > 0) {
                        PaxDenseBitsetPred rf_pred{
                            .lo = rf_lo, .span = rf_span, .bits = rf_bits};
                        ok_jit = eval_col_dense(s1_pax_cols[0], rf_pred, false,
                                                pax_mask_words.data(), &alive);
                        has_mask = true;
                      }
                    }
                  }
                  for (size_t ei = 0; ok_jit && (!has_mask || alive > 0) &&
                                      ei < tlcs_extra_rfs.size();
                       ++ei) {
                    const size_t s1_i = extra_rf_s1_idx[ei];
                    if (!ensure_s1_col(s1_i)) {
                      ok_jit = false;
                      break;
                    }
                    if (!has_mask) {
                      rc = s1_pax_cols[s1_i].row_count;
                      nwords = (rc + 63) / 64;
                      pax_mask_words.resize(nwords);
                      alive = rc;
                      if (rc == 0) {
                        break;
                      }
                    }
                    const TlcsExtraRf& ef = tlcs_extra_rfs[ei];
                    const RuntimeFilterGroup* ef_rf = ef.rf;
                    const int64_t elo = ef_rf->Lo();
                    const uint64_t espan = static_cast<uint64_t>(ef_rf->Hi()) -
                                           static_cast<uint64_t>(elo) + 1ULL;
                    PaxDenseBitsetPred ef_pred{
                        .lo = elo,
                        .span = espan,
                        .bits = ef_rf->dense_bits_data()};
                    if (!ef.negated) {
                      ok_jit =
                          eval_col_dense(s1_pax_cols[s1_i], ef_pred, has_mask,
                                         pax_mask_words.data(), &alive);
                    } else if (s1_pax_cols[s1_i].has_null && ef.allow_null) {
                      // Under NOT EXISTS, NULL probe rows must survive even if
                      // their dummy payload value collides with the dense set;
                      // fall back to the NULL-aware Stage-1 path for this
                      // block.
                      ok_jit = false;
                      break;
                    } else {
                      anti_mask_words.resize(nwords);
                      uint32_t anti_alive = rc;
                      ok_jit =
                          eval_col_dense(s1_pax_cols[s1_i], ef_pred,
                                         /*and_mode=*/false,
                                         anti_mask_words.data(), &anti_alive);
                      if (ok_jit) {
                        uint32_t new_alive = 0;
                        for (uint32_t wi = 0; wi < nwords; ++wi) {
                          const uint32_t rem = rc - (wi * 64);
                          const uint64_t valid =
                              (rem >= 64) ? ~uint64_t{0}
                                          : ((uint64_t{1} << rem) - 1ULL);
                          const uint64_t keep = (~anti_mask_words[wi]) & valid;
                          pax_mask_words[wi] =
                              has_mask ? (pax_mask_words[wi] & keep) : keep;
                          new_alive += static_cast<uint32_t>(
                              std::popcount(pax_mask_words[wi]));
                        }
                        alive = new_alive;
                      }
                    }
                    has_mask = true;
                  }
                  if (ok_jit && (!has_mask || alive > 0) && !all_match_peek) {
                    for (size_t pi = 0; ok_jit && (!has_mask || alive > 0) &&
                                        pi < merged_peek_preds.size();
                         ++pi) {
                      const size_t s1_i = merged_peek_s1_idx[pi];
                      if (!ensure_s1_col(s1_i)) {
                        ok_jit = false;
                        break;
                      }
                      if (!has_mask) {
                        rc = s1_pax_cols[s1_i].row_count;
                        nwords = (rc + 63) / 64;
                        pax_mask_words.resize(nwords);
                        alive = rc;
                        if (rc == 0) {
                          break;
                        }
                      }
                      ok_jit = eval_col_range(s1_pax_cols[s1_i],
                                              merged_peek_preds[pi], has_mask,
                                              pax_mask_words.data(), &alive);
                      has_mask = true;
                    }
                  }
                  if (ok_jit && has_mask) {
                    {
                      t_counters[w].seen += rc;
                      if (rc == 0 || alive == 0) {
                        ++t_counters[w].jit_blks;
                        continue;
                      }
                      sel.clear();
                      sel.reserve(alive);
                      if (!has_mask) {
                        sel.resize(rc);
                        for (uint32_t r = 0; r < rc; ++r) {
                          sel[r] = r;
                        }
                      } else {
                        for (uint32_t wi = 0; wi < nwords; ++wi) {
                          uint64_t word = pax_mask_words[wi];
                          const uint32_t rbase = wi * 64;
                          while (word != 0) {
                            const auto bit =
                                static_cast<uint32_t>(std::countr_zero(word));
                            word &= word - 1;
                            sel.push_back(rbase + bit);
                          }
                        }
                      }
                      // Exclude rows that are NULL in any filtered Stage 1
                      // column (sparse gather over surviving rows only).
                      bool null_ok = true;
                      auto apply_null_mask = [&](size_t s1_idx) {
                        const auto& mc = s1_pax_cols[s1_idx];
                        if (!mc.has_null || sel.empty()) {
                          return;
                        }
                        size_t out_n = 0;
                        if (mc.nulls_bytes.size() == rc) {
                          const uint8_t* np = mc.nulls_bytes.data();
                          for (size_t i = 0; i < sel.size(); ++i) {
                            const uint32_t r = sel[i];
                            sel[out_n] = r;
                            out_n += static_cast<size_t>(np[r] == 0U);
                          }
                        } else {
                          pax_null_buf.resize(sel.size());
                          if (!tlcs_compression::GatherCompactNulls(
                                  mc.nulls_bytes, rc, sel,
                                  pax_null_buf.data())) {
                            null_ok = false;
                            return;
                          }
                          for (size_t i = 0; i < sel.size(); ++i) {
                            sel[out_n] = sel[i];
                            out_n += static_cast<size_t>(pax_null_buf[i] == 0U);
                          }
                        }
                        sel.resize(out_n);
                      };
                      if (runtime_filter != nullptr) {
                        apply_null_mask(0);
                      }
                      for (size_t ei = 0; null_ok && !sel.empty() &&
                                          ei < extra_rf_s1_idx.size();
                           ++ei) {
                        if (!tlcs_extra_rfs[ei].allow_null) {
                          apply_null_mask(extra_rf_s1_idx[ei]);
                        }
                      }
                      if (!all_match_peek) {
                        for (size_t pi = 0; null_ok && !sel.empty() &&
                                            pi < merged_peek_s1_idx.size();
                             ++pi) {
                          apply_null_mask(merged_peek_s1_idx[pi]);
                        }
                      }
                      if (null_ok) {
                        if (sel.empty()) {
                          continue;
                        }
                        if (any_stage1_in_output) {
                          if (sel.size() * 4 < rc &&
                              clean_tlcs->TryGatherMmapFixedColumns(
                                  b, stage1_cols, sel, table.GetSchema(), &blk1,
                                  &io_scratch)) {
                            stage1_col_gathered.assign(stage1_cols.size(), 1);
                            ++t_counters[w].s1_gath;
                          } else {
                            const Status st1 = clean_tlcs->DecodeBlockColumns(
                                b, stage1_cols, table.GetSchema(), &blk1, true,
                                &io_scratch, /*allow_zero_copy_cache=*/true);
                            if (!st1.ok()) {
                              std::scoped_lock lk(tlcs_err_mu);
                              if (tlcs_err.ok()) {
                                tlcs_err = st1;
                              }
                              abort_tlcs.store(true, std::memory_order_relaxed);
                              return;
                            }
                          }
                        }
                        stage1_pax_done = true;
                        ++t_counters[w].jit_blks;
                      }
                    }
                  }
                }
                if (!stage1_pax_done) {
                  ++t_counters[w].fb_blks;
                  // Fallback Stage 1: decode filter columns lazily one at a
                  // time in selectivity order so selective RFs prune rows (or
                  // entire blocks) before subsequent Stage-1 columns are
                  // decoded, and sparse-gather remaining Stage-1 columns in
                  // O(|sel|).
                  auto apply_rf_full =
                      [&](const TlcsFile::DecodedColumnChunk& col,
                          const RuntimeFilterGroup* rf, bool negated,
                          bool allow_null, uint32_t row_cnt,
                          size_t* sel_n_out) {
                        const int64_t* cells = col.int_cells.data();
                        size_t out_n = 0;
                        if (!col.has_null && rf->has_dense_bits()) {
                          const auto lo_u = static_cast<uint64_t>(rf->Lo());
                          const uint64_t span =
                              static_cast<uint64_t>(rf->Hi()) - lo_u + 1ULL;
                          const uint64_t* bits = rf->dense_bits_data();
                          for (uint32_t r = 0; r < row_cnt; ++r) {
                            const uint64_t off =
                                static_cast<uint64_t>(cells[r]) - lo_u;
                            const bool hit =
                                off < span && ((bits[off >> 6] >> (off & 63)) &
                                               uint64_t{1}) != 0;
                            const bool keep = negated ? !hit : hit;
                            sel[out_n] = r;
                            out_n += static_cast<size_t>(keep);
                          }
                        } else {
                          for (uint32_t r = 0; r < row_cnt; ++r) {
                            if (col.has_null && col.IsNull(r)) {
                              if (negated && allow_null) {
                                sel[out_n++] = r;
                              }
                              continue;
                            }
                            const bool in_set = !rf->Reject(cells[r]);
                            if (negated ? !in_set : in_set) {
                              sel[out_n++] = r;
                            }
                          }
                        }
                        *sel_n_out = out_n;
                      };
                  auto apply_rf_sel =
                      [&](const TlcsFile::DecodedColumnChunk& col,
                          const RuntimeFilterGroup* rf, bool negated,
                          bool allow_null, bool col_is_gathered,
                          size_t* sel_n_io) {
                        const int64_t* cells = col.int_cells.data();
                        const size_t cur_n = *sel_n_io;
                        size_t out_n = 0;
                        if (!col.has_null && rf->has_dense_bits()) {
                          const auto lo_u = static_cast<uint64_t>(rf->Lo());
                          const uint64_t span =
                              static_cast<uint64_t>(rf->Hi()) - lo_u + 1ULL;
                          const uint64_t* bits = rf->dense_bits_data();
                          if (col_is_gathered) {
                            for (size_t i = 0; i < cur_n; ++i) {
                              const uint64_t off =
                                  static_cast<uint64_t>(cells[i]) - lo_u;
                              const bool hit = off < span &&
                                               ((bits[off >> 6] >> (off & 63)) &
                                                uint64_t{1}) != 0;
                              const bool keep = negated ? !hit : hit;
                              sel[out_n] = sel[i];
                              out_n += static_cast<size_t>(keep);
                            }
                          } else {
                            for (size_t i = 0; i < cur_n; ++i) {
                              const uint32_t r = sel[i];
                              const uint64_t off =
                                  static_cast<uint64_t>(cells[r]) - lo_u;
                              const bool hit = off < span &&
                                               ((bits[off >> 6] >> (off & 63)) &
                                                uint64_t{1}) != 0;
                              const bool keep = negated ? !hit : hit;
                              sel[out_n] = r;
                              out_n += static_cast<size_t>(keep);
                            }
                          }
                        } else {
                          for (size_t i = 0; i < cur_n; ++i) {
                            const uint32_t idx = col_is_gathered
                                                     ? static_cast<uint32_t>(i)
                                                     : sel[i];
                            if (col.has_null && col.IsNull(idx)) {
                              if (negated && allow_null) {
                                sel[out_n++] = sel[i];
                              }
                              continue;
                            }
                            const bool in_set = !rf->Reject(cells[idx]);
                            if (negated ? !in_set : in_set) {
                              sel[out_n++] = sel[i];
                            }
                          }
                        }
                        *sel_n_io = out_n;
                      };
                  auto decode_one_s1 = [&](size_t s1_idx) -> bool {
                    const std::array<slot_t, 1> one_col{stage1_cols[s1_idx]};
                    const Status st1 = clean_tlcs->DecodeBlockColumns(
                        b, one_col, table.GetSchema(), &blk_tmp, true,
                        &io_scratch, /*allow_zero_copy_cache=*/true);
                    if (!st1.ok()) {
                      std::scoped_lock lk(tlcs_err_mu);
                      if (tlcs_err.ok()) {
                        tlcs_err = st1;
                      }
                      abort_tlcs.store(true, std::memory_order_relaxed);
                      return false;
                    }
                    if (blk1.columns.size() < stage1_cols.size()) {
                      blk1.columns.resize(stage1_cols.size());
                    }
                    if (blk1.cached_columns.size() < stage1_cols.size()) {
                      blk1.cached_columns.resize(stage1_cols.size(), nullptr);
                    }
                    if (!blk_tmp.cached_columns.empty() &&
                        blk_tmp.cached_columns[0] != nullptr) {
                      blk1.cached_columns[s1_idx] =
                          std::move(blk_tmp.cached_columns[0]);
                    } else {
                      blk1.cached_columns[s1_idx] = nullptr;
                      blk1.columns[s1_idx] = std::move(blk_tmp.columns[0]);
                    }
                    s1_full_decoded[s1_idx] = 1;
                    return true;
                  };

                  size_t sel_n = 0;
                  if (stage1_cols.size() <= 1) {
                    const Status st1 = clean_tlcs->DecodeBlockColumns(
                        b, stage1_cols, table.GetSchema(), &blk1, true,
                        &io_scratch, /*allow_zero_copy_cache=*/true);
                    if (!st1.ok()) {
                      std::scoped_lock lk(tlcs_err_mu);
                      if (tlcs_err.ok()) {
                        tlcs_err = st1;
                      }
                      abort_tlcs.store(true, std::memory_order_relaxed);
                      return;
                    }
                    rc = blk1.row_count;
                    t_counters[w].seen += rc;
                    if (rc == 0) {
                      continue;
                    }
                    sel.resize(rc);
                    if (!stage1_rfs_ordered.empty()) {
                      apply_rf_full(blk1.Column(0), stage1_rfs_ordered[0].rf,
                                    stage1_rfs_ordered[0].negated,
                                    stage1_rfs_ordered[0].allow_null, rc,
                                    &sel_n);
                      for (size_t ri = 1;
                           ri < stage1_rfs_ordered.size() && sel_n > 0; ++ri) {
                        apply_rf_sel(blk1.Column(0), stage1_rfs_ordered[ri].rf,
                                     stage1_rfs_ordered[ri].negated,
                                     stage1_rfs_ordered[ri].allow_null, false,
                                     &sel_n);
                      }
                    } else {
                      for (uint32_t r = 0; r < rc; ++r) {
                        sel[r] = r;
                      }
                      sel_n = rc;
                    }
                    if (sel_n == 0) {
                      continue;
                    }
                    s1_full_decoded.assign(stage1_cols.size(), 1);
                  } else {
                    s1_full_decoded.assign(stage1_cols.size(), 0);
                    blk1.columns.resize(stage1_cols.size());
                    blk1.cached_columns.assign(stage1_cols.size(), nullptr);
                    bool has_sel = false;
                    for (const auto& item : stage1_rfs_ordered) {
                      if (!has_sel) {
                        if (!decode_one_s1(item.s1_idx)) {
                          return;
                        }
                        rc = blk_tmp.row_count;
                        t_counters[w].seen += rc;
                        if (rc == 0) {
                          sel_n = 0;
                          break;
                        }
                        sel.resize(rc);
                        apply_rf_full(blk1.Column(item.s1_idx), item.rf,
                                      item.negated, item.allow_null, rc,
                                      &sel_n);
                        has_sel = true;
                        if (sel_n == 0) {
                          break;
                        }
                      } else if (s1_full_decoded[item.s1_idx] != 0) {
                        apply_rf_sel(blk1.Column(item.s1_idx), item.rf,
                                     item.negated, item.allow_null, false,
                                     &sel_n);
                        if (sel_n == 0) {
                          break;
                        }
                      } else {
                        const std::array<slot_t, 1> one_col{item.col};
                        if (sel_n * 4 < rc &&
                            clean_tlcs->TryGatherMmapFixedColumns(
                                b, one_col,
                                std::span<const uint32_t>(sel.data(), sel_n),
                                table.GetSchema(), &blk_tmp, &io_scratch)) {
                          apply_rf_sel(blk_tmp.Column(0), item.rf, item.negated,
                                       item.allow_null, true, &sel_n);
                        } else {
                          if (!decode_one_s1(item.s1_idx)) {
                            return;
                          }
                          apply_rf_sel(blk1.Column(item.s1_idx), item.rf,
                                       item.negated, item.allow_null, false,
                                       &sel_n);
                        }
                        if (sel_n == 0) {
                          break;
                        }
                      }
                    }
                    if (has_sel && sel_n == 0) {
                      continue;
                    }
                    if (!has_sel) {
                      if (!decode_one_s1(0)) {
                        return;
                      }
                      rc = blk_tmp.row_count;
                      t_counters[w].seen += rc;
                      if (rc == 0) {
                        continue;
                      }
                      sel.resize(rc);
                      for (uint32_t r = 0; r < rc; ++r) {
                        sel[r] = r;
                      }
                      sel_n = rc;
                    }
                  }
                  if (!all_match_peek) {
                    for (const IntegerPeekCompare& pk : integer_peeks) {
                      const auto s1_idx = static_cast<size_t>(std::distance(
                          stage1_cols.begin(),
                          std::ranges::find(stage1_cols, pk.column)));
                      bool peek_gathered = false;
                      if (s1_full_decoded[s1_idx] == 0) {
                        const std::array<slot_t, 1> one_col{pk.column};
                        if (sel_n * 4 < rc &&
                            clean_tlcs->TryGatherMmapFixedColumns(
                                b, one_col,
                                std::span<const uint32_t>(sel.data(), sel_n),
                                table.GetSchema(), &blk_tmp, &io_scratch)) {
                          peek_gathered = true;
                        } else if (!decode_one_s1(s1_idx)) {
                          return;
                        }
                      }
                      const auto& pcol = peek_gathered ? blk_tmp.Column(0)
                                                       : blk1.Column(s1_idx);
                      const int64_t* pcells = pcol.int_cells.data();
                      const int64_t rhs = pk.constant;
                      size_t out_n = 0;
                      if (!pcol.has_null) {
                        switch (pk.op) {
                          case BinaryOperation::kEquals:
                            for (size_t i = 0; i < sel_n; ++i) {
                              const uint32_t idx =
                                  peek_gathered ? static_cast<uint32_t>(i)
                                                : sel[i];
                              sel[out_n] = sel[i];
                              out_n += static_cast<size_t>(pcells[idx] == rhs);
                            }
                            break;
                          case BinaryOperation::kNotEquals:
                            for (size_t i = 0; i < sel_n; ++i) {
                              const uint32_t idx =
                                  peek_gathered ? static_cast<uint32_t>(i)
                                                : sel[i];
                              sel[out_n] = sel[i];
                              out_n += static_cast<size_t>(pcells[idx] != rhs);
                            }
                            break;
                          case BinaryOperation::kLessThan:
                            for (size_t i = 0; i < sel_n; ++i) {
                              const uint32_t idx =
                                  peek_gathered ? static_cast<uint32_t>(i)
                                                : sel[i];
                              sel[out_n] = sel[i];
                              out_n += static_cast<size_t>(pcells[idx] < rhs);
                            }
                            break;
                          case BinaryOperation::kLessThanEquals:
                            for (size_t i = 0; i < sel_n; ++i) {
                              const uint32_t idx =
                                  peek_gathered ? static_cast<uint32_t>(i)
                                                : sel[i];
                              sel[out_n] = sel[i];
                              out_n += static_cast<size_t>(pcells[idx] <= rhs);
                            }
                            break;
                          case BinaryOperation::kGreaterThan:
                            for (size_t i = 0; i < sel_n; ++i) {
                              const uint32_t idx =
                                  peek_gathered ? static_cast<uint32_t>(i)
                                                : sel[i];
                              sel[out_n] = sel[i];
                              out_n += static_cast<size_t>(pcells[idx] > rhs);
                            }
                            break;
                          case BinaryOperation::kGreaterThanEquals:
                            for (size_t i = 0; i < sel_n; ++i) {
                              const uint32_t idx =
                                  peek_gathered ? static_cast<uint32_t>(i)
                                                : sel[i];
                              sel[out_n] = sel[i];
                              out_n += static_cast<size_t>(pcells[idx] >= rhs);
                            }
                            break;
                          default:
                            break;
                        }
                      } else {
                        for (size_t i = 0; i < sel_n; ++i) {
                          const uint32_t idx =
                              peek_gathered ? static_cast<uint32_t>(i) : sel[i];
                          if (pcol.IsNull(idx)) {
                            continue;
                          }
                          const int64_t lv = pcells[idx];
                          bool ok = false;
                          switch (pk.op) {
                            case BinaryOperation::kEquals:
                              ok = (lv == rhs);
                              break;
                            case BinaryOperation::kNotEquals:
                              ok = (lv != rhs);
                              break;
                            case BinaryOperation::kLessThan:
                              ok = (lv < rhs);
                              break;
                            case BinaryOperation::kLessThanEquals:
                              ok = (lv <= rhs);
                              break;
                            case BinaryOperation::kGreaterThan:
                              ok = (lv > rhs);
                              break;
                            case BinaryOperation::kGreaterThanEquals:
                              ok = (lv >= rhs);
                              break;
                            default:
                              break;
                          }
                          if (ok) {
                            sel[out_n++] = sel[i];
                          }
                        }
                      }
                      sel_n = out_n;
                      if (sel_n == 0) {
                        break;
                      }
                    }
                  }
                  if (sel_n == 0) {
                    continue;
                  }
                  sel.resize(sel_n);
                  // Materialize any Stage-1 output columns that were sparse-
                  // gathered during filtering (and thus not yet stored in
                  // blk1).
                  if (any_stage1_in_output && stage1_cols.size() > 1) {
                    for (size_t j = 0; j < stage1_cols.size(); ++j) {
                      if (stage1_in_output[j] == 0 || s1_full_decoded[j] != 0) {
                        continue;
                      }
                      const std::array<slot_t, 1> one_col{stage1_cols[j]};
                      if (sel.size() * 4 < rc &&
                          clean_tlcs->TryGatherMmapFixedColumns(
                              b, one_col, sel, table.GetSchema(), &blk_tmp,
                              &io_scratch)) {
                        blk1.cached_columns[j] = nullptr;
                        blk1.columns[j] = std::move(blk_tmp.columns[0]);
                        stage1_col_gathered[j] = 1;
                      } else if (!decode_one_s1(j)) {
                        return;
                      }
                    }
                  }
                }
                if (!stage2_cols.empty()) {
                  stage2_col_gathered.assign(stage2_cols.size(), 0);
                  if (sel.size() * 4 < rc) {
                    stage2_gathered = clean_tlcs->TryGatherMmapFixedColumns(
                        b, stage2_cols, sel, table.GetSchema(), &blk2,
                        &io_scratch);
                    if (stage2_gathered) {
                      stage2_col_gathered.assign(stage2_cols.size(), 1);
                      ++t_counters[w].s2_gath;
                    } else if (stage2_cols.size() > 1) {
                      // Mixed encodings (e.g. kNarrowDict/kBitPackedFor +
                      // kXorDouble): sparse-gather each gatherable column in
                      // O(|sel|) and full-decode only the remaining column(s).
                      blk2.columns.resize(stage2_cols.size());
                      blk2.cached_columns.assign(stage2_cols.size(), nullptr);
                      fallback_s2_cols.clear();
                      fallback_s2_pos.clear();
                      for (size_t j = 0; j < stage2_cols.size(); ++j) {
                        const std::array<slot_t, 1> one_col{stage2_cols[j]};
                        if (clean_tlcs->TryGatherMmapFixedColumns(
                                b, one_col, sel, table.GetSchema(), &blk_tmp,
                                &io_scratch)) {
                          blk2.columns[j] = std::move(blk_tmp.columns[0]);
                          stage2_col_gathered[j] = 1;
                        } else {
                          fallback_s2_cols.push_back(stage2_cols[j]);
                          fallback_s2_pos.push_back(j);
                        }
                      }
                      if (!fallback_s2_cols.empty()) {
                        const Status st2 = clean_tlcs->DecodeBlockColumns(
                            b, fallback_s2_cols, table.GetSchema(), &blk_tmp,
                            true, &io_scratch,
                            /*allow_zero_copy_cache=*/true);
                        if (!st2.ok()) {
                          std::scoped_lock lk(tlcs_err_mu);
                          if (tlcs_err.ok()) {
                            tlcs_err = st2;
                          }
                          abort_tlcs.store(true, std::memory_order_relaxed);
                          return;
                        }
                        for (size_t fi = 0; fi < fallback_s2_pos.size(); ++fi) {
                          const size_t pos = fallback_s2_pos[fi];
                          if (fi < blk_tmp.cached_columns.size() &&
                              blk_tmp.cached_columns[fi] != nullptr) {
                            blk2.cached_columns[pos] =
                                std::move(blk_tmp.cached_columns[fi]);
                          } else {
                            blk2.columns[pos] = std::move(blk_tmp.columns[fi]);
                          }
                        }
                      }
                      stage2_gathered = true;  // handled per-column above
                    }
                  }
                  if (!stage2_gathered) {
                    const Status st2 = clean_tlcs->DecodeBlockColumns(
                        b, stage2_cols, table.GetSchema(), &blk2, true,
                        &io_scratch, /*allow_zero_copy_cache=*/true);
                    if (!st2.ok()) {
                      std::scoped_lock lk(tlcs_err_mu);
                      if (tlcs_err.ok()) {
                        tlcs_err = st2;
                      }
                      abort_tlcs.store(true, std::memory_order_relaxed);
                      return;
                    }
                  }
                }
              }

              if (tlcs_post_filter_ok) {
                sel_passed_i.clear();
                sel_passed_row.clear();
                for (size_t i = 0; i < sel.size(); ++i) {
                  for (size_t k = 0; k < out_cols; ++k) {
                    if (out_stage[k] == 3) {
                      continue;
                    }
                    const TlcsFile::DecodedColumnChunk& src =
                        out_stage[k] == 1 ? blk1.Column(out_stage_idx[k])
                                          : blk2.Column(out_stage_idx[k]);
                    const uint32_t r =
                        ((out_stage[k] == 1 &&
                          stage1_col_gathered[out_stage_idx[k]] != 0) ||
                         (out_stage[k] == 2 &&
                          stage2_col_gathered[out_stage_idx[k]] != 0))
                            ? static_cast<uint32_t>(i)
                            : sel[i];
                    if (src.has_null && src.IsNull(r)) {
                      post_row[k] = Value();
                    } else {
                      const ValueType vt = result_schema.GetColumn(k).Type();
                      if (vt == ValueType::kInt64) {
                        post_row[k] = Value(src.int_cells[r]);
                      } else if (vt == ValueType::kDate) {
                        post_row[k] = Value::DateFromDays(src.int_cells[r]);
                      } else if (vt == ValueType::kDouble) {
                        post_row[k] =
                            Value(std::bit_cast<double>(src.int_cells[r]));
                      } else if (vt == ValueType::kVarChar) {
                        post_row[k] = Value(std::string(src.VarcharAt(r)));
                      } else {
                        post_row[k] = Value();
                      }
                    }
                  }
                  Status row_err = Status::kSuccess;
                  const bool matched = MatchScanFilter(
                      post_row, result_schema, *scan_filter, outer, context,
                      ctes, &row_err, &post_lookup_cache);
                  if (!row_err.ok()) {
                    std::scoped_lock lk(tlcs_err_mu);
                    if (tlcs_err.ok()) {
                      tlcs_err = row_err;
                    }
                    abort_tlcs.store(true, std::memory_order_relaxed);
                    return;
                  }
                  if (matched) {
                    sel_passed_i.push_back(static_cast<uint32_t>(i));
                    sel_passed_row.push_back(sel[i]);
                  }
                }
                if (sel_passed_row.empty()) {
                  continue;
                }
                // Stage 3: decode/gather payload-only columns ONLY for rows
                // that survived both Stage 1 (RF/zone-map) and Stage 2
                // (post-filter predicates).
                if (!stage3_cols.empty()) {
                  stage3_col_gathered.assign(stage3_cols.size(), 0);
                  bool s3_done = false;
                  if (sel_passed_row.size() * 4 < rc) {
                    s3_done = clean_tlcs->TryGatherMmapFixedColumns(
                        b, stage3_cols, sel_passed_row, table.GetSchema(),
                        &blk3);
                    if (s3_done) {
                      stage3_col_gathered.assign(stage3_cols.size(), 1);
                    } else if (stage3_cols.size() > 1) {
                      blk3.columns.resize(stage3_cols.size());
                      blk3.cached_columns.assign(stage3_cols.size(), nullptr);
                      fallback_s2_cols.clear();
                      fallback_s2_pos.clear();
                      for (size_t j = 0; j < stage3_cols.size(); ++j) {
                        const std::array<slot_t, 1> one_col{stage3_cols[j]};
                        if (clean_tlcs->TryGatherMmapFixedColumns(
                                b, one_col, sel_passed_row, table.GetSchema(),
                                &blk_tmp)) {
                          blk3.columns[j] = std::move(blk_tmp.columns[0]);
                          stage3_col_gathered[j] = 1;
                        } else {
                          fallback_s2_cols.push_back(stage3_cols[j]);
                          fallback_s2_pos.push_back(j);
                        }
                      }
                      if (!fallback_s2_cols.empty()) {
                        const Status st3 = clean_tlcs->DecodeBlockColumns(
                            b, fallback_s2_cols, table.GetSchema(), &blk_tmp,
                            true, &io_scratch,
                            /*allow_zero_copy_cache=*/true);
                        if (!st3.ok()) {
                          std::scoped_lock lk(tlcs_err_mu);
                          if (tlcs_err.ok()) {
                            tlcs_err = st3;
                          }
                          abort_tlcs.store(true, std::memory_order_relaxed);
                          return;
                        }
                        for (size_t fi = 0; fi < fallback_s2_pos.size(); ++fi) {
                          const size_t pos = fallback_s2_pos[fi];
                          if (fi < blk_tmp.cached_columns.size() &&
                              blk_tmp.cached_columns[fi] != nullptr) {
                            blk3.cached_columns[pos] =
                                std::move(blk_tmp.cached_columns[fi]);
                          } else {
                            blk3.columns[pos] = std::move(blk_tmp.columns[fi]);
                          }
                        }
                      }
                      s3_done = true;
                    }
                  }
                  if (!s3_done) {
                    const Status st3 = clean_tlcs->DecodeBlockColumns(
                        b, stage3_cols, table.GetSchema(), &blk3, true,
                        &io_scratch, /*allow_zero_copy_cache=*/true);
                    if (!st3.ok()) {
                      std::scoped_lock lk(tlcs_err_mu);
                      if (tlcs_err.ok()) {
                        tlcs_err = st3;
                      }
                      abort_tlcs.store(true, std::memory_order_relaxed);
                      return;
                    }
                  }
                }
                for (size_t j = 0; j < sel_passed_row.size(); ++j) {
                  if (!cur_init) {
                    cur_chunk.InitFromSchema(result_schema, kColumnarChunkRows);
                    cur_init = true;
                  }
                  for (size_t k = 0; k < out_cols; ++k) {
                    const int8_t stg = out_stage[k];
                    const size_t sidx = out_stage_idx[k];
                    const TlcsFile::DecodedColumnChunk& src =
                        stg == 1 ? blk1.Column(sidx)
                                 : (stg == 2 ? blk2.Column(sidx)
                                             : blk3.Column(sidx));
                    const uint32_t r =
                        stg == 1 ? (stage1_col_gathered[sidx] != 0
                                        ? sel_passed_i[j]
                                        : sel_passed_row[j])
                                 : (stg == 2 ? (stage2_col_gathered[sidx] != 0
                                                    ? sel_passed_i[j]
                                                    : sel_passed_row[j])
                                             : (stage3_col_gathered[sidx] != 0
                                                    ? static_cast<uint32_t>(j)
                                                    : sel_passed_row[j]));
                    ColumnarColumn& dst = cur_chunk.columns[k];
                    if (src.has_null && src.IsNull(r)) {
                      dst.AppendNull(cur_chunk.rows);
                    } else {
                      if (dst.has_null) {
                        dst.nulls.push_back(0);
                      }
                      if (dst.type == ValueType::kInt64 ||
                          dst.type == ValueType::kDate) {
                        dst.ints.push_back(src.int_cells[r]);
                      } else if (dst.type == ValueType::kDouble) {
                        dst.doubles.push_back(
                            std::bit_cast<double>(src.int_cells[r]));
                      } else if (dst.type == ValueType::kVarChar) {
                        dst.strings.push_back(
                            dst.EnsureLocalArena()->Store(src.VarcharAt(r)));
                      }
                    }
                  }
                  ++cur_chunk.rows;
                  ++t_counters[w].out;
                  if (cur_chunk.rows >= kColumnarChunkRows) {
                    if (!flush_chunk()) {
                      return;
                    }
                  }
                }
                continue;
              }

              bool use_null_keep_i = false;
              if (!tlcs_null_peek_specs.empty()) {
                for (const TlcsNullPeekSpec& nps : tlcs_null_peek_specs) {
                  const TlcsFile::DecodedColumnChunk& src =
                      nps.in_stage1 ? blk1.Column(nps.stage_idx)
                                    : blk2.Column(nps.stage_idx);
                  if (!src.has_null) {
                    if (nps.is_null) {
                      sel.clear();
                      select_all = false;
                      break;
                    }
                    continue;
                  }
                  if (select_all) {
                    sel.clear();
                    for (uint32_t r = 0; r < rc; ++r) {
                      if (src.IsNull(r) == nps.is_null) {
                        sel.push_back(r);
                      }
                    }
                    select_all = false;
                  } else {
                    const bool col_gath =
                        nps.in_stage1
                            ? (stage1_col_gathered[nps.stage_idx] != 0)
                            : (stage2_col_gathered[nps.stage_idx] != 0);
                    if (!use_null_keep_i) {
                      sel_passed_i.clear();
                      size_t out_n = 0;
                      for (size_t i = 0; i < sel.size(); ++i) {
                        const uint32_t idx =
                            col_gath ? static_cast<uint32_t>(i) : sel[i];
                        if (src.IsNull(idx) == nps.is_null) {
                          sel[out_n++] = sel[i];
                          sel_passed_i.push_back(static_cast<uint32_t>(i));
                        }
                      }
                      sel.resize(out_n);
                      use_null_keep_i = true;
                    } else {
                      size_t out_n = 0;
                      for (size_t i = 0; i < sel.size(); ++i) {
                        const uint32_t idx =
                            col_gath ? sel_passed_i[i] : sel[i];
                        if (src.IsNull(idx) == nps.is_null) {
                          sel[out_n] = sel[i];
                          sel_passed_i[out_n] = sel_passed_i[i];
                          ++out_n;
                        }
                      }
                      sel.resize(out_n);
                      sel_passed_i.resize(out_n);
                    }
                  }
                  if (!select_all && sel.empty()) {
                    break;
                  }
                }
                if (!select_all && sel.empty()) {
                  continue;
                }
              }

              const size_t emit_n =
                  select_all ? static_cast<size_t>(rc) : sel.size();
              t_counters[w].out += emit_n;
              if (!cur_init) {
                cur_chunk.InitFromSchema(result_schema, kColumnarChunkRows);
                cur_init = true;
              }
              const size_t prev_rows = cur_chunk.rows;
              for (size_t k = 0; k < out_cols; ++k) {
                const TlcsFile::DecodedColumnChunk& src =
                    out_in_stage1[k] != 0 ? blk1.Column(out_stage_idx[k])
                                          : blk2.Column(out_stage_idx[k]);
                const bool col_is_gathered =
                    !select_all &&
                    ((out_in_stage1[k] != 0 &&
                      stage1_col_gathered[out_stage_idx[k]] != 0) ||
                     (out_in_stage1[k] == 0 &&
                      stage2_col_gathered[out_stage_idx[k]] != 0));
                const bool src_dense =
                    select_all || (col_is_gathered && !use_null_keep_i);
                const uint32_t* idx_arr = (col_is_gathered && use_null_keep_i)
                                              ? sel_passed_i.data()
                                              : sel.data();
                ColumnarColumn& dst = cur_chunk.columns[k];
                if (!src.has_null && !dst.has_null) {
                  if (dst.type == ValueType::kInt64 ||
                      dst.type == ValueType::kDate) {
                    const int64_t* sp = src.int_cells.data();
                    const size_t old_sz = dst.ints.size();
                    dst.ints.resize(old_sz + emit_n);
                    int64_t* dp = dst.ints.data() + old_sz;
                    if (src_dense) {
                      std::memcpy(dp, sp, emit_n * sizeof(int64_t));
                    } else {
                      for (size_t i = 0; i < emit_n; ++i) {
                        dp[i] = sp[idx_arr[i]];
                      }
                    }
                  } else if (dst.type == ValueType::kDouble) {
                    const int64_t* sp = src.int_cells.data();
                    const size_t old_sz = dst.doubles.size();
                    dst.doubles.resize(old_sz + emit_n);
                    double* dp = dst.doubles.data() + old_sz;
                    if (src_dense) {
                      std::memcpy(dp, sp, emit_n * sizeof(double));
                    } else {
                      for (size_t i = 0; i < emit_n; ++i) {
                        dp[i] = std::bit_cast<double>(sp[idx_arr[i]]);
                      }
                    }
                  } else if (dst.type == ValueType::kVarChar) {
                    ChunkStringArena* arena = dst.EnsureLocalArena();
                    ReserveGeometric(dst.strings, emit_n);
                    if (src_dense) {
                      for (uint32_t r = 0; r < emit_n; ++r) {
                        dst.strings.push_back(arena->Store(src.VarcharAt(r)));
                      }
                    } else {
                      for (size_t i = 0; i < emit_n; ++i) {
                        dst.strings.push_back(
                            arena->Store(src.VarcharAt(idx_arr[i])));
                      }
                    }
                  }
                } else {
                  // Nullable slow path.
                  size_t cur_r = prev_rows;
                  for (size_t i = 0; i < emit_n; ++i) {
                    const uint32_t r =
                        src_dense ? static_cast<uint32_t>(i) : idx_arr[i];
                    if (src.IsNull(r)) {
                      dst.AppendNull(cur_r);
                    } else {
                      if (dst.has_null) {
                        dst.nulls.push_back(0);
                      }
                      if (dst.type == ValueType::kInt64 ||
                          dst.type == ValueType::kDate) {
                        dst.ints.push_back(src.int_cells[r]);
                      } else if (dst.type == ValueType::kDouble) {
                        dst.doubles.push_back(
                            std::bit_cast<double>(src.int_cells[r]));
                      } else if (dst.type == ValueType::kVarChar) {
                        dst.strings.push_back(
                            dst.EnsureLocalArena()->Store(src.VarcharAt(r)));
                      }
                    }
                    ++cur_r;
                  }
                }
              }
              cur_chunk.rows += emit_n;
              if (cur_chunk.rows >= kColumnarChunkRows) {
                if (!flush_chunk()) {
                  return;
                }
              }
            }
            if (!flush_chunk()) {
              return;
            }
          }
        };

        const auto tlcs_begin = std::chrono::steady_clock::now();
        const Status run_st = RunParallelTasks(active_tworkers, tlcs_worker);
        if (run_st.ok() && tlcs_err.ok() &&
            !abort_tlcs.load(std::memory_order_relaxed)) {
          if (::tinylamb::platform::EnvTruthy("TINYLAMB_FUSION_DEBUG")) {
            const double tlcs_ms =
                std::chrono::duration<double, std::milli>(
                    std::chrono::steady_clock::now() - tlcs_begin)
                    .count();
            uint64_t jb = 0, fb = 0, s1g = 0, s2g = 0, s_out = 0, s_seen = 0;
            uint64_t rgs_jit = 0, rgs_fb = 0, rgs_empty = 0;
            for (size_t w = 0; w < tworkers; ++w) {
              jb += t_counters[w].jit_blks;
              fb += t_counters[w].fb_blks;
              s1g += t_counters[w].s1_gath;
              s2g += t_counters[w].s2_gath;
              s_out += t_counters[w].out;
              s_seen += t_counters[w].seen;
              rgs_jit += t_jit_stats[w].rgs_jit_executed;
              rgs_fb += t_jit_stats[w].rgs_fallback;
              rgs_empty += t_jit_stats[w].rgs_pruned_empty;
            }
            // Debug output is best effort and cannot change the scan status.
            // NOLINTNEXTLINE(cert-err33-c)
            std::fprintf(stderr,
                         "[scan-tlcs] blocks=%u out_cols=%zu stage1=%zu "
                         "stage2=%zu stage3=%zu elig=%d jit=%llu fb=%llu "
                         "rgs_jit=%llu rgs_fb=%llu rgs_emp=%llu "
                         "s1g=%llu s2g=%llu seen=%llu out=%llu ms=%.2f\n",
                         total_blocks, out_cols, stage1_cols.size(),
                         stage2_cols.size(), stage3_cols.size(),
                         stage1_pax_jit_eligible ? 1 : 0,
                         static_cast<unsigned long long>(jb),
                         static_cast<unsigned long long>(fb),
                         static_cast<unsigned long long>(rgs_jit),
                         static_cast<unsigned long long>(rgs_fb),
                         static_cast<unsigned long long>(rgs_empty),
                         static_cast<unsigned long long>(s1g),
                         static_cast<unsigned long long>(s2g),
                         static_cast<unsigned long long>(s_seen),
                         static_cast<unsigned long long>(s_out), tlcs_ms);
          }
          auto merged = std::make_shared<ColumnarTable>();
          bool tlcs_merge_ok = true;
          for (size_t m = 0; m < tlcs_num_morsels; ++m) {
            if (!merged->TryAppendTable(std::move(morsel_columnar[m]))) {
              tlcs_merge_ok = false;
              break;
            }
          }
          if (tlcs_merge_ok) {
            uint64_t total_seen = 0;
            uint64_t total_out = 0;
            for (size_t w = 0; w < active_tworkers; ++w) {
              total_seen += t_counters[w].seen;
              total_out += t_counters[w].out;
            }
            bool all_uniform_non_null = false;
            if (merged->total_rows > 0) {
              result->schema = RefineSchemaFromColumnarTable(
                  result_schema, *merged, &all_uniform_non_null);
            } else {
              result->schema = result_schema;
            }
            result->SetColumnarTable(std::move(merged), all_uniform_non_null);
            result->peak_intermediate_rows = std::max(
                result->peak_intermediate_rows, static_cast<size_t>(total_out));
            if (context.execution_runtime() != nullptr) {
              context.execution_runtime()->scan_rows += total_seen;
              context.execution_runtime()->scan_values_available +=
                  total_seen * table.GetSchema().ColumnCount();
              context.execution_runtime()->scan_values_decoded +=
                  total_out * out_cols;
              context.execution_runtime()->scan_output_rows += total_out;
            }
            return true;
          }
        }
        // If memory budget exceeded mid-scan, release charges and fall back
        // to the standard spillable morsel scan below.
      }
    }
  }
  if (lstable_store == nullptr && morsels.empty()) {
    if (row_workers <= 1) {
      return false;
    }
    const PageMorselsOutcome outcome = prepare_page_morsels();
    if (outcome == PageMorselsOutcome::kEmptyTrue) {
      return true;
    }
    if (outcome == PageMorselsOutcome::kBailFalse) {
      return false;
    }
    shards.resize(workers);
    shard_counts.resize(workers);
    worker_uniform_ok.assign(workers, 0);
    if (worker_programs.complete) {
      deferred_rows.resize(workers);
      for (Relation& deferred : deferred_rows) {
        deferred.schema = result_schema;
      }
    }
  }
  if (lstable_store == nullptr && !zm_pruned &&
      (row_workers <= 1 || workers <= 1 || morsels.size() < 2)) {
    return false;
  }
  std::optional<slot_t> lstable_key_column = full_key_column;
  // Reuse physical key runs for sparse probes of sorted immutable columns.
  // Only candidate positions are indexed; remaining predicates still run below.
  std::shared_ptr<const LSTableIntegerRuns> runtime_key_runs;
  if (lstable_store && (active_lstable_rf != nullptr) && lstable_key_column &&
      active_lstable_rf->has_dense_bits()) {
    const uint64_t span = static_cast<uint64_t>(active_lstable_rf->Hi()) -
                          static_cast<uint64_t>(active_lstable_rf->Lo());
    if (static_cast<double>(active_lstable_rf->DistinctKeys()) <
        (static_cast<double>(span) + 1.0) * 0.25) {
      runtime_key_runs = lstable_store->IntegerRuns(*lstable_key_column);
    }
  }
  // A join may publish an unordered key first and an ordered key as a
  // secondary predicate. Prefer the ordered key's physical runs, retaining
  // the former primary filter as an ordinary conjunct.
  if (lstable_store && !runtime_key_runs) {
    for (auto it = lstable_extra_rfs.begin(); it != lstable_extra_rfs.end();
         ++it) {
      const auto* group = it->group;
      if (it->negated || (group == nullptr) || !group->has_dense_bits()) {
        continue;
      }
      const uint64_t span = static_cast<uint64_t>(group->Hi()) -
                            static_cast<uint64_t>(group->Lo());
      if (static_cast<double>(group->DistinctKeys()) >=
          (static_cast<double>(span) + 1.0) * 0.25) {
        continue;
      }
      auto runs = lstable_store->IntegerRuns(it->column);
      if (!runs) {
        continue;
      }
      const LSTableExtraRf chosen = *it;
      if ((active_lstable_rf != nullptr) && lstable_key_column) {
        *it = LSTableExtraRf{.column = *lstable_key_column,
                             .group = active_lstable_rf};
      } else {
        lstable_extra_rfs.erase(it);
      }
      active_lstable_rf = chosen.group;
      lstable_key_column = chosen.column;
      runtime_key_runs = std::move(runs);
      break;
    }
  }
  std::shared_ptr<const LSTableIntegerRunBounds> runtime_run_bounds;
  const ScanIntInterval* bounded_interval = nullptr;
  if (runtime_key_runs) {
    for (const auto& interval : scan_intervals) {
      runtime_run_bounds =
          lstable_store->IntegerRunBounds(*lstable_key_column, interval.column);
      if (::tinylamb::platform::EnvTruthy("TINYLAMB_FUSION_DEBUG")) {
        // NOLINTNEXTLINE(cert-err33-c) error intentionally ignored
        std::fprintf(stderr,
                     "[scan-bounds] key=%u value=%u rows=%zu null=%d min=%lld "
                     "max=%lld available=%d columnar=%zu total=%zu rss=%llu\n",
                     *lstable_key_column, interval.column,
                     lstable_store->IntegerColumn(interval.column).size(),
                     lstable_store->column_has_null[interval.column],
                     static_cast<long long>(
                         lstable_store->column_min_int[interval.column]),
                     static_cast<long long>(
                         lstable_store->column_max_int[interval.column]),
                     static_cast<int>(runtime_run_bounds != nullptr),
                     ProcessMemoryBudget::Global().ColumnarUsed(),
                     ProcessMemoryBudget::Global().TotalUsed(),
                     static_cast<unsigned long long>(
                         ProcessMemoryBudget::Global().PeakRssBytes()));
      }
      if (runtime_run_bounds) {
        bounded_interval = &interval;
        break;
      }
    }
  }
  uint64_t estimated_scan_rows = lstable_store != nullptr
                                     ? lstable_store->total_rows
                                     : table.BackingColumnarRowCount();
  if (runtime_key_runs && runtime_key_runs->max_run_rows != 0) {
    // Bound the output by the actual bitmap population and the largest
    // physical run. Unlike a selectivity guess, this cannot underestimate
    // the rows passing the primary filter, even with skew or duplicate keys.
    uint64_t accepted_keys = 0;
    for (size_t w = 0; w < active_lstable_rf->dense_bits_word_count(); ++w) {
      accepted_keys += std::popcount(active_lstable_rf->dense_bits_data()[w]);
    }
    const uint64_t max_run = runtime_key_runs->max_run_rows;
    if (accepted_keys <= estimated_scan_rows / max_run) {
      estimated_scan_rows = accepted_keys * max_run;
    }
  } else if (lstable_store != nullptr && active_lstable_rf != nullptr &&
             lstable_key_column.has_value()) {
    // Exact upper bound from block-level integer/date zone maps: every
    // rejected block contributes 0 rows (Lean proof:
    // page_zone_map_list_prune_sound), so summing surviving blocks cannot
    // underestimate output rows while keeping selective scans (e.g. 31-day
    // filters in TPC-DS Q49/Q80/Q78) on the columnar sink.
    const slot_t key_col = *lstable_key_column;
    uint64_t surviving_rows = 0;
    for (const LSTablePageBlock& blk : lstable_store->blocks) {
      if (blk.row_count == 0) {
        continue;
      }
      if (key_col < blk.columns.size()) {
        const LSTableColumnBlock& kc = blk.columns[key_col];
        if (kc.has_min_max &&
            (kc.min_int > kc.max_int ||
             active_lstable_rf->RejectRange(kc.min_int, kc.max_int))) {
          continue;
        }
      }
      surviving_rows += blk.row_count;
    }
    estimated_scan_rows = std::min(estimated_scan_rows, surviving_rows);
  }
  if (lstable_store != nullptr) {
    // Lean proof: lean/TinylambOpt/VectorizedJoinAndPruning.lean
    //   (dict_code_counts_rf_upper_bound_sound)
    // For any active RF whose column has a complete dictionary with
    // code_counts, summing code_counts[code] over non-rejected int_entries
    // yields an exact upper bound on surviving rows in O(|dict|), keeping
    // selective scans (e.g. TPC-DS Q78) on the columnar sink even when the
    // table is not sorted by the filter key.
    auto tighten_with_dict_rf = [&](slot_t col, const RuntimeFilterGroup* rf,
                                    bool negated, bool allow_null) {
      if (rf == nullptr || col >= lstable_store->dictionaries.size()) {
        return;
      }
      const LSTableColumnDictionary& dict = lstable_store->dictionaries[col];
      const auto entries = dict.IntEntries();
      if (entries.empty() || dict.code_counts.size() < entries.size() ||
          entries.size() > 262144) {
        return;
      }
      uint64_t exact_rows = 0;
      for (size_t code = 0; code < entries.size(); ++code) {
        const int64_t cnt = dict.code_counts[code];
        const bool in_set = !rf->Reject(entries[code]);
        if (cnt > 0 && (negated ? !in_set : in_set)) {
          exact_rows += static_cast<uint64_t>(cnt);
        }
      }
      if (negated && allow_null && dict.code_counts.size() > entries.size() &&
          dict.code_counts[entries.size()] > 0) {
        exact_rows += static_cast<uint64_t>(dict.code_counts[entries.size()]);
      }
      estimated_scan_rows = std::min(estimated_scan_rows, exact_rows);
    };
    if (lstable_key_column.has_value() && active_lstable_rf != nullptr) {
      tighten_with_dict_rf(*lstable_key_column, active_lstable_rf, false,
                           false);
    }
    for (const LSTableExtraRf& erf : lstable_extra_rfs) {
      tighten_with_dict_rf(erf.column, erf.group, erf.negated, erf.allow_null);
    }
    // For non-dictionary integer columns with a membership RF (ExactSet /
    // Bloom / dense bits), take a small stratified sample across up to 4
    // blocks with a 2x safety margin so selective RFs (e.g. TPC-H Q09's 5.4%
    // partkey filter on 180M-row lineitem) stay on the columnar sink instead
    // of falling back to row-by-row spilling.
    auto tighten_with_sampled_int_rf = [&](slot_t col,
                                           const RuntimeFilterGroup* rf,
                                           bool negated, bool allow_null) {
      if (rf == nullptr || lstable_store->blocks.empty() ||
          lstable_store->total_rows == 0 ||
          (!rf->has_dense_bits() && rf->ExactKeys() == nullptr &&
           !rf->Has(RuntimeFilterKind::kBloom))) {
        return;
      }
      if (col < lstable_store->dictionaries.size() &&
          !lstable_store->dictionaries[col].IntEntries().empty()) {
        return;
      }
      const size_t nblocks = lstable_store->blocks.size();
      const size_t nsamples = std::min<size_t>(4, nblocks);
      uint64_t tested = 0;
      uint64_t accepted = 0;
      bool sample_ok = true;
      for (size_t s = 0; s < nsamples; ++s) {
        const size_t bidx = (s * nblocks) / nsamples;
        const LSTablePageBlock& blk = lstable_store->blocks[bidx];
        if (blk.row_count == 0 || col >= blk.columns.size()) {
          continue;
        }
        const LSTableColumnBlock& kc = blk.columns[col];
        const bool has_raw = kc.int_cells.size() >= blk.row_count;
        const bool has_const = !has_raw && kc.for_width == 0 &&
                               kc.has_min_max && kc.min_int == kc.max_int &&
                               kc.for_base == kc.min_int;
        const bool has_for =
            !has_raw && !has_const &&
            (kc.for_width == 1 || kc.for_width == 2 || kc.for_width == 4) &&
            kc.for_bytes.size() >=
                blk.row_count * static_cast<size_t>(kc.for_width);
        if (!has_raw && !has_const && !has_for) {
          sample_ok = false;
          break;
        }
        const size_t stride = std::max<size_t>(1, blk.row_count / 1024);
        for (size_t r = 0; r < blk.row_count; r += stride) {
          ++tested;
          if (kc.IsNull(r)) {
            if (negated && allow_null) {
              ++accepted;
            }
          } else {
            const bool in_set = !rf->Reject(kc.IntAt(r));
            if (negated ? !in_set : in_set) {
              ++accepted;
            }
          }
        }
      }
      if (sample_ok && tested >= 64) {
        const uint64_t mult = std::max<uint64_t>(1, accepted) * 2ULL;
        const uint64_t est =
            mult > (std::numeric_limits<uint64_t>::max() /
                    lstable_store->total_rows)
                ? lstable_store->total_rows
                : std::max<uint64_t>(
                      4096, (mult * lstable_store->total_rows) / tested);
        estimated_scan_rows = std::min(estimated_scan_rows, est);
      } else if (!negated && col < lstable_store->column_min_int.size() &&
                 col < lstable_store->column_max_int.size() &&
                 lstable_store->column_min_int[col] <
                     lstable_store->column_max_int[col]) {
        const uint64_t span =
            static_cast<uint64_t>(lstable_store->column_max_int[col]) -
            static_cast<uint64_t>(lstable_store->column_min_int[col]) + 1ULL;
        const uint64_t keys = rf->DistinctKeys();
        if (span > 0 && keys > 0 && keys < span / 4) {
          const double rate = std::min(
              1.0, ((static_cast<double>(keys) / static_cast<double>(span)) +
                    (rf->Has(RuntimeFilterKind::kBloom) ? 0.04 : 0.0)) *
                       2.0);
          const auto est = std::max<uint64_t>(
              4096, static_cast<uint64_t>(
                        static_cast<double>(lstable_store->total_rows) * rate));
          estimated_scan_rows = std::min(estimated_scan_rows, est);
        }
      }
    };
    if (lstable_key_column.has_value() && active_lstable_rf != nullptr) {
      tighten_with_sampled_int_rf(*lstable_key_column, active_lstable_rf, false,
                                  false);
    }
    for (const LSTableExtraRf& erf : lstable_extra_rfs) {
      tighten_with_sampled_int_rf(erf.column, erf.group, erf.negated,
                                  erf.allow_null);
    }
  }
  const Schema& est_schema = pushed_projection != nullptr
                                 ? pushed_projection->output_schema
                                 : result_schema;
  const size_t est_cols = est_schema.ColumnCount();
  size_t est_row_bytes = std::max<size_t>(64, est_cols * size_t{24});
  if (columnar_output && (lstable_store != nullptr ||
                          (pushed_projection == nullptr &&
                           morsel_schema_batch_ok && morsel_filter_batch_ok))) {
    size_t col_bytes = 0;
    for (size_t c = 0; c < est_cols; ++c) {
      const ValueType vt = est_schema.GetColumn(c).Type();
      if (vt == ValueType::kInt64 || vt == ValueType::kDate ||
          vt == ValueType::kDouble) {
        col_bytes += 9;
      } else {
        col_bytes += 32;
      }
    }
    est_row_bytes = std::max<size_t>(16, col_bytes);
  }
  const size_t est_in_memory_bytes =
      estimated_scan_rows > (std::numeric_limits<size_t>::max() / est_row_bytes)
          ? std::numeric_limits<size_t>::max()
          : static_cast<size_t>(estimated_scan_rows) * est_row_bytes;
  const auto& proc_budget = ProcessMemoryBudget::Global();
  const size_t op_override = proc_budget.OpMemoryOverrideBytes();
  const size_t scan_budget_cap =
      op_override > 0 ? op_override
                      : (QueryMemoryBudget::Global().Remaining() / 2);
  const bool estimated_fits_budget =
      !proc_budget.AlwaysSpillEnabled() &&
      (estimated_scan_rows == 0 || scan_budget_cap >= est_in_memory_bytes);
  const bool has_ample_memory_budget =
      Relation::HasAmpleMemoryBudget() && estimated_fits_budget;
  const bool fast_in_memory_append =
      lstable_fast_loop_decides_all && has_ample_memory_budget;
  const bool filter_unsigned_or_incomplete =
      filter_during_scan && scan_filter != nullptr &&
      (scan_filter->needs_unsigned_tagging ||
       (!worker_programs.complete && has_post_simple_filter));
  const bool use_batch_columnar_morsels =
      lstable_store == nullptr && columnar_output && has_ample_memory_budget &&
      result->rows.empty() && !result->HasSpill() &&
      result->columnar == nullptr && pushed_projection == nullptr &&
      morsel_schema_batch_ok && morsel_filter_batch_ok;
  const bool use_columnar_sink =
      use_batch_columnar_morsels ||
      (columnar_output && lstable_store != nullptr && has_ample_memory_budget &&
       result->rows.empty() && !result->HasSpill() &&
       result->columnar == nullptr && !filter_unsigned_or_incomplete);
  if (::tinylamb::platform::EnvTruthy("TINYLAMB_FUSION_DEBUG")) {
    // NOLINTNEXTLINE(cert-err33-c) error intentionally ignored
    std::fprintf(
        stderr,
        "[scan] rows=%llu estimate=%llu col_requested=%d sink=%d "
        "rf_col=%d rf_keys=%zu runs=%d remaining=%zu width=%zu bounds=%d\n",
        static_cast<unsigned long long>(
            lstable_store ? lstable_store->total_rows : 0),
        static_cast<unsigned long long>(estimated_scan_rows),
        static_cast<int>(columnar_output), static_cast<int>(use_columnar_sink),
        lstable_key_column ? static_cast<int>(*lstable_key_column) : -1,
        (active_lstable_rf != nullptr) ? active_lstable_rf->DistinctKeys() : 0,
        static_cast<int>(runtime_key_runs != nullptr),
        QueryMemoryBudget::Global().Remaining(), est_cols,
        static_cast<int>(runtime_run_bounds != nullptr));
  }
  std::optional<CompiledColumnarProjection> pushed_plan;
  std::vector<uint8_t> pushed_needed_by_bytecode;
  bool pushed_needs_bytecode_views = false;
  if (use_columnar_sink && pushed_projection != nullptr) {
    CompiledColumnarProjection compiled = CompiledColumnarProjection::Compile(
        pushed_projection->expressions, result_schema,
        pushed_projection->output_schema);
    if (compiled.all_fast) {
      pushed_needed_by_bytecode.assign(result_schema.ColumnCount(), 0);
      for (const auto& item : compiled.items) {
        if (item.kind == CompiledColumnarProjection::Kind::kBytecode &&
            item.bytecode.has_value()) {
          pushed_needs_bytecode_views = true;
          for (const BytecodeInstruction& inst :
               item.bytecode->Instructions()) {
            if (inst.opcode == BytecodeOp::kLoadColumn &&
                inst.operand < pushed_needed_by_bytecode.size()) {
              pushed_needed_by_bytecode[inst.operand] = 1;
            }
          }
        }
      }
      pushed_plan = std::move(compiled);
    }
  }
  const bool apply_pushed_proj = pushed_plan.has_value();
  const Schema& columnar_schema =
      apply_pushed_proj ? pushed_plan->output_schema : result_schema;
  std::vector<ColumnarTable> worker_columnar(use_columnar_sink ? workers : 0);
  std::atomic<bool> abort_columnar_scan{false};
  const auto materialize_lstable_row =
      [&](const LSTablePageBlock& blk,
          const LSTableColumnBlock* const* proj_cols,
          const int64_t* const* proj_int_ptrs, const ValueType* proj_types,
          bool blk_fast_scalar, size_t col_count, uint32_t r, Row* out_row) {
        if (col_count == 3) {
          out_row->values_.reserve(4);
        }
        out_row->values_.resize(col_count);
        if (blk_fast_scalar) [[likely]] {
          Value* const dst_base = out_row->values_.data();
          for (size_t k = 0; k < col_count; ++k) {
            Value& dst = dst_base[k];
            const ValueType vt = proj_types[k];
            dst.type = vt;
            const int64_t raw = proj_int_ptrs[k][r];
            if (vt == ValueType::kDouble) {
              dst.value.double_value = std::bit_cast<double>(raw);
            } else {
              dst.value.int_value = raw;
            }
          }
          return;
        }
        for (size_t k = 0; k < col_count; ++k) {
          const LSTableColumnBlock& col =
              proj_cols != nullptr
                  ? *proj_cols[k]
                  : blk.columns[projection != nullptr ? (*projection)[k]
                                                      : static_cast<slot_t>(k)];
          Value& dst = out_row->values_[k];
          if (col.has_null && col.IsNull(r)) [[unlikely]] {
            if (dst.type != ValueType::kNull) {
              dst = Value();
            }
            continue;
          }
          switch (col.type) {
            case ValueType::kInt64:
              dst.type = ValueType::kInt64;
              dst.value.int_value = col.int_cells[r];
              if (col.is_unsigned) [[unlikely]] {
                dst.SetUnsigned();
              }
              break;
            case ValueType::kDate:
              dst.type = ValueType::kDate;
              dst.value.int_value = col.int_cells[r];
              break;
            case ValueType::kDouble:
              dst.type = ValueType::kDouble;
              dst.value.double_value = std::bit_cast<double>(col.int_cells[r]);
              break;
            case ValueType::kVarChar: {
              const std::string_view sv = col.VarcharAt(r);
              dst.type = ValueType::kVarChar;
              dst.owned_data.assign(sv);
              dst.value.varchar_value = dst.owned_data;
              break;
            }
            default:
              if (dst.type != ValueType::kNull) {
                dst = Value();
              }
              break;
          }
        }
      };
  const auto scan_worker = [&](size_t w) {
    try {
      const auto record_worker_error = [&](Status st) {
        abort_columnar_scan.store(true, std::memory_order_relaxed);
        std::scoped_lock lock(error_mu);
        if (error != nullptr && *error == Status::kSuccess) {
          *error = std::move(st);
        } else if (error == nullptr && error_ex == Status::kSuccess) {
          error_ex = std::move(st);
        }
      };
      auto& local = shards[w];
      if (lstable_store != nullptr) {
        const auto* peek_ptr = integer_peeks.empty() ? nullptr : &integer_peeks;
        const size_t total_blocks = lstable_store->blocks.size();
        (void)lstable_blocks_per_morsel;
        const size_t blk_begin = (total_blocks * w) / workers;
        const size_t blk_end = (total_blocks * (w + 1)) / workers;
        size_t init_res = std::clamp<size_t>(
            lstable_store->total_rows / (workers * 8), 4096, 65536);
        if (!use_columnar_sink && fast_in_memory_append &&
            scan_filter == nullptr && tuple_filter == nullptr &&
            active_lstable_rf == nullptr && lstable_extra_rfs.empty()) {
          size_t exact_worker_rows = 0;
          for (size_t bi = blk_begin; bi < blk_end; ++bi) {
            exact_worker_rows += lstable_store->blocks[bi].row_count;
          }
          init_res = exact_worker_rows;
        }
        if (!use_columnar_sink) {
          local.rows.reserve(init_res);
        }
        ColumnarChunk cur_chunk;
        bool cur_chunk_init = false;
        std::vector<uint32_t> sel_buf;
        std::vector<uint32_t> rf_candidates;
        ColumnarScanScratch scan_scratch;
        struct PendingSelBlock {
          const LSTablePageBlock* blk{nullptr};
          uint32_t src_offset{0};
          uint32_t sel_begin{0};
          uint32_t sel_end{0};
          uint32_t count{0};
        };
        std::vector<PendingSelBlock> pending_blocks;
        std::vector<uint32_t> pending_sel;
        size_t pending_rows = 0;
        std::vector<uint8_t> pending_null_scratch;
        std::vector<std::unique_ptr<LSTableStore::LazyBlockScratch>>
            free_scratches;
        std::vector<std::unique_ptr<LSTableStore::LazyBlockScratch>>
            pending_scratches;
        std::unique_ptr<LSTableStore::LazyBlockScratch> active_scratch;
        using TransientKeepPtr = std::shared_ptr<
            const std::vector<std::unique_ptr<LSTableLazyDecodedBlock>>>;
        TransientKeepPtr active_transient_keep;
        std::vector<TransientKeepPtr> pending_transient_keeps;
        const auto release_pending_scratches = [&]() {
          for (auto& s : pending_scratches) {
            s->transient.clear();
            free_scratches.push_back(std::move(s));
          }
          pending_scratches.clear();
          pending_transient_keeps.clear();
        };
        if (use_columnar_sink) {
          sel_buf.reserve(kColumnarChunkRows);
          if (!apply_pushed_proj) {
            pending_blocks.reserve(128);
            pending_sel.reserve(kColumnarChunkRows);
            pending_null_scratch.resize(kColumnarChunkRows);
          }
          if (apply_pushed_proj && pushed_needs_bytecode_views) {
            const size_t ncols = result_schema.ColumnCount();
            scan_scratch.int_cols.resize(ncols);
            scan_scratch.str_cols.resize(ncols);
            scan_scratch.blk_views.resize(ncols);
          }
        }
        const auto flush_pending_batch = [&]() -> bool {
          if (pending_rows == 0) {
            return true;
          }
          const size_t ncols = columnar_schema.ColumnCount();
          ColumnarChunk out_chunk;
          out_chunk.InitFromSchema(columnar_schema, 0);
          out_chunk.rows = pending_rows;
          if (pending_blocks.size() == 1 &&
              pending_blocks[0].sel_begin == pending_blocks[0].sel_end) {
            const PendingSelBlock& ps = pending_blocks[0];
            bool pending_keep_has_varchar = false;
            for (const auto& tk : pending_transient_keeps) {
              if (tk == nullptr) {
                continue;
              }
              for (const auto& dec : *tk) {
                if (dec != nullptr && !dec->owned_varchar_bytes.empty()) {
                  pending_keep_has_varchar = true;
                  break;
                }
              }
              if (pending_keep_has_varchar) {
                break;
              }
            }
            bool chunk_borrows_transient = false;
            for (size_t k = 0; k < ncols; ++k) {
              const slot_t col_idx = projection != nullptr
                                         ? (*projection)[k]
                                         : static_cast<slot_t>(k);
              AppendLSTableColumnSlice(ps.blk->columns[col_idx], lstable_store,
                                       ps.src_offset, nullptr, ps.count,
                                       &out_chunk.columns[k], 0);
              ColumnarColumn& dst_col = out_chunk.columns[k];
              if (!pending_transient_keeps.empty() &&
                  dst_col.borrowed_dict_u8 != nullptr) {
                dst_col.MaterializeDictCodes(ps.count);
              }
              if (!pending_transient_keeps.empty()) {
                const bool is_owned_dict =
                    dst_col.encoding == ColumnarColumn::Encoding::kDictionary &&
                    dst_col.borrowed_dict_u8 == nullptr;
                const bool is_constant =
                    dst_col.encoding == ColumnarColumn::Encoding::kConstant;
                const bool is_flat =
                    dst_col.encoding == ColumnarColumn::Encoding::kFlat;
                if ((!is_flat && !is_owned_dict && !is_constant) ||
                    (pending_keep_has_varchar && !is_owned_dict &&
                     (dst_col.type == ValueType::kVarChar ||
                      dst_col.type == ValueType::kBytes))) {
                  chunk_borrows_transient = true;
                }
              }
            }
            if (chunk_borrows_transient) {
              for (auto& tk : pending_transient_keeps) {
                out_chunk.AppendKeepaliveUnique(tk);
              }
            }
            const Status append_st =
                worker_columnar[w].TryAppendChunkStatus(std::move(out_chunk));
            pending_blocks.clear();
            pending_sel.clear();
            pending_rows = 0;
            release_pending_scratches();
            if (!append_st.ok()) {
              record_worker_error(append_st);
              return false;
            }
            return true;
          }
          const uint32_t* __restrict sel_all = pending_sel.data();
          uint8_t* __restrict null_buf = pending_null_scratch.data();
          const auto gather_block_nulls =
              [&](const LSTableColumnBlock& bc, const PendingSelBlock& ps,
                  size_t out_off, uint8_t* seen_null) {
                const uint32_t cnt = ps.count;
                const uint8_t* sn =
                    !bc.nulls_view.empty()
                        ? bc.nulls_view.data()
                        : (bc.nulls.empty() ? nullptr : bc.nulls.data());
                if (!bc.has_null) {
                  std::memset(null_buf + out_off, 0, cnt);
                  return;
                }
                if (sn == nullptr) {
                  for (uint32_t i = 0; i < cnt; ++i) {
                    const uint32_t r = ps.sel_begin == ps.sel_end
                                           ? (ps.src_offset + i)
                                           : sel_all[ps.sel_begin + i];
                    const uint8_t nv = bc.IsNull(r) ? 1 : 0;
                    null_buf[out_off + i] = nv;
                    *seen_null |= nv;
                  }
                  return;
                }
                if (ps.sel_begin == ps.sel_end) {
                  std::memcpy(null_buf + out_off, sn + ps.src_offset, cnt);
                  for (uint32_t i = 0; i < cnt; ++i) {
                    *seen_null |= null_buf[out_off + i];
                  }
                  return;
                }
                const uint32_t* __restrict s = sel_all + ps.sel_begin;
                for (uint32_t i = 0; i < cnt; ++i) {
                  const uint8_t nv = sn[s[i]];
                  null_buf[out_off + i] = nv;
                  *seen_null |= nv;
                }
              };
          for (size_t k = 0; k < ncols; ++k) {
            const slot_t col_idx = projection != nullptr
                                       ? (*projection)[k]
                                       : static_cast<slot_t>(k);
            const Column& col_meta = columnar_schema.GetColumn(k);
            ColumnarColumn& dst = out_chunk.columns[k];
            const ValueType vt = col_meta.Type();
            const bool expect_unsigned = col_meta.IsUnsigned();
            bool all_same_int =
                !col_meta.IsInterval() &&
                (vt == ValueType::kInt64 || vt == ValueType::kDate);
            bool all_raw_int = all_same_int;
            bool all_same_double =
                !col_meta.IsInterval() && vt == ValueType::kDouble;
            bool any_blk_has_null = false;
            for (const PendingSelBlock& ps : pending_blocks) {
              const LSTableColumnBlock& bc = ps.blk->columns[col_idx];
              if (bc.has_null) {
                any_blk_has_null = true;
              }
              if (bc.type != vt || bc.is_unsigned != expect_unsigned) {
                all_same_int = false;
                all_raw_int = false;
                all_same_double = false;
                break;
              }
              if (all_raw_int && !bc.HasRawIntCells()) {
                all_raw_int = false;
              }
              if (all_same_double && bc.int_cells.empty()) {
                all_same_double = false;
              }
            }
            if (all_same_int) {
              dst.Init(vt, expect_unsigned, false, 0);
              dst.ints.resize(pending_rows);
              int64_t* __restrict di = dst.ints.data();
              size_t out_off = 0;
              uint8_t seen_null = 0;
              if (all_raw_int) {
                for (const PendingSelBlock& ps : pending_blocks) {
                  const LSTableColumnBlock& bc = ps.blk->columns[col_idx];
                  const int64_t* __restrict src = bc.int_cells.data();
                  const uint32_t cnt = ps.count;
                  if (ps.sel_begin == ps.sel_end) {
                    std::memcpy(di + out_off, src + ps.src_offset,
                                cnt * sizeof(int64_t));
                  } else {
                    const uint32_t* __restrict s = sel_all + ps.sel_begin;
                    for (uint32_t i = 0; i < cnt; ++i) {
                      di[out_off + i] = src[s[i]];
                    }
                  }
                  if (any_blk_has_null) {
                    gather_block_nulls(bc, ps, out_off, &seen_null);
                  }
                  out_off += cnt;
                }
              } else {
                for (const PendingSelBlock& ps : pending_blocks) {
                  const LSTableColumnBlock& bc = ps.blk->columns[col_idx];
                  const uint32_t cnt = ps.count;
                  if (ps.sel_begin == ps.sel_end) {
                    bc.MaterializeIntSlice(ps.src_offset, cnt, di + out_off);
                  } else if (bc.HasRawIntCells()) {
                    const int64_t* __restrict src = bc.int_cells.data();
                    const uint32_t* __restrict s = sel_all + ps.sel_begin;
                    for (uint32_t i = 0; i < cnt; ++i) {
                      di[out_off + i] = src[s[i]];
                    }
                  } else {
                    const uint32_t* __restrict s = sel_all + ps.sel_begin;
                    const auto base_u = static_cast<uint64_t>(bc.for_base);
                    int64_t* __restrict dst_p = di + out_off;
                    switch (bc.for_width) {
                      case 0:
                        for (uint32_t i = 0; i < cnt; ++i) {
                          dst_p[i] = bc.for_base;
                        }
                        break;
                      case 1: {
                        const uint8_t* __restrict fb = bc.for_bytes.data();
                        for (uint32_t i = 0; i < cnt; ++i) {
                          dst_p[i] = static_cast<int64_t>(base_u + fb[s[i]]);
                        }
                        break;
                      }
                      case 2: {
                        const uint8_t* __restrict fb = bc.for_bytes.data();
                        for (uint32_t i = 0; i < cnt; ++i) {
                          uint16_t v = 0;
                          std::memcpy(&v, fb + (static_cast<size_t>(s[i]) * 2),
                                      sizeof(v));
                          dst_p[i] = static_cast<int64_t>(base_u + v);
                        }
                        break;
                      }
                      case 4: {
                        const uint8_t* __restrict fb = bc.for_bytes.data();
                        for (uint32_t i = 0; i < cnt; ++i) {
                          uint32_t v = 0;
                          std::memcpy(&v, fb + (static_cast<size_t>(s[i]) * 4),
                                      sizeof(v));
                          dst_p[i] = static_cast<int64_t>(base_u + v);
                        }
                        break;
                      }
                      default:
                        std::memset(dst_p, 0, cnt * sizeof(int64_t));
                        break;
                    }
                  }
                  if (any_blk_has_null) {
                    gather_block_nulls(bc, ps, out_off, &seen_null);
                  }
                  out_off += cnt;
                }
              }
              if (seen_null != 0) {
                dst.has_null = true;
                dst.nulls.assign(null_buf, null_buf + pending_rows);
              }
              continue;
            }
            if (all_same_double) {
              dst.Init(ValueType::kDouble, false, false, 0);
              dst.doubles.resize(pending_rows);
              double* __restrict dd = dst.doubles.data();
              size_t out_off = 0;
              uint8_t seen_null = 0;
              for (const PendingSelBlock& ps : pending_blocks) {
                const LSTableColumnBlock& bc = ps.blk->columns[col_idx];
                const int64_t* __restrict src = bc.int_cells.data();
                const uint32_t cnt = ps.count;
                if (ps.sel_begin == ps.sel_end) {
                  std::memcpy(dd + out_off, src + ps.src_offset,
                              cnt * sizeof(double));
                } else {
                  const uint32_t* __restrict s = sel_all + ps.sel_begin;
                  for (uint32_t i = 0; i < cnt; ++i) {
                    dd[out_off + i] = std::bit_cast<double>(src[s[i]]);
                  }
                }
                if (any_blk_has_null) {
                  gather_block_nulls(bc, ps, out_off, &seen_null);
                }
                out_off += cnt;
              }
              if (seen_null != 0) {
                dst.has_null = true;
                dst.nulls.assign(null_buf, null_buf + pending_rows);
              }
              continue;
            }
            size_t out_off = 0;
            for (const PendingSelBlock& ps : pending_blocks) {
              const LSTableColumnBlock& bc = ps.blk->columns[col_idx];
              const uint32_t* slice_sel = ps.sel_begin == ps.sel_end
                                              ? nullptr
                                              : (sel_all + ps.sel_begin);
              AppendLSTableColumnSlice(bc, lstable_store, ps.src_offset,
                                       slice_sel, ps.count, &dst, out_off);
              out_off += ps.count;
            }
          }
          if (!pending_transient_keeps.empty()) {
            bool any_non_flat = false;
            bool any_uniform_str = false;
            size_t surviving_str_bytes = 0;
            for (ColumnarColumn& col : out_chunk.columns) {
              if (!pending_transient_keeps.empty() &&
                  col.borrowed_dict_u8 != nullptr) {
                col.MaterializeDictCodes(out_chunk.rows);
              }
              const bool is_owned_dict =
                  col.encoding == ColumnarColumn::Encoding::kDictionary &&
                  col.borrowed_dict_u8 == nullptr;
              const bool is_constant =
                  col.encoding == ColumnarColumn::Encoding::kConstant;
              if (col.encoding != ColumnarColumn::Encoding::kFlat &&
                  !is_owned_dict && !is_constant) {
                any_non_flat = true;
                break;
              }
              if (col.is_uniform && !col.strings.empty() &&
                  (col.type == ValueType::kVarChar ||
                   col.type == ValueType::kBytes)) {
                any_uniform_str = true;
                for (const std::string_view sv : col.strings) {
                  surviving_str_bytes += sv.size();
                }
              }
            }
            if (any_non_flat) {
              for (auto& tk : pending_transient_keeps) {
                out_chunk.AppendKeepaliveUnique(tk);
              }
            } else if (any_uniform_str && surviving_str_bytes > 0) {
              size_t transient_varchar_bytes = 0;
              for (const auto& tk : pending_transient_keeps) {
                if (tk == nullptr) {
                  continue;
                }
                for (const auto& dec : *tk) {
                  if (dec != nullptr) {
                    transient_varchar_bytes += dec->owned_varchar_bytes.size();
                  }
                }
              }
              if (transient_varchar_bytes > 0) {
                if (surviving_str_bytes * 4 < transient_varchar_bytes) {
                  // Copy sparse surviving strings into the chunk's compact
                  // arena so the 32K-row decoded TLCS blocks can be freed
                  // immediately instead of pinning gigabytes in kQuery.
                  ChunkStringArena* arena = out_chunk.EnsureArena();
                  for (ColumnarColumn& col : out_chunk.columns) {
                    if (col.is_uniform && !col.strings.empty() &&
                        (col.type == ValueType::kVarChar ||
                         col.type == ValueType::kBytes)) {
                      for (std::string_view& sv : col.strings) {
                        if (!sv.empty()) {
                          sv = arena->Store(sv);
                        }
                      }
                    }
                  }
                } else {
                  for (auto& tk : pending_transient_keeps) {
                    if (tk == nullptr) {
                      continue;
                    }
                    bool has_vc = false;
                    for (const auto& dec : *tk) {
                      if (dec != nullptr && !dec->owned_varchar_bytes.empty()) {
                        has_vc = true;
                        break;
                      }
                    }
                    if (has_vc) {
                      out_chunk.AppendKeepaliveUnique(tk);
                    }
                  }
                }
              }
            }
          }
          const Status append_st =
              worker_columnar[w].TryAppendChunkStatus(std::move(out_chunk));
          pending_blocks.clear();
          pending_sel.clear();
          pending_rows = 0;
          release_pending_scratches();
          if (!append_st.ok()) {
            record_worker_error(append_st);
            return false;
          }
          return true;
        };
        const auto flush_block_selection =
            [&](const LSTablePageBlock& blk,
                const LSTableColumnBlock* const* proj_cols, const uint32_t* sel,
                size_t count) -> bool {
          if (count == 0) {
            return true;
          }
          const auto resolve_blk_col =
              [&](size_t k) -> const LSTableColumnBlock& {
            return proj_cols != nullptr
                       ? *proj_cols[k]
                       : blk.columns[projection != nullptr
                                         ? (*projection)[k]
                                         : static_cast<slot_t>(k)];
          };
          if (!apply_pushed_proj) {
            size_t offset = 0;
            while (offset < count) {
              if (pending_rows == 0 && sel == nullptr &&
                  count - offset >= kColumnarChunkRows) {
                const size_t ncols = columnar_schema.ColumnCount();
                ColumnarChunk full_chunk;
                full_chunk.InitFromSchema(columnar_schema, 0);
                full_chunk.rows = kColumnarChunkRows;
                bool active_keep_has_varchar = false;
                if (active_transient_keep != nullptr) {
                  for (const auto& dec : *active_transient_keep) {
                    if (dec != nullptr && !dec->owned_varchar_bytes.empty()) {
                      active_keep_has_varchar = true;
                      break;
                    }
                  }
                }
                bool chunk_borrows_transient = false;
                for (size_t k = 0; k < ncols; ++k) {
                  AppendLSTableColumnSlice(resolve_blk_col(k), lstable_store,
                                           offset, nullptr, kColumnarChunkRows,
                                           &full_chunk.columns[k], 0);
                  ColumnarColumn& dst_col = full_chunk.columns[k];
                  if (active_transient_keep != nullptr &&
                      dst_col.borrowed_dict_u8 != nullptr) {
                    // Copy the compact 32 KiB dict codes so we do not pin the
                    // multi-MiB transient LSTableLazyDecodedBlock in kQuery.
                    dst_col.MaterializeDictCodes(kColumnarChunkRows);
                  }
                  if (active_transient_keep != nullptr) {
                    const bool is_owned_dict =
                        dst_col.encoding ==
                            ColumnarColumn::Encoding::kDictionary &&
                        dst_col.borrowed_dict_u8 == nullptr;
                    const bool is_constant =
                        dst_col.encoding == ColumnarColumn::Encoding::kConstant;
                    const bool is_flat =
                        dst_col.encoding == ColumnarColumn::Encoding::kFlat;
                    if ((!is_flat && !is_owned_dict && !is_constant) ||
                        (active_keep_has_varchar && !is_owned_dict &&
                         (dst_col.type == ValueType::kVarChar ||
                          dst_col.type == ValueType::kBytes))) {
                      chunk_borrows_transient = true;
                    }
                  }
                }
                if (chunk_borrows_transient &&
                    active_transient_keep != nullptr) {
                  full_chunk.AppendKeepaliveUnique(active_transient_keep);
                }
                if (const Status append_st =
                        worker_columnar[w].TryAppendChunkStatus(
                            std::move(full_chunk));
                    !append_st.ok()) {
                  record_worker_error(append_st);
                  return false;
                }
                offset += kColumnarChunkRows;
                continue;
              }
              const size_t space = kColumnarChunkRows - pending_rows;
              const size_t n = std::min(space, count - offset);
              if (active_transient_keep != nullptr) {
                pending_transient_keeps.push_back(active_transient_keep);
              }
              if (sel == nullptr) {
                pending_blocks.push_back(
                    PendingSelBlock{.blk = &blk,
                                    .src_offset = static_cast<uint32_t>(offset),
                                    .sel_begin = 0,
                                    .sel_end = 0,
                                    .count = static_cast<uint32_t>(n)});
              } else {
                const auto sb = static_cast<uint32_t>(pending_sel.size());
                pending_sel.insert(pending_sel.end(), sel + offset,
                                   sel + offset + n);
                const auto se = static_cast<uint32_t>(pending_sel.size());
                pending_blocks.push_back(
                    PendingSelBlock{.blk = &blk,
                                    .src_offset = 0,
                                    .sel_begin = sb,
                                    .sel_end = se,
                                    .count = static_cast<uint32_t>(n)});
              }
              pending_rows += n;
              offset += n;
              if (pending_rows == kColumnarChunkRows ||
                  pending_transient_keeps.size() >= 2) {
                flush_pending_batch();
              }
            }
            return true;
          }

          bool views_prepared = false;
          const auto prepare_blk_views = [&]() {
            if (views_prepared || !pushed_needs_bytecode_views) {
              return;
            }
            views_prepared = true;
            const size_t ncols = result_schema.ColumnCount();
            for (size_t k = 0; k < ncols; ++k) {
              if (pushed_needed_by_bytecode[k] == 0) {
                continue;
              }
              const LSTableColumnBlock& col = resolve_blk_col(k);
              BytecodeColumnView& v = scan_scratch.blk_views[k];
              v = BytecodeColumnView{};
              v.is_uniform = true;
              v.has_null = col.has_null;
              v.is_unsigned = col.is_unsigned;
              const uint8_t* nptr =
                  !col.nulls_view.empty()
                      ? col.nulls_view.data()
                      : (col.nulls.empty() ? nullptr : col.nulls.data());
              v.nulls = nptr;
              if (col.type == ValueType::kNull ||
                  (col.type == ValueType::kDouble && col.int_cells.empty() &&
                   col.has_null)) {
                v.type = ValueType::kNull;
                v.has_null = true;
                if (v.nulls == nullptr) {
                  if (scan_scratch.all_null_buf.size() < blk.row_count) {
                    scan_scratch.all_null_buf.assign(blk.row_count, 1);
                  }
                  v.nulls = scan_scratch.all_null_buf.data();
                }
                continue;
              }
              if (col.type == ValueType::kInt64 ||
                  col.type == ValueType::kDate) {
                v.type = col.type;
                if (col.HasRawIntCells() &&
                    col.int_cells.size() >= blk.row_count) {
                  v.ints = col.int_cells.data();
                } else {
                  auto& vec = scan_scratch.int_cols[k];
                  vec.resize(blk.row_count);
                  col.MaterializeIntSlice(0, blk.row_count, vec.data());
                  v.ints = vec.data();
                }
                continue;
              }
              if (col.type == ValueType::kDouble) {
                v.type = ValueType::kDouble;
                if (col.int_cells.size() >= blk.row_count) {
                  v.raw_double_bits = col.int_cells.data();
                } else {
                  v.is_uniform = false;
                }
                continue;
              }
              if (col.type == ValueType::kVarChar) {
                v.type = ValueType::kVarChar;
                auto& svec = scan_scratch.str_cols[k];
                if (svec.size() < blk.row_count) {
                  svec.resize(blk.row_count);
                }
                if (sel == nullptr) {
                  for (uint32_t r = 0; r < blk.row_count; ++r) {
                    if (!col.has_null || !col.IsNull(r)) {
                      svec[r] = col.VarcharAt(r);
                    }
                  }
                } else {
                  for (size_t i = 0; i < count; ++i) {
                    const uint32_t r = sel[i];
                    if (!col.has_null || !col.IsNull(r)) {
                      svec[r] = col.VarcharAt(r);
                    }
                  }
                }
                v.strings = svec.data();
                continue;
              }
              v.is_uniform = false;
            }
          };

          bool active_keep_has_varchar = false;
          if (active_transient_keep != nullptr) {
            for (const auto& dec : *active_transient_keep) {
              if (dec != nullptr && !dec->owned_varchar_bytes.empty()) {
                active_keep_has_varchar = true;
                break;
              }
            }
          }
          size_t offset = 0;
          while (offset < count) {
            if (!cur_chunk_init) {
              cur_chunk.InitFromSchema(columnar_schema, 0);
              cur_chunk.keepalives.push_back(lstable_store);
              cur_chunk_init = true;
            }
            bool chunk_borrows_transient = false;
            const size_t space = kColumnarChunkRows - cur_chunk.rows;
            const size_t n = std::min(space, count - offset);
            const size_t prev_rows = cur_chunk.rows;
            const uint32_t* slice_sel =
                sel != nullptr ? (sel + offset) : nullptr;
            std::span<const BytecodeColumnView> views_span;
            bool slice_views_ready = false;
            const auto ensure_bytecode_views = [&]() {
              if (slice_views_ready || !pushed_needs_bytecode_views) {
                return;
              }
              slice_views_ready = true;
              prepare_blk_views();
              if (slice_sel == nullptr && offset > 0) {
                scan_scratch.slice_views = scan_scratch.blk_views;
                for (size_t ci = 0; ci < scan_scratch.slice_views.size();
                     ++ci) {
                  if (pushed_needed_by_bytecode[ci] == 0) {
                    continue;
                  }
                  BytecodeColumnView& sv = scan_scratch.slice_views[ci];
                  if (sv.nulls != nullptr) {
                    sv.nulls += offset;
                  }
                  if (sv.ints != nullptr) {
                    sv.ints += offset;
                  }
                  if (sv.doubles != nullptr) {
                    sv.doubles += offset;
                  }
                  if (sv.raw_double_bits != nullptr) {
                    sv.raw_double_bits += offset;
                  }
                  if (sv.strings != nullptr) {
                    sv.strings += offset;
                  }
                }
                views_span = scan_scratch.slice_views;
              } else {
                views_span = scan_scratch.blk_views;
              }
            };
            for (size_t k = 0; k < pushed_plan->items.size(); ++k) {
              const auto& item = pushed_plan->items[k];
              ColumnarColumn& dst_col = cur_chunk.columns[k];
              switch (item.kind) {
                case CompiledColumnarProjection::Kind::kPassThrough:
                  AppendLSTableColumnSlice(resolve_blk_col(item.src_col),
                                           lstable_store,
                                           slice_sel == nullptr ? offset : 0,
                                           slice_sel, n, &dst_col, prev_rows);
                  break;
                case CompiledColumnarProjection::Kind::kConstant: {
                  ChunkStringArena* arena =
                      (!item.constant.IsNull() &&
                       item.constant.type == ValueType::kVarChar)
                          ? cur_chunk.EnsureArena()
                          : nullptr;
                  dst_col.AppendConstant(item.constant, n, arena, prev_rows);
                  break;
                }
                case CompiledColumnarProjection::Kind::kSubstring:
                  AppendLSTableSubstringSlice(
                      resolve_blk_col(item.src_col), lstable_store,
                      slice_sel == nullptr ? offset : 0, slice_sel, n,
                      item.substr_start, item.substr_length,
                      item.substr_has_length, &dst_col, prev_rows);
                  break;
                case CompiledColumnarProjection::Kind::kBytecode: {
                  if (slice_sel == nullptr && n > 0 && dst_col.IsFlat() &&
                      dst_col.is_uniform && !dst_col.is_unsigned &&
                      dst_col.type == ValueType::kInt64 &&
                      item.bytecode->ResultType() == ValueType::kInt64) {
                    const size_t ncols = result_schema.ColumnCount();
                    std::vector<JitColumnEncodingSpec> jit_specs(ncols);
                    std::vector<JitColumnInput> jit_inputs(ncols);
                    bool jit_cols_ok = true;
                    for (const BytecodeInstruction& inst :
                         item.bytecode->Instructions()) {
                      if (inst.opcode == BytecodeOp::kLoadColumn) {
                        if (inst.operand >= ncols ||
                            !TryBuildCompressedJitFromLSTableBlock(
                                resolve_blk_col(inst.operand), offset, n,
                                &jit_specs[inst.operand],
                                &jit_inputs[inst.operand])) {
                          jit_cols_ok = false;
                          break;
                        }
                      }
                    }
                    if (jit_cols_ok) {
                      auto jit_prog = JitBranchlessProgram::Compile(
                          *item.bytecode, result_schema, jit_specs);
                      if (jit_prog.has_value()) {
                        const auto& ref_cols = jit_prog->ReferencedColumns();
                        std::vector<JitColumnInput> ref_inputs(ref_cols.size());
                        for (size_t u = 0; u < ref_cols.size(); ++u) {
                          ref_inputs[u] = jit_inputs[ref_cols[u]];
                        }
                        dst_col.ints.resize(prev_rows + n);
                        std::vector<uint8_t> jit_out_nulls(n, 0);
                        bool any_null = false;
                        if (jit_prog->Evaluate(
                                ref_inputs, n, dst_col.ints.data() + prev_rows,
                                jit_out_nulls.data(), &any_null)) {
                          if (any_null || dst_col.has_null) {
                            if (!dst_col.has_null) {
                              dst_col.nulls.assign(prev_rows, 0);
                              dst_col.has_null = true;
                            } else if (dst_col.nulls.size() < prev_rows) {
                              dst_col.nulls.resize(prev_rows, 0);
                            }
                            dst_col.nulls.resize(prev_rows + n);
                            std::memcpy(dst_col.nulls.data() + prev_rows,
                                        jit_out_nulls.data(), n);
                          }
                          break;
                        }
                        dst_col.ints.resize(prev_rows);
                      }
                    }
                  }
                  ensure_bytecode_views();
                  BytecodeColumnSink sink = dst_col.AsBytecodeSink(prev_rows);
                  Status eval_err{Status::kSuccess};
                  const auto st = item.bytecode->TryEvaluateColumnarBatch(
                      views_span, slice_sel, n, &sink, &eval_err);
                  if (st == BytecodeProgram::FastEval::kDone) {
                    dst_col.SyncFromBytecodeSink(
                        sink,
                        sink.may_borrow_constant_strings
                            ? cur_chunk.EnsureArena()
                            : nullptr,
                        n);
                  } else if (st == BytecodeProgram::FastEval::kError) {
                    record_worker_error(std::move(eval_err));
                    return false;
                  } else {
                    const size_t in_cols = result_schema.ColumnCount();
                    scan_scratch.fallback_row.values_.resize(in_cols);
                    for (size_t i = 0; i < n; ++i) {
                      const uint32_t r =
                          slice_sel != nullptr
                              ? slice_sel[i]
                              : static_cast<uint32_t>(offset + i);
                      for (size_t c = 0; c < in_cols; ++c) {
                        if (pushed_needed_by_bytecode[c] != 0) {
                          scan_scratch.fallback_row.values_[c] =
                              ReadLSTableCellValue(resolve_blk_col(c), r);
                        }
                      }
                      StatusOr<Value> val_or = item.bytecode->TryEvaluateRow(
                          scan_scratch.fallback_row);
                      if (!val_or.HasValue()) {
                        record_worker_error(val_or.GetStatus());
                        return false;
                      }
                      const Value& evaluated = val_or.Value();
                      ChunkStringArena* arena =
                          (!evaluated.IsNull() &&
                           evaluated.type == ValueType::kVarChar)
                              ? cur_chunk.EnsureArena()
                              : nullptr;
                      dst_col.AppendValue(evaluated, arena, prev_rows + i);
                    }
                  }
                  break;
                }
                case CompiledColumnarProjection::Kind::kNullCoalesce: {
                  const auto& first = resolve_blk_col(item.src_col);
                  const auto& alternate = resolve_blk_col(item.alt_col);
                  for (size_t i = 0; i < n; ++i) {
                    const uint32_t r = slice_sel != nullptr
                                           ? slice_sel[i]
                                           : static_cast<uint32_t>(offset + i);
                    Value value = ReadLSTableCellValue(first, r);
                    if (value.IsNull()) {
                      value = ReadLSTableCellValue(alternate, r);
                    }
                    ChunkStringArena* arena =
                        !value.IsNull() && value.type == ValueType::kVarChar
                            ? cur_chunk.EnsureArena()
                            : nullptr;
                    dst_col.AppendValue(value, arena, prev_rows + i);
                  }
                  break;
                }
                case CompiledColumnarProjection::Kind::kSubCoalesceConst: {
                  const auto& first = resolve_blk_col(item.src_col);
                  const auto& alternate = resolve_blk_col(item.alt_col);
                  for (size_t i = 0; i < n; ++i) {
                    const uint32_t r = slice_sel != nullptr
                                           ? slice_sel[i]
                                           : static_cast<uint32_t>(offset + i);
                    const Value a = ReadLSTableCellValue(first, r);
                    if (a.IsNull()) {
                      dst_col.AppendValue(Value(), nullptr, prev_rows + i);
                      continue;
                    }
                    const Value b = ReadLSTableCellValue(alternate, r);
                    const Value& rhs = b.IsNull() ? item.constant : b;
                    if (a.type == ValueType::kInt64) {
                      int64_t diff = 0;
                      if (__builtin_sub_overflow(a.value.int_value,
                                                 rhs.value.int_value, &diff)) {
                        record_worker_error(
                            StatusError(StatusCode::kIsInfinity,
                                        "integer overflow in subtraction"));
                        return false;
                      }
                      dst_col.AppendValue(Value(diff), nullptr, prev_rows + i);
                    } else {
                      dst_col.AppendValue(
                          Value(a.value.double_value - rhs.value.double_value),
                          nullptr, prev_rows + i);
                    }
                  }
                  break;
                }
                case CompiledColumnarProjection::Kind::kFallback:
                  record_worker_error(
                      StatusError(StatusCode::kRuntimeError,
                                  "unexpected fallback item in scan"));
                  return false;
              }
              if (active_transient_keep != nullptr) {
                if (dst_col.borrowed_dict_u8 != nullptr) {
                  dst_col.MaterializeDictCodes(prev_rows + n);
                }
                const bool is_owned_dict =
                    dst_col.encoding == ColumnarColumn::Encoding::kDictionary &&
                    dst_col.borrowed_dict_u8 == nullptr;
                const bool is_constant =
                    dst_col.encoding == ColumnarColumn::Encoding::kConstant;
                const bool is_flat =
                    dst_col.encoding == ColumnarColumn::Encoding::kFlat;
                if ((!is_flat && !is_owned_dict && !is_constant) ||
                    (active_keep_has_varchar && !is_owned_dict &&
                     (dst_col.type == ValueType::kVarChar ||
                      dst_col.type == ValueType::kBytes))) {
                  chunk_borrows_transient = true;
                }
              }
            }
            if (chunk_borrows_transient && active_transient_keep != nullptr) {
              cur_chunk.AppendKeepaliveUnique(active_transient_keep);
            }
            cur_chunk.rows += n;
            offset += n;
            if (cur_chunk.rows == kColumnarChunkRows) {
              if (const Status append_st =
                      worker_columnar[w].TryAppendChunkStatus(
                          std::move(cur_chunk));
                  !append_st.ok()) {
                record_worker_error(append_st);
                cur_chunk = ColumnarChunk{};
                cur_chunk_init = false;
                return false;
              }
              cur_chunk = ColumnarChunk{};
              cur_chunk_init = false;
            }
          }
          return true;
        };
        {
          std::vector<const DisjBranchFilter*> active_disj_branches;
          active_disj_branches.reserve(lstable_disj_branches.size());
          uint64_t next_block_row = 0;
          if (runtime_key_runs) {
            for (size_t bi = 0; bi < blk_begin; ++bi) {
              next_block_row += lstable_store->blocks[bi].row_count;
            }
          }
          for (size_t bi = blk_begin; bi < blk_end; ++bi) {
            const uint64_t block_row = next_block_row;
            next_block_row += lstable_store->blocks[bi].row_count;
            if (abort_columnar_scan.load(std::memory_order_relaxed)) {
              break;
            }
            const LSTablePageBlock* blk = &lstable_store->blocks[bi];
            if (blk->row_count == 0) {
              continue;
            }
            if (!blk->MatchesZoneMaps(peek_ptr, active_lstable_rf,
                                      lstable_key_column)) {
              continue;
            }
            bool zone_rejected = false;
            bool dict_all_pass = lstable_wide_filters.empty();
            for (const LSTableDictColFilter& df : lstable_dict_filters) {
              const LSTableColumnBlock& dcol = blk->columns[df.column];
              const bool has_dict_codes =
                  !dcol.dict_codes.empty() ||
                  (lstable_store->is_block_lazy && dcol.dict != nullptr);
              const bool non_null_any =
                  has_dict_codes &&
                  (((dcol.dict_mask[0] & df.pass_mask[0]) |
                    (dcol.dict_mask[1] & df.pass_mask[1]) |
                    (dcol.dict_mask[2] & df.pass_mask[2]) |
                    (dcol.dict_mask[3] & df.pass_mask[3])) != 0);
              if (!non_null_any && !(dcol.has_null && df.allow_null)) {
                zone_rejected = true;
                break;
              }
              if ((dcol.has_null && !df.allow_null) || !has_dict_codes ||
                  ((dcol.dict_mask[0] & ~df.pass_mask[0]) |
                   (dcol.dict_mask[1] & ~df.pass_mask[1]) |
                   (dcol.dict_mask[2] & ~df.pass_mask[2]) |
                   (dcol.dict_mask[3] & ~df.pass_mask[3])) != 0) {
                dict_all_pass = false;
              }
            }
            if (!zone_rejected && !lstable_disj_branches.empty()) {
              active_disj_branches.clear();
              bool disj_all_pass = false;
              for (const DisjBranchFilter& db : lstable_disj_branches) {
                bool possible = true;
                bool br_all_pass = db.wide_cols.empty();
                for (const LSTableDictColFilter& df : db.narrow_cols) {
                  const LSTableColumnBlock& dcol = blk->columns[df.column];
                  const bool has_dict_codes =
                      !dcol.dict_codes.empty() ||
                      (lstable_store->is_block_lazy && dcol.dict != nullptr);
                  const bool non_null_any =
                      has_dict_codes &&
                      (((dcol.dict_mask[0] & df.pass_mask[0]) |
                        (dcol.dict_mask[1] & df.pass_mask[1]) |
                        (dcol.dict_mask[2] & df.pass_mask[2]) |
                        (dcol.dict_mask[3] & df.pass_mask[3])) != 0);
                  if (!non_null_any && !(dcol.has_null && df.allow_null)) {
                    possible = false;
                    break;
                  }
                  if ((dcol.has_null && !df.allow_null) || !has_dict_codes ||
                      ((dcol.dict_mask[0] & ~df.pass_mask[0]) |
                       (dcol.dict_mask[1] & ~df.pass_mask[1]) |
                       (dcol.dict_mask[2] & ~df.pass_mask[2]) |
                       (dcol.dict_mask[3] & ~df.pass_mask[3])) != 0) {
                    br_all_pass = false;
                  }
                }
                if (!possible) {
                  continue;
                }
                if (br_all_pass) {
                  disj_all_pass = true;
                  active_disj_branches.clear();
                  break;
                }
                active_disj_branches.push_back(&db);
              }
              if (!disj_all_pass) {
                dict_all_pass = false;
                if (active_disj_branches.empty()) {
                  zone_rejected = true;
                }
              }
            }
            if (zone_rejected) {
              continue;
            }
            bool peek_all_pass = true;
            if (peek_ptr != nullptr) {
              for (const IntegerPeekCompare& pred : *peek_ptr) {
                const LSTableColumnBlock& pcol = blk->columns[pred.column];
                if (pcol.has_null || !pcol.has_min_max) {
                  peek_all_pass = false;
                  break;
                }
                bool all_ok = false;
                switch (pred.op) {
                  case BinaryOperation::kEquals:
                    all_ok = (pcol.min_int == pred.constant &&
                              pcol.max_int == pred.constant);
                    break;
                  case BinaryOperation::kNotEquals:
                    all_ok = (pred.constant < pcol.min_int ||
                              pred.constant > pcol.max_int);
                    break;
                  case BinaryOperation::kLessThan:
                    all_ok = (pcol.max_int < pred.constant);
                    break;
                  case BinaryOperation::kLessThanEquals:
                    all_ok = (pcol.max_int <= pred.constant);
                    break;
                  case BinaryOperation::kGreaterThan:
                    all_ok = (pcol.min_int > pred.constant);
                    break;
                  case BinaryOperation::kGreaterThanEquals:
                    all_ok = (pcol.min_int >= pred.constant);
                    break;
                  default:
                    break;
                }
                if (!all_ok) {
                  peek_all_pass = false;
                  break;
                }
              }
            }
            for (const LSTableDoubleZonePredicate& dz : lstable_double_zones) {
              const LSTableColumnBlock& dcol = blk->columns[dz.column];
              if (dcol.has_nan || std::isnan(dz.constant)) {
                continue;
              }
              if (!dcol.has_double_min_max) {
                zone_rejected = true;
                break;
              }
              switch (dz.op) {
                case BinaryOperation::kEquals:
                  if (dz.constant < dcol.min_double ||
                      dz.constant > dcol.max_double) {
                    zone_rejected = true;
                  }
                  break;
                case BinaryOperation::kNotEquals:
                  if (dcol.min_double == dz.constant &&
                      dcol.max_double == dz.constant) {
                    zone_rejected = true;
                  }
                  break;
                case BinaryOperation::kLessThan:
                  if (dcol.min_double >= dz.constant) {
                    zone_rejected = true;
                  }
                  break;
                case BinaryOperation::kLessThanEquals:
                  if (dcol.min_double > dz.constant) {
                    zone_rejected = true;
                  }
                  break;
                case BinaryOperation::kGreaterThan:
                  if (dcol.max_double <= dz.constant) {
                    zone_rejected = true;
                  }
                  break;
                case BinaryOperation::kGreaterThanEquals:
                  if (dcol.max_double < dz.constant) {
                    zone_rejected = true;
                  }
                  break;
                default:
                  break;
              }
              if (zone_rejected) {
                break;
              }
            }
            if (zone_rejected) {
              continue;
            }
            bool col_cmp_all_pass = true;
            for (const LSTableIntColCompare& cc : lstable_col_compares) {
              const LSTableColumnBlock& lcol = blk->columns[cc.left_col];
              const LSTableColumnBlock& rcol = blk->columns[cc.right_col];
              if (!lcol.has_min_max || !rcol.has_min_max) {
                zone_rejected = true;
                break;
              }
              bool all_ok = false;
              switch (cc.op) {
                case BinaryOperation::kEquals:
                  if (lcol.max_int < rcol.min_int ||
                      lcol.min_int > rcol.max_int) {
                    zone_rejected = true;
                  }
                  all_ok = (lcol.min_int == lcol.max_int &&
                            rcol.min_int == rcol.max_int &&
                            lcol.min_int == rcol.min_int);
                  break;
                case BinaryOperation::kNotEquals:
                  if (lcol.min_int == lcol.max_int &&
                      rcol.min_int == rcol.max_int &&
                      lcol.min_int == rcol.min_int) {
                    zone_rejected = true;
                  }
                  all_ok = (lcol.max_int < rcol.min_int ||
                            lcol.min_int > rcol.max_int);
                  break;
                case BinaryOperation::kLessThan:
                  if (lcol.min_int >= rcol.max_int) {
                    zone_rejected = true;
                  }
                  all_ok = (lcol.max_int < rcol.min_int);
                  break;
                case BinaryOperation::kLessThanEquals:
                  if (lcol.min_int > rcol.max_int) {
                    zone_rejected = true;
                  }
                  all_ok = (lcol.max_int <= rcol.min_int);
                  break;
                case BinaryOperation::kGreaterThan:
                  if (lcol.max_int <= rcol.min_int) {
                    zone_rejected = true;
                  }
                  all_ok = (lcol.min_int > rcol.max_int);
                  break;
                case BinaryOperation::kGreaterThanEquals:
                  if (lcol.max_int < rcol.min_int) {
                    zone_rejected = true;
                  }
                  all_ok = (lcol.min_int >= rcol.max_int);
                  break;
                default:
                  break;
              }
              if (zone_rejected) {
                break;
              }
              if (!all_ok || lcol.has_null || rcol.has_null) {
                col_cmp_all_pass = false;
              }
            }
            if (zone_rejected) {
              continue;
            }
            if (can_predecide_lstable) {
              for (const PrebuiltMembershipPredicate& pred :
                   scan_filter->prebuilt_membership) {
                if (pred.runtime_filter != nullptr) {
                  if (!pred.negated) {
                    const slot_t full_col = to_full_col(pred.column);
                    if (full_col < blk->columns.size()) {
                      const LSTableColumnBlock& mcol = blk->columns[full_col];
                      if (mcol.type == pred.domain_type &&
                          (mcol.type == ValueType::kInt64 ||
                           mcol.type == ValueType::kDate)) {
                        if (!mcol.has_min_max ||
                            pred.runtime_filter->RejectRange(mcol.min_int,
                                                             mcol.max_int)) {
                          zone_rejected = true;
                          break;
                        }
                      }
                    }
                  }
                  continue;
                }
                // Packed pair bounds are in the combined key domain.
                if (pred.negated || pred.packed_pair_col2.has_value() ||
                    pred.values == nullptr || pred.values->Empty()) {
                  continue;
                }
                const slot_t full_col = to_full_col(pred.column);
                if (full_col >= blk->columns.size()) {
                  continue;
                }
                const LSTableColumnBlock& mcol = blk->columns[full_col];
                if (mcol.type == pred.domain_type &&
                    (mcol.type == ValueType::kInt64 ||
                     mcol.type == ValueType::kDate)) {
                  if (!mcol.has_min_max || !pred.values->ContainsAnyInRange(
                                               mcol.min_int, mcol.max_int)) {
                    zone_rejected = true;
                    break;
                  }
                }
              }
              if (zone_rejected) {
                continue;
              }
            }
            bool null_rejected = false;
            for (const NullPeekCompare& test : null_tests) {
              if (test.expect_null && !blk->columns[test.column].has_null) {
                null_rejected = true;
                break;
              }
            }
            if (null_rejected) {
              continue;
            }
            if (lstable_store->is_block_lazy) {
              if (active_scratch != nullptr) {
                if (!pending_blocks.empty() &&
                    pending_blocks.back().blk == &active_scratch->block) {
                  pending_scratches.push_back(std::move(active_scratch));
                } else {
                  active_scratch->transient.clear();
                  free_scratches.push_back(std::move(active_scratch));
                }
              }
              if (!free_scratches.empty()) {
                active_scratch = std::move(free_scratches.back());
                free_scratches.pop_back();
              } else {
                active_scratch =
                    std::make_unique<LSTableStore::LazyBlockScratch>();
              }
              active_transient_keep.reset();
              const LSTablePageBlock* mat_blk =
                  lstable_store->MaterializeBlockView(bi, active_scratch.get());
              if (mat_blk == nullptr) {
                abort_columnar_scan.store(true, std::memory_order_relaxed);
                if (active_scratch->memory_limited) {
                  break;
                }
                const auto& gbudget = ProcessMemoryBudget::Global();
                const std::string detail =
                    " (total=" + std::to_string(gbudget.TotalUsed()) + "/" +
                    std::to_string(gbudget.Limit()) +
                    " query=" + std::to_string(gbudget.QueryUsed()) +
                    " col=" + std::to_string(gbudget.ColumnarUsed()) +
                    " bi=" + std::to_string(bi) +
                    " cols=" + std::to_string(columnar_schema.ColumnCount()) +
                    ")";
                const Status mat_err = StatusError(
                    StatusCode::kIOError,
                    "lazy columnar block materialization failed" + detail);
                std::scoped_lock lock(error_mu);
                if (error != nullptr && *error == Status::kSuccess) {
                  *error = mat_err;
                } else if (error == nullptr && error_ex == Status::kSuccess) {
                  error_ex = mat_err;
                }
                break;
              }
              if (use_columnar_sink && !active_scratch->transient.empty())
                  [[unlikely]] {
                auto keep = std::make_shared<
                    std::vector<std::unique_ptr<LSTableLazyDecodedBlock>>>(
                    std::move(active_scratch->transient));
                active_scratch->transient.clear();
                active_transient_keep = std::move(keep);
              }
              blk = mat_blk;
            }
            const size_t col_count = projection != nullptr
                                         ? projection->size()
                                         : blk->columns.size();
            constexpr size_t kMaxFastProjCols = 16;
            std::array<const LSTableColumnBlock*, kMaxFastProjCols>
                proj_cols_buf{};
            std::array<const int64_t*, kMaxFastProjCols> proj_int_ptrs_buf{};
            std::array<ValueType, kMaxFastProjCols> proj_types_buf{};
            const LSTableColumnBlock* const* proj_cols_ptr = nullptr;
            const int64_t* const* proj_int_ptrs = nullptr;
            const ValueType* proj_types_ptr = nullptr;
            bool blk_fast_scalar = false;
            if (col_count <= kMaxFastProjCols) {
              blk_fast_scalar = true;
              for (size_t k = 0; k < col_count; ++k) {
                const slot_t col_idx = projection != nullptr
                                           ? (*projection)[k]
                                           : static_cast<slot_t>(k);
                const LSTableColumnBlock* cblk = &blk->columns[col_idx];
                proj_cols_buf[k] = cblk;
                proj_types_buf[k] = cblk->type;
                if (cblk->has_null || cblk->is_unsigned ||
                    !cblk->HasRawIntCells() ||
                    (cblk->type != ValueType::kInt64 &&
                     cblk->type != ValueType::kDate &&
                     cblk->type != ValueType::kDouble)) {
                  blk_fast_scalar = false;
                } else {
                  proj_int_ptrs_buf[k] = cblk->int_cells.data();
                }
              }
              proj_cols_ptr = proj_cols_buf.data();
              if (blk_fast_scalar) {
                proj_int_ptrs = proj_int_ptrs_buf.data();
                proj_types_ptr = proj_types_buf.data();
              }
            }
            if (worker_uniform_ok[w] != 0) {
              if (col_count != result_schema.ColumnCount()) {
                worker_uniform_ok[w] = 0;
              } else {
                for (size_t k = 0; k < col_count; ++k) {
                  const slot_t col_idx = projection != nullptr
                                             ? (*projection)[k]
                                             : static_cast<slot_t>(k);
                  const LSTableColumnBlock& cblk = blk->columns[col_idx];
                  if (cblk.type != ValueType::kNull &&
                      cblk.type != result_schema.GetColumn(k).Type()) {
                    worker_uniform_ok[w] = 0;
                    break;
                  }
                }
              }
            }
            const LSTableColumnBlock* const rf_col =
                (active_lstable_rf != nullptr && lstable_key_column.has_value())
                    ? &blk->columns[*lstable_key_column]
                    : nullptr;
            const bool rf_has_dense =
                rf_col != nullptr && active_lstable_rf->has_dense_bits();
            const uint64_t* const rf_dense_bits =
                rf_has_dense ? active_lstable_rf->dense_bits_data() : nullptr;
            const size_t rf_dense_words =
                rf_has_dense ? active_lstable_rf->dense_bits_word_count() : 0;
            const int64_t rf_lo = rf_has_dense ? active_lstable_rf->Lo() : 0;
            const int64_t rf_hi = rf_has_dense ? active_lstable_rf->Hi() : 0;
            const bool rf_col_has_null = rf_col != nullptr && rf_col->has_null;
            const bool rf_col_monotonic =
                rf_has_dense && !rf_col_has_null &&
                *lstable_key_column <
                    lstable_store->column_is_monotonic.size() &&
                lstable_store->column_is_monotonic[*lstable_key_column] != 0;
            struct BlockExtraRf {
              const LSTableColumnBlock* col{nullptr};
              const uint64_t* dense_bits{nullptr};
              int64_t lo{0};
              int64_t hi{0};
              bool has_null{false};
              bool negated{false};
              bool allow_null{false};
              const RuntimeFilterGroup* group{nullptr};
            };
            constexpr size_t kMaxFastExtraRfs = 4;
            std::array<BlockExtraRf, kMaxFastExtraRfs> block_extra_rfs{};
            const size_t fast_extra_rf_count =
                std::min(lstable_extra_rfs.size(), kMaxFastExtraRfs);
            for (size_t ei = 0; ei < fast_extra_rf_count; ++ei) {
              const LSTableExtraRf& erf = lstable_extra_rfs[ei];
              const LSTableColumnBlock* ecol = &blk->columns[erf.column];
              const bool has_dense = erf.group->has_dense_bits();
              block_extra_rfs[ei] = BlockExtraRf{
                  .col = ecol,
                  .dense_bits =
                      has_dense ? erf.group->dense_bits_data() : nullptr,
                  .lo = has_dense ? erf.group->Lo() : 0,
                  .hi = has_dense ? erf.group->Hi() : 0,
                  .has_null = ecol->has_null,
                  .negated = erf.negated,
                  .allow_null = erf.allow_null,
                  .group = erf.group,
              };
            }
            const bool block_all_pass =
                tuple_filter == nullptr && rf_col == nullptr &&
                fast_extra_rf_count == 0 && dict_all_pass && peek_all_pass &&
                col_cmp_all_pass;
            if (fast_in_memory_append && block_all_pass && null_tests.empty()) {
              // Pattern C: Dense All-Pass Streaming (s_block = 100%).
              const uint32_t nrows = blk->row_count;
              if (use_columnar_sink) {
                if (!flush_block_selection(*blk, proj_cols_ptr, nullptr,
                                           nrows)) {
                  break;
                }
              } else {
                for (uint32_t r = 0; r < nrows; ++r) {
                  Row& out_row = local.rows.emplace_back();
                  materialize_lstable_row(*blk, proj_cols_ptr, proj_int_ptrs,
                                          proj_types_ptr, blk_fast_scalar,
                                          col_count, r, &out_row);
                }
              }
              shard_counts[w].seen += nrows;
              shard_counts[w].out += nrows;
              continue;
            }
            bool all_extra_rfs_dense_raw =
                (lstable_extra_rfs.size() <= kMaxFastExtraRfs);
            if (all_extra_rfs_dense_raw) {
              for (size_t ei = 0; ei < fast_extra_rf_count; ++ei) {
                const BlockExtraRf& erf = block_extra_rfs[ei];
                if (erf.dense_bits == nullptr || !erf.col->HasRawIntCells() ||
                    erf.hi < erf.lo) {
                  all_extra_rfs_dense_raw = false;
                  break;
                }
              }
            }
            if (tuple_filter == nullptr && fast_in_memory_append &&
                null_tests.empty() && rf_col != nullptr && rf_has_dense &&
                rf_col->HasRawIntCells() && !rf_col_monotonic &&
                all_extra_rfs_dense_raw && dict_all_pass && peek_all_pass &&
                col_cmp_all_pass &&
                (use_columnar_sink || fast_extra_rf_count == 0)) {
              const uint32_t nrows = blk->row_count;
              const int64_t* const rf_cells = rf_col->int_cells.data();
              const auto span_u =
                  static_cast<uint64_t>(rf_hi) - static_cast<uint64_t>(rf_lo);
              const auto lo_u = static_cast<uint64_t>(rf_lo);
              uint32_t matched_in_blk = 0;
              if (use_columnar_sink) {
                sel_buf.resize(nrows);
                uint32_t* out_sel = sel_buf.data();
                size_t out_n = 0;
                const auto* keys = active_lstable_rf->ExactKeys();
                if (keys != nullptr && !keys->empty() && keys->size() <= 4) {
                  out_n = SelectTinyRuntimeKeys(*rf_col, nrows, *keys,
                                                *active_lstable_rf, out_sel);
                } else {
                  out_n = SelectDenseRuntimeKeys(
                      *rf_col, nrows, *active_lstable_rf,
                      DenseRfBitsAllSet(*active_lstable_rf), out_sel);
                }
                for (size_t ei = 0; ei < fast_extra_rf_count && out_n > 0;
                     ++ei) {
                  const BlockExtraRf& erf = block_extra_rfs[ei];
                  const int64_t* __restrict__ ecells =
                      erf.col->int_cells.data();
                  const uint64_t* __restrict__ ebits = erf.dense_bits;
                  const auto elo_u = static_cast<uint64_t>(erf.lo);
                  const uint64_t espan_u =
                      static_cast<uint64_t>(erf.hi) - elo_u;
                  size_t refined = 0;
                  if (!erf.has_null) {
                    const uint64_t flip = erf.negated ? 1ULL : 0ULL;
                    for (size_t i = 0; i < out_n; ++i) {
                      const uint32_t r = out_sel[i];
                      const uint64_t off =
                          static_cast<uint64_t>(ecells[r]) - elo_u;
                      const bool in_range = (off <= espan_u);
                      const uint64_t safe_off = in_range ? off : 0;
                      const uint64_t hit =
                          static_cast<uint64_t>(in_range) &
                          ((ebits[safe_off >> 6] >> (safe_off & 63)) & 1ULL);
                      out_sel[refined] = r;
                      refined += static_cast<size_t>(hit ^ flip);
                    }
                  } else if (!erf.negated) {
                    for (size_t i = 0; i < out_n; ++i) {
                      const uint32_t r = out_sel[i];
                      const uint64_t off =
                          static_cast<uint64_t>(ecells[r]) - elo_u;
                      if (off <= espan_u &&
                          ((ebits[off >> 6] >> (off & 63)) & 1ULL) != 0 &&
                          !erf.col->IsNull(r)) {
                        out_sel[refined++] = r;
                      }
                    }
                  } else {
                    for (size_t i = 0; i < out_n; ++i) {
                      const uint32_t r = out_sel[i];
                      if (erf.col->IsNull(r)) {
                        if (erf.allow_null) {
                          out_sel[refined++] = r;
                        }
                        continue;
                      }
                      const uint64_t off =
                          static_cast<uint64_t>(ecells[r]) - elo_u;
                      const bool in_set =
                          off <= espan_u &&
                          ((ebits[off >> 6] >> (off & 63)) & 1ULL) != 0;
                      if (!in_set) {
                        out_sel[refined++] = r;
                      }
                    }
                  }
                  out_n = refined;
                }
                sel_buf.resize(out_n);
                matched_in_blk = static_cast<uint32_t>(sel_buf.size());
                if (!sel_buf.empty() &&
                    !flush_block_selection(*blk, proj_cols_ptr, sel_buf.data(),
                                           sel_buf.size())) {
                  break;
                }
                sel_buf.clear();
              } else {
                for (uint32_t r = 0; r < nrows; ++r) {
                  const uint64_t off =
                      static_cast<uint64_t>(rf_cells[r]) - lo_u;
                  if ((!rf_col_has_null || !rf_col->IsNull(r)) &&
                      off <= span_u &&
                      (rf_dense_bits[off >> 6] & (uint64_t{1} << (off & 63))) !=
                          0) {
                    Row& out_row = local.rows.emplace_back();
                    materialize_lstable_row(*blk, proj_cols_ptr, proj_int_ptrs,
                                            proj_types_ptr, blk_fast_scalar,
                                            col_count, r, &out_row);
                    ++matched_in_blk;
                  }
                }
              }
              shard_counts[w].seen += matched_in_blk;
              shard_counts[w].out += matched_in_blk;
              continue;
            }
            if (use_columnar_sink) {
              sel_buf.clear();
            }
            // For a sparse runtime key set, first collect matches in a tight
            // loop. The general predicate dispatch then visits only survivors,
            // instead of testing block-level flags for every rejected row.
            const LSTableColumnBlock* candidate_col = nullptr;
            const RuntimeFilterGroup* candidate_filter = nullptr;
            double candidate_density = 0.25;
            if (rf_col_monotonic) {
              // The ordered primary filter already skips whole rejected key
              // ranges. A secondary prefilter disables that skipping, so only
              // choose it when its estimated density beats the primary.
              const uint64_t span =
                  static_cast<uint64_t>(rf_hi) - static_cast<uint64_t>(rf_lo);
              candidate_density = std::min(
                  candidate_density,
                  static_cast<double>(active_lstable_rf->DistinctKeys()) /
                      (static_cast<double>(span) + 1.0));
            }
            const auto consider_candidate =
                [&](const LSTableColumnBlock* col,
                    const RuntimeFilterGroup* filter) {
                  if (col == nullptr || filter == nullptr ||
                      !filter->has_dense_bits() || !col->HasRawIntCells() ||
                      !col->has_min_max) {
                    return;
                  }
                  const uint64_t span = static_cast<uint64_t>(col->max_int) -
                                        static_cast<uint64_t>(col->min_int);
                  if (span == 0) {
                    return;
                  }
                  const double density =
                      static_cast<double>(filter->DistinctKeys()) /
                      static_cast<double>(span);
                  if (density <= candidate_density) {
                    candidate_col = col;
                    candidate_filter = filter;
                    candidate_density = density;
                  }
                };
            if (!rf_col_monotonic) {
              consider_candidate(rf_col, active_lstable_rf);
            }
            // A secondary join key can be much more selective than the first
            // (e.g. a few items inside a broad date range). Use that key before
            // entering the general predicate loop as well.
            for (size_t ei = 0; ei < fast_extra_rf_count; ++ei) {
              consider_candidate(block_extra_rfs[ei].col,
                                 block_extra_rfs[ei].group);
            }
            // Apply a selective signed/date range before dictionary and
            // column-to-column predicate dispatch. This remains only a
            // prefilter; the complete predicate still checks every survivor.
            const ScanIntInterval* candidate_range = nullptr;
            for (const auto& interval : scan_intervals) {
              const auto& col = blk->columns[interval.column];
              if (!col.HasRawIntCells() || !col.has_min_max) {
                continue;
              }
              const int64_t lo = std::max(interval.lo, col.min_int);
              const int64_t hi = std::min(interval.hi, col.max_int);
              const double density =
                  interval.empty || lo > hi
                      ? 0.0
                      : (static_cast<double>(static_cast<uint64_t>(hi) -
                                             static_cast<uint64_t>(lo)) +
                         1.0) /
                            (static_cast<double>(
                                 static_cast<uint64_t>(col.max_int) -
                                 static_cast<uint64_t>(col.min_int)) +
                             1.0);
              if (density < candidate_density) {
                candidate_density = density;
                candidate_col = &col;
                candidate_filter = nullptr;
                candidate_range = &interval;
              }
            }
            bool rf_preselected = candidate_col == rf_col &&
                                  candidate_filter == active_lstable_rf &&
                                  candidate_col != nullptr;
            uint32_t candidate_count = blk->row_count;
            if (runtime_key_runs && rf_col_monotonic &&
                candidate_col == nullptr && rf_col->has_min_max) {
              candidate_col = rf_col;
              rf_preselected = true;
              rf_candidates.resize(blk->row_count);
              candidate_count = 0;
              // Apply one secondary membership test while enumerating the
              // indexed rows. The general predicate loop still rechecks all
              // survivors, but avoids dispatching over rejected candidates.
              const BlockExtraRf* indexed_prefilter = nullptr;
              double extra_density = 0.5;
              for (size_t ei = 0; ei < fast_extra_rf_count; ++ei) {
                const auto& extra = block_extra_rfs[ei];
                if (!extra.dense_bits || !extra.col->HasRawIntCells() ||
                    !extra.col->has_min_max) {
                  continue;
                }
                const uint64_t span =
                    static_cast<uint64_t>(extra.col->max_int) -
                    static_cast<uint64_t>(extra.col->min_int);
                const double density =
                    static_cast<double>(extra.group->DistinctKeys()) /
                    (static_cast<double>(span) + 1.0);
                if (density < extra_density) {
                  indexed_prefilter = &extra;
                  extra_density = density;
                }
              }
              const int64_t first_key = std::max(rf_lo, rf_col->min_int);
              const int64_t last_key = std::min(rf_hi, rf_col->max_int);
              if (first_key <= last_key) {
                const uint64_t first = static_cast<uint64_t>(first_key) -
                                       static_cast<uint64_t>(rf_lo);
                const uint64_t last = static_cast<uint64_t>(last_key) -
                                      static_cast<uint64_t>(rf_lo);
                for (size_t word_idx = first >> 6; word_idx <= (last >> 6);
                     ++word_idx) {
                  uint64_t bits = rf_dense_bits[word_idx];
                  if (word_idx == (first >> 6)) {
                    bits &= ~uint64_t{0} << (first & 63);
                  }
                  if (word_idx == (last >> 6)) {
                    bits &= ~uint64_t{0} >> (63 - (last & 63));
                  }
                  while (bits != 0) {
                    const uint64_t off =
                        (uint64_t{word_idx} << 6) + std::countr_zero(bits);
                    const auto key = std::bit_cast<int64_t>(
                        static_cast<uint64_t>(rf_lo) + off);
                    if (runtime_run_bounds && (bounded_interval->empty ||
                                               !runtime_run_bounds->MayOverlap(
                                                   key, bounded_interval->lo,
                                                   bounded_interval->hi))) {
                      bits &= bits - 1;
                      continue;
                    }
                    const auto [begin, end] = runtime_key_runs->Find(key);
                    const uint64_t lo = std::max<uint64_t>(begin, block_row);
                    const uint64_t hi =
                        std::min<uint64_t>(end, block_row + blk->row_count);
                    if (indexed_prefilter) {
                      const auto& extra = *indexed_prefilter;
                      const auto base = static_cast<uint64_t>(extra.lo);
                      const uint64_t span =
                          static_cast<uint64_t>(extra.hi) - base;
                      for (uint64_t row = lo; row < hi; ++row) {
                        const auto local_row =
                            static_cast<uint32_t>(row - block_row);
                        const uint64_t extra_offset =
                            static_cast<uint64_t>(
                                extra.col->int_cells[local_row]) -
                            base;
                        if ((!extra.has_null ||
                             !extra.col->IsNull(local_row)) &&
                            extra_offset <= span &&
                            ((extra.dense_bits[extra_offset >> 6] >>
                              (extra_offset & 63)) &
                             1)) {
                          rf_candidates[candidate_count++] = local_row;
                        }
                      }
                    } else {
                      for (uint64_t row = lo; row < hi; ++row) {
                        rf_candidates[candidate_count++] =
                            static_cast<uint32_t>(row - block_row);
                      }
                    }
                    bits &= bits - 1;
                  }
                }
              }
            } else if (candidate_col != nullptr) {
              rf_candidates.resize(blk->row_count);
              if (candidate_range != nullptr) {
                candidate_count =
                    candidate_range->empty
                        ? 0
                        : SelectIntegerRange(*candidate_col, blk->row_count,
                                             candidate_range->lo,
                                             candidate_range->hi,
                                             rf_candidates.data());
              } else {
                candidate_count = 0;
                const auto* keys = candidate_filter->ExactKeys();
                if (keys != nullptr && !keys->empty() && keys->size() <= 4) {
                  candidate_count = SelectTinyRuntimeKeys(
                      *candidate_col, blk->row_count, *keys, *candidate_filter,
                      rf_candidates.data());
                } else {
                  candidate_count = SelectDenseRuntimeKeys(
                      *candidate_col, blk->row_count, *candidate_filter,
                      DenseRfBitsAllSet(*candidate_filter),
                      rf_candidates.data());
                }
              }
            }
            // Lean proof: lean/TinylambOpt/VectorizedJoinAndPruning.lean
            //   (filterColumnAtATime_eq_row_at_a_time)
            // When candidate_col already produced a selection vector, refine it
            // in-place column-at-a-time with narrow dict filters and int
            // col-to-col compares before entering the generic row loop (e.g.
            // TPC-H Q12: shrinks 8.5M date survivors -> 310k rows!).
            if (candidate_col != nullptr && candidate_count > 0 &&
                (!lstable_dict_filters.empty() ||
                 !lstable_col_compares.empty())) {
              uint32_t* cands = rf_candidates.data();
              for (const LSTableDictColFilter& df : lstable_dict_filters) {
                const LSTableColumnBlock& dcol = blk->columns[df.column];
                if (dcol.dict_codes.size() < blk->row_count) {
                  continue;
                }
                const uint8_t* codes = dcol.dict_codes.data();
                const uint8_t* pass = df.pass.data();
                uint32_t out = 0;
                if (!dcol.has_null) {
                  for (uint32_t i = 0; i < candidate_count; ++i) {
                    const uint32_t r = cands[i];
                    cands[out] = r;
                    out += static_cast<uint32_t>(pass[codes[r]] != 0);
                  }
                } else {
                  const bool allow_null = df.allow_null;
                  for (uint32_t i = 0; i < candidate_count; ++i) {
                    const uint32_t r = cands[i];
                    const bool ok =
                        dcol.IsNull(r) ? allow_null : (pass[codes[r]] != 0);
                    cands[out] = r;
                    out += static_cast<uint32_t>(ok);
                  }
                }
                candidate_count = out;
                if (candidate_count == 0) {
                  break;
                }
              }
              if (candidate_count > 0) {
                for (const LSTableIntColCompare& cc : lstable_col_compares) {
                  const LSTableColumnBlock& lc = blk->columns[cc.left_col];
                  const LSTableColumnBlock& rc = blk->columns[cc.right_col];
                  if (!lc.HasRawIntCells() || !rc.HasRawIntCells() ||
                      lc.has_null || rc.has_null) {
                    continue;
                  }
                  const int64_t* lcells = lc.int_cells.data();
                  const int64_t* rcells = rc.int_cells.data();
                  uint32_t out = 0;
                  auto refine = [&](auto&& pred) {
                    for (uint32_t i = 0; i < candidate_count; ++i) {
                      const uint32_t r = cands[i];
                      cands[out] = r;
                      out += static_cast<uint32_t>(pred(lcells[r], rcells[r]));
                    }
                  };
                  switch (cc.op) {
                    case BinaryOperation::kEquals:
                      refine(
                          [](int64_t a, int64_t b) noexcept { return a == b; });
                      break;
                    case BinaryOperation::kNotEquals:
                      refine(
                          [](int64_t a, int64_t b) noexcept { return a != b; });
                      break;
                    case BinaryOperation::kLessThan:
                      refine(
                          [](int64_t a, int64_t b) noexcept { return a < b; });
                      break;
                    case BinaryOperation::kLessThanEquals:
                      refine(
                          [](int64_t a, int64_t b) noexcept { return a <= b; });
                      break;
                    case BinaryOperation::kGreaterThan:
                      refine(
                          [](int64_t a, int64_t b) noexcept { return a > b; });
                      break;
                    case BinaryOperation::kGreaterThanEquals:
                      refine(
                          [](int64_t a, int64_t b) noexcept { return a >= b; });
                      break;
                    default:
                      out = candidate_count;
                      break;
                  }
                  candidate_count = out;
                  if (candidate_count == 0) {
                    break;
                  }
                }
              }
            }
            for (uint32_t scan_pos = 0; scan_pos < candidate_count;
                 ++scan_pos) {
              const uint32_t r =
                  candidate_col != nullptr ? rf_candidates[scan_pos] : scan_pos;
              bool null_matches = true;
              for (const NullPeekCompare& test : null_tests) {
                if (blk->columns[test.column].IsNull(r) != test.expect_null) {
                  null_matches = false;
                  break;
                }
              }
              if (!null_matches) {
                continue;
              }
              if (rf_col != nullptr && !rf_preselected) {
                if (rf_col_has_null && rf_col->IsNull(r)) [[unlikely]] {
                  continue;
                }
                const int64_t kv = rf_col->int_cells[r];
                if (rf_has_dense) {
                  bool accepted = false;
                  if (kv >= rf_lo && kv <= rf_hi) {
                    const uint64_t off = static_cast<uint64_t>(kv) -
                                         static_cast<uint64_t>(rf_lo);
                    accepted = (rf_dense_bits[off >> 6] &
                                (uint64_t{1} << (off & 63))) != 0;
                  }
                  if (!accepted) {
                    if (rf_col_monotonic && candidate_col == nullptr) {
                      if (kv > rf_hi) {
                        break;
                      }
                      int64_t next_valid_key = rf_lo;
                      if (kv >= rf_lo) {
                        const uint64_t next_off = static_cast<uint64_t>(kv) -
                                                  static_cast<uint64_t>(rf_lo) +
                                                  1ULL;
                        auto w_idx = static_cast<size_t>(next_off >> 6);
                        if (w_idx >= rf_dense_words) {
                          break;
                        }
                        uint64_t word =
                            rf_dense_bits[w_idx] & (~0ULL << (next_off & 63));
                        while (word == 0) {
                          if (++w_idx >= rf_dense_words) {
                            break;
                          }
                          word = rf_dense_bits[w_idx];
                        }
                        if (w_idx >= rf_dense_words) {
                          break;
                        }
                        const uint64_t found_off =
                            (static_cast<uint64_t>(w_idx) << 6) +
                            static_cast<uint64_t>(std::countr_zero(word));
                        next_valid_key =
                            rf_lo + static_cast<int64_t>(found_off);
                        if (next_valid_key > rf_hi) {
                          break;
                        }
                      }
                      if (rf_col->has_min_max &&
                          next_valid_key > rf_col->max_int) {
                        break;
                      }
                      const uint32_t row_count = blk->row_count;
                      const int64_t* const cells = rf_col->int_cells.data();
                      if (r + 1 < row_count && cells[r + 1] < next_valid_key) {
                        uint32_t lo = r + 1;
                        uint32_t step = 4;
                        while (lo + step < row_count &&
                               cells[lo + step] < next_valid_key) {
                          lo += step;
                          step <<= 1;
                        }
                        const uint32_t hi = std::min(row_count, lo + step + 1);
                        const int64_t* found = std::lower_bound(
                            cells + lo, cells + hi, next_valid_key);
                        scan_pos = static_cast<uint32_t>(found - cells) - 1;
                      }
                    }
                    continue;
                  }
                } else if (active_lstable_rf->Reject(kv)) {
                  continue;
                }
              }
              if (fast_extra_rf_count != 0) {
                bool extra_ok = true;
                for (size_t ei = 0; ei < fast_extra_rf_count; ++ei) {
                  const BlockExtraRf& erf = block_extra_rfs[ei];
                  if (erf.has_null && erf.col->IsNull(r)) [[unlikely]] {
                    if (!erf.negated || !erf.allow_null) {
                      extra_ok = false;
                      break;
                    }
                    continue;
                  }
                  const int64_t kv = erf.col->int_cells[r];
                  bool in_set = false;
                  if (erf.dense_bits != nullptr) {
                    if (kv >= erf.lo && kv <= erf.hi) {
                      const uint64_t off = static_cast<uint64_t>(kv) -
                                           static_cast<uint64_t>(erf.lo);
                      in_set = (erf.dense_bits[off >> 6] &
                                (uint64_t{1} << (off & 63))) != 0;
                    }
                  } else {
                    in_set = !erf.group->Reject(kv);
                  }
                  if (erf.negated ? in_set : !in_set) {
                    extra_ok = false;
                    break;
                  }
                }
                if (extra_ok && lstable_extra_rfs.size() > kMaxFastExtraRfs)
                    [[unlikely]] {
                  for (size_t ei = kMaxFastExtraRfs;
                       ei < lstable_extra_rfs.size(); ++ei) {
                    const LSTableExtraRf& erf = lstable_extra_rfs[ei];
                    const LSTableColumnBlock& ecol = blk->columns[erf.column];
                    if (ecol.has_null && ecol.IsNull(r)) {
                      if (!erf.negated || !erf.allow_null) {
                        extra_ok = false;
                        break;
                      }
                      continue;
                    }
                    const bool in_set = !erf.group->Reject(ecol.int_cells[r]);
                    if (erf.negated ? in_set : !in_set) {
                      extra_ok = false;
                      break;
                    }
                  }
                }
                if (!extra_ok) {
                  continue;
                }
              }
              if (!dict_all_pass) {
                bool dict_ok = true;
                for (const auto& filter : lstable_wide_filters) {
                  const auto& column = blk->columns[filter.column];
                  if (column.IsNull(r)) {
                    if (!filter.allow_null) {
                      dict_ok = false;
                      break;
                    }
                    continue;
                  }
                  const auto code = column.DictionaryCodeAt(r);
                  if (code >= filter.pass.size() || filter.pass[code] == 0) {
                    dict_ok = false;
                    break;
                  }
                }
                if (!dict_ok) {
                  continue;
                }
                for (const LSTableDictColFilter& df : lstable_dict_filters) {
                  const LSTableColumnBlock& dcol = blk->columns[df.column];
                  if (dcol.has_null && dcol.IsNull(r)) {
                    if (!df.allow_null) {
                      dict_ok = false;
                      break;
                    }
                  } else if (dcol.dict_codes.empty() ||
                             df.pass[dcol.dict_codes[r]] == 0) {
                    dict_ok = false;
                    break;
                  }
                }
                if (!dict_ok) {
                  continue;
                }
                if (!active_disj_branches.empty()) {
                  bool disj_ok = false;
                  for (const DisjBranchFilter* db : active_disj_branches) {
                    bool br_ok = true;
                    for (const LSTableDictColFilter& df : db->narrow_cols) {
                      const LSTableColumnBlock& dcol = blk->columns[df.column];
                      if (dcol.has_null && dcol.IsNull(r)) {
                        if (!df.allow_null) {
                          br_ok = false;
                          break;
                        }
                      } else if (dcol.dict_codes.empty() ||
                                 df.pass[dcol.dict_codes[r]] == 0) {
                        br_ok = false;
                        break;
                      }
                    }
                    if (!br_ok) {
                      continue;
                    }
                    for (const LSTableWideDictFilter& wf : db->wide_cols) {
                      const LSTableColumnBlock& wcol = blk->columns[wf.column];
                      if (wcol.IsNull(r)) {
                        if (!wf.allow_null) {
                          br_ok = false;
                          break;
                        }
                        continue;
                      }
                      const uint32_t code = wcol.DictionaryCodeAt(r);
                      if (code >= wf.pass.size() || wf.pass[code] == 0) {
                        br_ok = false;
                        break;
                      }
                    }
                    if (br_ok) {
                      disj_ok = true;
                      break;
                    }
                  }
                  if (!disj_ok) {
                    continue;
                  }
                }
              }
              if (!peek_all_pass && peek_ptr != nullptr) {
                bool peek_ok = true;
                for (const IntegerPeekCompare& pred : *peek_ptr) {
                  const LSTableColumnBlock& pcol = blk->columns[pred.column];
                  if ((pcol.has_null && pcol.IsNull(r)) ||
                      !ComparePositional(pred.op, pcol.int_cells[r],
                                         pred.constant)) {
                    peek_ok = false;
                    break;
                  }
                }
                if (!peek_ok) {
                  continue;
                }
              }
              if (!col_cmp_all_pass) {
                bool cc_ok = true;
                for (const LSTableIntColCompare& cc : lstable_col_compares) {
                  const LSTableColumnBlock& lcol = blk->columns[cc.left_col];
                  const LSTableColumnBlock& rcol = blk->columns[cc.right_col];
                  if ((lcol.has_null && lcol.IsNull(r)) ||
                      (rcol.has_null && rcol.IsNull(r)) ||
                      !ComparePositional(cc.op, lcol.int_cells[r],
                                         rcol.int_cells[r])) {
                    cc_ok = false;
                    break;
                  }
                }
                if (!cc_ok) {
                  continue;
                }
              }
              if (tuple_filter != nullptr) {
                ++shard_counts[w].transfer_tested;
                if (tuple_filter->Reject(*blk, r)) {
                  ++shard_counts[w].transfer_rejected;
                  continue;
                }
              }
              ++shard_counts[w].seen;
              if (fast_in_memory_append) {
                if (use_columnar_sink) {
                  sel_buf.push_back(r);
                } else {
                  Row& out_row = local.rows.emplace_back();
                  materialize_lstable_row(*blk, proj_cols_ptr, proj_int_ptrs,
                                          proj_types_ptr, blk_fast_scalar,
                                          col_count, r, &out_row);
                }
                ++shard_counts[w].out;
                continue;
              }
              bool fully_decided = lstable_fast_loop_decides_all;
              if (!fully_decided &&
                  !match_lstable_pre_materialize(*blk, r, &fully_decided)) {
                continue;
              }
              if (fully_decided && has_ample_memory_budget) {
                if (use_columnar_sink) {
                  sel_buf.push_back(r);
                } else {
                  Row& out_row = local.rows.emplace_back();
                  materialize_lstable_row(*blk, proj_cols_ptr, proj_int_ptrs,
                                          proj_types_ptr, blk_fast_scalar,
                                          col_count, r, &out_row);
                }
                ++shard_counts[w].out;
                continue;
              }
              Row row;
              materialize_lstable_row(*blk, proj_cols_ptr, proj_int_ptrs,
                                      proj_types_ptr, blk_fast_scalar,
                                      col_count, r, &row);
              bool matches = true;
              if (!fully_decided) {
                if (worker_programs.complete) {
                  switch (MatchScanFilterWorker(
                      row, result_schema, *scan_filter, worker_programs)) {
                    case 0:
                      matches = false;
                      break;
                    case 1:
                      break;
                    default:
                      deferred_rows[w].AddRow(std::move(row));
                      continue;
                  }
                } else if (filter_during_scan && scan_filter &&
                           !scan_filter->needs_unsigned_tagging) {
                  for (const SimpleComparePredicate& pred :
                       scan_filter->simple) {
                    if (!MatchSimpleCompare(row, pred)) {
                      matches = false;
                      break;
                    }
                  }
                }
              }
              if (matches) {
                if (use_columnar_sink) {
                  sel_buf.push_back(r);
                } else {
                  local.AddRow(std::move(row));
                }
                ++shard_counts[w].out;
              }
            }
            if (use_columnar_sink && !sel_buf.empty()) {
              const bool flushed = flush_block_selection(
                  *blk, proj_cols_ptr, sel_buf.data(), sel_buf.size());
              sel_buf.clear();
              if (!flushed) {
                break;
              }
            }
          }
        }
        if (use_columnar_sink && !apply_pushed_proj) {
          (void)flush_pending_batch();
        }
        if (use_columnar_sink && cur_chunk_init && cur_chunk.rows > 0) {
          if (const Status append_st =
                  worker_columnar[w].TryAppendChunkStatus(std::move(cur_chunk));
              !append_st.ok()) {
            record_worker_error(append_st);
          }
          cur_chunk = ColumnarChunk{};
          cur_chunk_init = false;
        }
        if (!use_columnar_sink && has_ample_memory_budget) {
          local.peak_intermediate_rows =
              std::max(local.peak_intermediate_rows, local.rows.size());
        }
        return;
      }
      if (use_batch_columnar_morsels) {
        const size_t ncols = result_schema.ColumnCount();
        std::vector<ValueType> btypes(ncols);
        std::vector<bool> bunsigned(ncols, false);
        std::vector<size_t> vc_ord(ncols, 0);
        size_t vc_count = 0;
        for (size_t c = 0; c < ncols; ++c) {
          const Column& col = result_schema.GetColumn(c);
          btypes[c] = col.Type();
          bunsigned[c] = col.IsUnsigned();
          if (btypes[c] == ValueType::kVarChar) {
            vc_ord[c] = vc_count++;
          }
        }
        TypedCellBatch batch;
        batch.Configure(ncols, btypes, bunsigned);
        ColumnarChunk cur_chunk;
        bool chunk_open = false;
        auto ensure_chunk = [&]() {
          if (!chunk_open) {
            cur_chunk = ColumnarChunk();
            cur_chunk.InitFromSchema(result_schema, kColumnarChunkRows);
            cur_chunk.EnsureArena();
            chunk_open = true;
          }
        };
        auto flush_chunk = [&]() -> bool {
          if (chunk_open && cur_chunk.rows > 0) {
            const Status append_st =
                worker_columnar[w].TryAppendChunkStatus(std::move(cur_chunk));
            chunk_open = false;
            if (!append_st.ok()) {
              record_worker_error(append_st);
              return false;
            }
          }
          return true;
        };
        Value cell;
        std::array<uint16_t, 2048> sel{};
        const bool apply_batch_filter =
            filter_during_scan && scan_filter != nullptr &&
            (!scan_filter->simple.empty() ||
             !scan_filter->prebuilt_membership.empty());
        auto cmp_i64 = [](BinaryOperation op, int64_t a, int64_t b) {
          switch (op) {
            case BinaryOperation::kEquals:
              return a == b;
            case BinaryOperation::kNotEquals:
              return a != b;
            case BinaryOperation::kLessThan:
              return a < b;
            case BinaryOperation::kLessThanEquals:
              return a <= b;
            case BinaryOperation::kGreaterThan:
              return a > b;
            case BinaryOperation::kGreaterThanEquals:
              return a >= b;
            default:
              return false;
          }
        };
        auto cmp_f64 = [](BinaryOperation op, double a, double b) {
          switch (op) {
            case BinaryOperation::kEquals:
              return a == b;
            case BinaryOperation::kNotEquals:
              return a != b;
            case BinaryOperation::kLessThan:
              return a < b;
            case BinaryOperation::kLessThanEquals:
              return a <= b;
            case BinaryOperation::kGreaterThan:
              return a > b;
            case BinaryOperation::kGreaterThanEquals:
              return a >= b;
            default:
              return false;
          }
        };
        for (size_t mi = w; mi < morsels.size(); mi += workers) {
          Iterator iterator = table.BeginMorselScan(
              context.txn_, morsels[mi], proj_opt, nullptr, full_key_column,
              integer_peeks.empty() ? nullptr : &integer_peeks, runtime_filter,
              runtime_filter_type);
          if (apply_batch_filter && scan_filter != nullptr) {
            for (const PrebuiltMembershipPredicate& pm :
                 scan_filter->prebuilt_membership) {
              if (!pm.negated && pm.runtime_filter != nullptr) {
                const slot_t full_col =
                    projection != nullptr && pm.column < projection->size()
                        ? (*projection)[pm.column]
                        : pm.column;
                iterator.AddExtraRuntimeFilter(pm.runtime_filter.get(),
                                               full_col, pm.domain_type);
              }
            }
          }
          while (iterator.IsValid()) {
            batch.Reset();
            const size_t n = iterator.DecodeNextTypedBatch(&batch, 2048);
            if (n == 0) {
              // A zero-row batch ends this morsel; any decode/serdes failure
              // is carried by the iterator's sticky Status, which is checked
              // after the loop below and propagated to `error` before any
              // shard is merged. Corrupt input cannot silently produce rows.
              break;
            }
            shard_counts[w].seen += n;
            const int64_t* cp = batch.cells.data();
            const uint8_t* np = batch.nulls.data();
            size_t sel_n = 0;
            if (!apply_batch_filter) {
              sel_n = n;
              for (size_t i = 0; i < n; ++i) {
                sel[i] = static_cast<uint16_t>(i);
              }
            } else {
              for (size_t i = 0; i < n; ++i) {
                const size_t base = i * ncols;
                bool ok = true;
                for (const SimpleComparePredicate& pred : scan_filter->simple) {
                  const size_t idx = base + pred.column;
                  if (np[idx] != 0) {
                    ok = false;
                    break;
                  }
                  if (pred.int_payload) {
                    if (!cmp_i64(pred.op, cp[idx], pred.int_constant)) {
                      ok = false;
                      break;
                    }
                  } else {
                    if (!cmp_f64(pred.op, std::bit_cast<double>(cp[idx]),
                                 pred.double_constant)) {
                      ok = false;
                      break;
                    }
                  }
                }
                if (!ok) {
                  continue;
                }
                for (const PrebuiltMembershipPredicate& pm :
                     scan_filter->prebuilt_membership) {
                  const size_t idx = base + pm.column;
                  if (np[idx] != 0) {
                    ok = false;
                    break;
                  }
                  const int64_t v = cp[idx];
                  if (pm.runtime_filter != nullptr &&
                      pm.runtime_filter->Reject(v)) {
                    ok = false;
                    break;
                  }
                  if (pm.values != nullptr && !pm.values->Contains(v)) {
                    ok = false;
                    break;
                  }
                }
                if (ok) {
                  sel[sel_n++] = static_cast<uint16_t>(i);
                }
              }
            }
            if (sel_n == 0) {
              continue;
            }
            shard_counts[w].out += sel_n;
            size_t pos = 0;
            while (pos < sel_n) {
              ensure_chunk();
              const size_t room = kColumnarChunkRows - cur_chunk.rows;
              const size_t take = std::min(room, sel_n - pos);
              const size_t dst_base = cur_chunk.rows;
              for (size_t c = 0; c < ncols; ++c) {
                ColumnarColumn& dst = cur_chunk.columns[c];
                const ValueType vt = btypes[c];
                if ((vt == ValueType::kInt64 || vt == ValueType::kDate) &&
                    dst.encoding == ColumnarColumn::Encoding::kFlat &&
                    dst.is_uniform && dst.type == vt &&
                    dst.is_unsigned == bunsigned[c]) {
                  dst.ints.resize(dst_base + take);
                  int64_t* __restrict out_p = dst.ints.data() + dst_base;
                  bool any_null = false;
                  for (size_t k = 0; k < take; ++k) {
                    const size_t idx = (sel[pos + k] * ncols) + c;
                    out_p[k] = cp[idx];
                    any_null |= (np[idx] != 0);
                  }
                  if (any_null) {
                    if (!dst.has_null) {
                      dst.nulls.assign(dst_base, 0);
                      dst.has_null = true;
                    }
                    dst.nulls.resize(dst_base + take);
                    uint8_t* __restrict null_p = dst.nulls.data() + dst_base;
                    for (size_t k = 0; k < take; ++k) {
                      const uint8_t is_n =
                          np[(sel[pos + k] * ncols) + c] != 0 ? 1 : 0;
                      null_p[k] = is_n;
                      if (is_n != 0) {
                        out_p[k] = 0;
                      }
                    }
                  } else if (dst.has_null) {
                    dst.nulls.resize(dst_base + take, 0);
                  }
                } else if (vt == ValueType::kInt64 || vt == ValueType::kDate) {
                  for (size_t k = 0; k < take; ++k) {
                    const size_t r = sel[pos + k];
                    const size_t idx = (r * ncols) + c;
                    if (np[idx] != 0) {
                      cell = Value();
                    } else if (vt == ValueType::kDate) {
                      cell = Value::DateFromDays(cp[idx]);
                    } else {
                      cell = Value(cp[idx]);
                      if (bunsigned[c]) {
                        cell.SetUnsigned();
                      }
                    }
                    dst.AppendValue(cell, cur_chunk.EnsureArena(),
                                    dst_base + k);
                  }
                } else if (vt == ValueType::kDouble &&
                           dst.encoding == ColumnarColumn::Encoding::kFlat &&
                           dst.is_uniform && dst.type == ValueType::kDouble) {
                  dst.doubles.resize(dst_base + take);
                  double* __restrict out_p = dst.doubles.data() + dst_base;
                  bool any_null = false;
                  for (size_t k = 0; k < take; ++k) {
                    const size_t idx = (sel[pos + k] * ncols) + c;
                    out_p[k] = std::bit_cast<double>(cp[idx]);
                    any_null |= (np[idx] != 0);
                  }
                  if (any_null) {
                    if (!dst.has_null) {
                      dst.nulls.assign(dst_base, 0);
                      dst.has_null = true;
                    }
                    dst.nulls.resize(dst_base + take);
                    uint8_t* __restrict null_p = dst.nulls.data() + dst_base;
                    for (size_t k = 0; k < take; ++k) {
                      const uint8_t is_n =
                          np[(sel[pos + k] * ncols) + c] != 0 ? 1 : 0;
                      null_p[k] = is_n;
                      if (is_n != 0) {
                        out_p[k] = 0.0;
                      }
                    }
                  } else if (dst.has_null) {
                    dst.nulls.resize(dst_base + take, 0);
                  }
                } else if (vt == ValueType::kDouble) {
                  for (size_t k = 0; k < take; ++k) {
                    const size_t r = sel[pos + k];
                    const size_t idx = (r * ncols) + c;
                    if (np[idx] != 0) {
                      cell = Value();
                    } else {
                      cell.SetDouble(std::bit_cast<double>(cp[idx]));
                    }
                    dst.AppendValue(cell, cur_chunk.EnsureArena(),
                                    dst_base + k);
                  }
                } else {
                  const size_t vo = vc_ord[c];
                  for (size_t k = 0; k < take; ++k) {
                    const size_t r = sel[pos + k];
                    const size_t idx = (r * ncols) + c;
                    if (np[idx] != 0) {
                      cell = Value();
                    } else {
                      cell.CopyFromStringView(batch.Varchar(r, vo));
                    }
                    dst.AppendValue(cell, cur_chunk.EnsureArena(),
                                    dst_base + k);
                  }
                }
              }
              cur_chunk.rows += take;
              pos += take;
              if (cur_chunk.rows == kColumnarChunkRows) {
                if (!flush_chunk()) {
                  break;
                }
              }
            }
          }
          if (iterator.GetStatus() != Status::kSuccess) {
            std::scoped_lock lock(error_mu);
            if (error != nullptr && *error == Status::kSuccess) {
              *error = iterator.GetStatus();
            }
            break;
          }
        }
        (void)flush_chunk();
        return;
      }
      // Static rotation: worker w scans morsels w, w+W, w+2W, ... .
      // The atomic counter this replaced handed morsels to whichever
      // worker grabbed them, so shard contents — and therefore the
      // shard-order concatenation below — changed run to run.  With
      // fixed ownership the concatenated relation is a deterministic
      // function of the table state, which the FP aggregates downstream
      // (TPC-DS rank boundaries) read as exact bits.
      for (size_t mi = w; mi < morsels.size(); mi += workers) {
        Iterator iterator = table.BeginMorselScan(
            context.txn_, morsels[mi], proj_opt, nullptr, full_key_column,
            integer_peeks.empty() ? nullptr : &integer_peeks, runtime_filter,
            runtime_filter_type);
        while (iterator.IsValid()) {
          ++shard_counts[w].seen;
          bool matches = true;
          if (worker_programs.complete) {
            switch (MatchScanFilterWorker(*iterator, result_schema,
                                          *scan_filter, worker_programs)) {
              case 0:
                matches = false;
                break;
              case 1:
                break;
              default:
                deferred_rows[w].AddRow(std::move(*iterator));
                matches = false;
                break;
            }
          } else if (filter_during_scan && scan_filter &&
                     !scan_filter->needs_unsigned_tagging) {
            // Worker threads only evaluate the simple
            // (constant-vs-column) predicates. Residual predicates may
            // contain query expressions whose evaluation touches the
            // shared TransactionContext and its explicit execution
            // runtime, neither of which is safe on worker threads.
            for (const SimpleComparePredicate& pred : scan_filter->simple) {
              if (!MatchSimpleCompare(*iterator, pred)) {
                matches = false;
                break;
              }
            }
          }
          if (matches) {
            // The row is fully consumed here: move it instead of paying
            // one string copy per cell (the next ++ re-decodes anyway).
            local.AddRow(std::move(*iterator));
            ++shard_counts[w].out;
          }
          ++iterator;
        }
        if (iterator.GetStatus() != Status::kSuccess) {
          std::scoped_lock lock(error_mu);
          if (error != nullptr && *error == Status::kSuccess) {
            *error = iterator.GetStatus();
          }
          break;
        }
      }
    } catch (...) {
      std::scoped_lock lock(error_mu);
      if (error_ex == Status::kSuccess) {
        error_ex =
            StatusFromCurrentException("parallel table scan worker failed");
      }
    }
  };
  const Status scan_status = RunParallelTasks(workers, scan_worker);
  if (!scan_status.ok()) {
    if (error != nullptr) {
      *error = scan_status;
    }
    return false;
  }
  if (error_ex != Status::kSuccess) {
    if (error != nullptr) {
      *error = error_ex;
    }
    return false;
  }
  // A spill that fails mid-append is a truncated result, not a clean one.
  // Every merge branch below must surface the worker-shard status; the sticky
  // Relation::spill_error_ is otherwise discarded by ResetContents() and the
  // caller sees a short but "successful" result.
  const auto record_error = [&](Status status) {
    if (error != nullptr && error->ok() && status != Status::kSuccess) {
      *error = std::move(status);
    }
  };
  if (abort_columnar_scan.load(std::memory_order_relaxed)) {
    // Nothing has been merged yet. Drop all worker buffers before ScanSource
    // retries via the streaming iterator. Preserve real decode, expression
    // and spill errors instead of silently replaying a failed operation.
    for (const auto& shard : shards) {
      record_error(shard.GetStatus());
    }
    for (const auto& deferred : deferred_rows) {
      record_error(deferred.GetStatus());
    }
    return false;
  }
  if (use_columnar_sink) {
    auto merged = std::make_shared<ColumnarTable>();
    if (lstable_store != nullptr) {
      merged->AppendKeepalive(lstable_store);
    }
    ColumnarChunk deferred_chunk;
    bool deferred_chunk_init = false;
    for (size_t w = 0; w < workers; ++w) {
      record_error(merged->TryAppendTableStatus(std::move(worker_columnar[w])));
      if (w < deferred_rows.size() && deferred_rows[w].TotalRows() > 0) {
        record_error(deferred_rows[w].FinishSpill());
        record_error(deferred_rows[w].GetStatus());
        record_error(deferred_rows[w].ForEachRow([&](const Row& row) {
          Status deferred_error{Status::kSuccess};
          if (MatchScanFilter(row, result_schema, *scan_filter, outer, context,
                              ctes, &deferred_error)) {
            if (!deferred_chunk_init) {
              deferred_chunk.InitFromSchema(columnar_schema, 64);
              deferred_chunk_init = true;
            }
            if (!apply_pushed_proj) {
              deferred_chunk.AppendRow(row);
            } else {
              Row proj_row;
              proj_row.values_.reserve(pushed_plan->items.size());
              for (const auto& item : pushed_plan->items) {
                switch (item.kind) {
                  case CompiledColumnarProjection::Kind::kPassThrough:
                    proj_row.values_.push_back(item.src_col < row.Count()
                                                   ? row[item.src_col]
                                                   : Value());
                    break;
                  case CompiledColumnarProjection::Kind::kConstant:
                    proj_row.values_.push_back(item.constant);
                    break;
                  case CompiledColumnarProjection::Kind::kSubstring: {
                    const Value raw = item.src_col < row.Count()
                                          ? row[item.src_col]
                                          : Value();
                    if (raw.IsNull()) {
                      proj_row.values_.emplace_back();
                    } else if (raw.type == ValueType::kVarChar &&
                               !raw.IsInterval()) {
                      proj_row.values_.emplace_back(
                          std::string(SliceUtf8SubstringView(
                              raw.value.varchar_value, item.substr_start,
                              item.substr_length, item.substr_has_length)));
                    } else {
                      record_error(
                          StatusError(StatusCode::kInvalidArgument,
                                      "SUBSTR argument type mismatch"));
                      proj_row.values_.emplace_back();
                    }
                    break;
                  }
                  case CompiledColumnarProjection::Kind::kBytecode: {
                    StatusOr<Value> v = item.bytecode->TryEvaluateRow(row);
                    if (!v.HasValue()) {
                      record_error(v.GetStatus());
                      proj_row.values_.emplace_back();
                    } else {
                      proj_row.values_.push_back(v.MoveValue());
                    }
                    break;
                  }
                  case CompiledColumnarProjection::Kind::kNullCoalesce: {
                    const Value first = item.src_col < row.Count()
                                            ? row[item.src_col]
                                            : Value();
                    proj_row.values_.push_back(!first.IsNull() ? first
                                               : item.alt_col < row.Count()
                                                   ? row[item.alt_col]
                                                   : Value());
                    break;
                  }
                  case CompiledColumnarProjection::Kind::kSubCoalesceConst: {
                    const Value a = item.src_col < row.Count()
                                        ? row[item.src_col]
                                        : Value();
                    if (a.IsNull()) {
                      proj_row.values_.emplace_back();
                      break;
                    }
                    const Value b = item.alt_col < row.Count()
                                        ? row[item.alt_col]
                                        : Value();
                    const Value& rhs = b.IsNull() ? item.constant : b;
                    if (a.type == ValueType::kInt64) {
                      int64_t diff = 0;
                      if (__builtin_sub_overflow(a.value.int_value,
                                                 rhs.value.int_value, &diff)) {
                        record_error(
                            StatusError(StatusCode::kIsInfinity,
                                        "integer overflow in subtraction"));
                        proj_row.values_.emplace_back();
                      } else {
                        proj_row.values_.emplace_back(diff);
                      }
                    } else {
                      proj_row.values_.emplace_back(a.value.double_value -
                                                    rhs.value.double_value);
                    }
                    break;
                  }
                  case CompiledColumnarProjection::Kind::kFallback:
                    record_error(StatusError(
                        StatusCode::kRuntimeError,
                        "unexpected fallback item in deferred scan row"));
                    proj_row.values_.emplace_back();
                    break;
                }
              }
              deferred_chunk.AppendRow(proj_row);
            }
            if (deferred_chunk.rows == kColumnarChunkRows) {
              record_error(
                  merged->TryAppendChunkStatus(std::move(deferred_chunk)));
              deferred_chunk = ColumnarChunk{};
              deferred_chunk_init = false;
            }
          }
          if (!deferred_error.ok()) {
            record_error(std::move(deferred_error));
          }
        }));
        deferred_rows[w].ResetContents();
      }
      record_error(shards[w].GetStatus());
      shards[w].ResetContents();
    }
    if (deferred_chunk_init && deferred_chunk.rows > 0) {
      record_error(merged->TryAppendChunkStatus(std::move(deferred_chunk)));
    }
    bool all_uniform_non_null = false;
    if (apply_pushed_proj || merged->total_rows > 0) {
      result->schema = RefineSchemaFromColumnarTable(columnar_schema, *merged,
                                                     &all_uniform_non_null);
    } else {
      result->schema = columnar_schema;
    }
    const bool ok_status = (error == nullptr || error->ok());
    result->SetColumnarTable(std::move(merged),
                             ok_status && all_uniform_non_null);
    if (apply_pushed_proj && pushed_projection_applied != nullptr) {
      *pushed_projection_applied = true;
    }
    if (context.execution_runtime() != nullptr) {
      for (size_t w = 0; w < workers; ++w) {
        context.execution_runtime()->transfer_scan_tested +=
            shard_counts[w].transfer_tested;
        context.execution_runtime()->transfer_scan_rejected +=
            shard_counts[w].transfer_rejected;
        context.execution_runtime()->scan_rows += shard_counts[w].seen;
        context.execution_runtime()->scan_values_available +=
            shard_counts[w].seen * table.GetSchema().ColumnCount();
        context.execution_runtime()->scan_values_decoded +=
            shard_counts[w].out * result_schema.ColumnCount();
        context.execution_runtime()->scan_output_rows += shard_counts[w].out;
      }
    }
    return true;
  }
  size_t total_in_memory = 0;
  for (size_t w = 0; w < workers; ++w) {
    if (!shards[w].HasSpill()) {
      total_in_memory += shards[w].rows.size();
    }
  }
  if (worker_programs.complete || !has_post_simple_filter) {
    bool can_parallel_merge = has_ample_memory_budget && workers > 1 &&
                              total_in_memory >= 16384 &&
                              result->rows.empty() && !result->HasSpill();
    if (can_parallel_merge) {
      for (size_t w = 0; w < workers; ++w) {
        if (shards[w].HasSpill() ||
            (w < deferred_rows.size() && deferred_rows[w].TotalRows() > 0)) {
          can_parallel_merge = false;
          break;
        }
      }
    }
    if (can_parallel_merge) {
      std::vector<size_t> shard_offsets(workers + 1, 0);
      for (size_t w = 0; w < workers; ++w) {
        shard_offsets[w + 1] = shard_offsets[w] + shards[w].rows.size();
      }
      result->rows.resize(total_in_memory);
      std::vector<size_t> transferred_charges(workers, 0);
      {
        const auto move_shard = [&](size_t w) {
          std::move(shards[w].rows.begin(), shards[w].rows.end(),
                    result->rows.begin() +
                        static_cast<std::ptrdiff_t>(shard_offsets[w]));
          // The bytes live in result now; hand over the budget charge
          // instead of losing it when the shard is destroyed.
          transferred_charges[w] = shards[w].charged_bytes_;
          shards[w].charged_bytes_ = 0;
          shards[w].rows.clear();
          shards[w].rows.shrink_to_fit();
        };
        const Status merge_status = RunParallelTasks(workers, move_shard);
        if (!merge_status.ok()) {
          record_error(merge_status);
          return false;
        }
      }
      for (size_t charge : transferred_charges) {
        result->charged_bytes_ += charge;
      }

      result->peak_intermediate_rows =
          std::max(result->peak_intermediate_rows, result->rows.size());
    } else {
      if (total_in_memory > 0 && (workers > 1 || !result->rows.empty())) {
        const size_t reserve_count =
            has_ample_memory_budget ? total_in_memory
                                    : std::min<size_t>(total_in_memory, 65536);
        ReserveGeometric(result->rows, reserve_count);
      }
      // Workers decided every row except the deferred ones; move results and
      // re-check the deferred rows with the contextual evaluator.
      for (size_t w = 0; w < workers; ++w) {
        if (w < deferred_rows.size() && deferred_rows[w].TotalRows() > 0) {
          record_error(deferred_rows[w].FinishSpill());
          record_error(deferred_rows[w].GetStatus());
          record_error(deferred_rows[w].ForEachRow([&](const Row& row) {
            Status deferred_error{Status::kSuccess};
            if (MatchScanFilter(row, result_schema, *scan_filter, outer,
                                context, ctes, &deferred_error)) {
              result->AddRow(Row(row));
              record_error(result->GetStatus());
            }
            if (!deferred_error.ok() && error != nullptr && error->ok()) {
              *error = std::move(deferred_error);
            }
          }));
          deferred_rows[w].ResetContents();
        }
        record_error(shards[w].FinishSpill());
        if (!shards[w].HasSpill()) {
          result->MergeInMemoryShard(std::move(shards[w]));
        } else {
          record_error(result->AdoptSpilledShard(std::move(shards[w])));
        }
        record_error(shards[w].GetStatus());
        shards[w].ResetContents();
      }
    }
  } else if (has_post_simple_filter) {
    // Re-apply every component the workers did not decide. Prebuilt sets
    // and prefix tests have no residual AST, so copying only residual and
    // OR branches silently drops them (notably NOT IN in TPC-H Q16).
    CompiledScanFilter residual_only = *scan_filter;
    if (!scan_filter->needs_unsigned_tagging) {
      residual_only.simple.clear();
    }
    if (can_predecide_lstable) {
      residual_only.prefix_in.clear();
      residual_only.prebuilt_membership.clear();
      if (disjunctive_covered_by_dict) {
        residual_only.disjunctive_branches.clear();
      }
    }
    Relation candidates(context.execution_runtime());
    candidates.schema = result_schema;
    record_error(Relation::MergeShardsInto(shards, &candidates));
    record_error(candidates.FinishSpill());
    record_error(candidates.GetStatus());
    ScopedCorrelatedOuter correlated_outer(context, candidates);
    ColumnLookupCache lookup_cache;
    const bool moved = candidates.ForEachMutableRow([&](Row& row) {
      if (!MatchScanFilter(row, result_schema, residual_only, outer, context,
                           ctes, error, &lookup_cache)) {
        return;
      }
      result->AddRow(std::move(row));
    });
    if (!moved) {
      record_error(candidates.ForEachRow([&](const Row& row) {
        if (!MatchScanFilter(row, result_schema, residual_only, outer, context,
                             ctes, error, &lookup_cache)) {
          return;
        }
        result->AddRow(row);
      }));
    }
    candidates.ResetContents();
  } else {
    record_error(Relation::MergeShardsInto(shards, result));
  }
  for (size_t w = 0; w < workers; ++w) {
    if (context.execution_runtime() != nullptr) {
      context.execution_runtime()->transfer_scan_tested +=
          shard_counts[w].transfer_tested;
      context.execution_runtime()->transfer_scan_rejected +=
          shard_counts[w].transfer_rejected;
      context.execution_runtime()->scan_rows += shard_counts[w].seen;
      context.execution_runtime()->scan_values_available +=
          shard_counts[w].seen * table.GetSchema().ColumnCount();
      context.execution_runtime()->scan_values_decoded +=
          shard_counts[w].out * result_schema.ColumnCount();
      context.execution_runtime()->scan_output_rows += shard_counts[w].out;
    }
  }
  if (lstable_store != nullptr && !result->HasSpill() &&
      !result->rows.empty() && (error == nullptr || error->ok()) &&
      std::ranges::all_of(worker_uniform_ok,
                          [](uint8_t ok) { return ok != 0; })) {
    // Only set when every row produced in this scan matches result_schema.
    bool cols_non_null = result_schema.ColumnCount() > 0;
    for (size_t k = 0; k < result_schema.ColumnCount(); ++k) {
      if (result_schema.GetColumn(k).Type() == ValueType::kNull) {
        cols_non_null = false;
        break;
      }
    }
    if (cols_non_null) {
      result->uniform_cell_types = true;
    }
  }
  return true;
}

}  // namespace tinylamb::relational_detail
