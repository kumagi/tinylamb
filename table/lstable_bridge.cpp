/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "table/lstable_bridge.hpp"

#include <algorithm>
#include <array>
#include <atomic>
#include <bit>
#include <charconv>
#include <cmath>
#include <condition_variable>
#include <cstring>
#include <exception>
#include <functional>
#include <limits>
#include <memory>
#include <mutex>
#include <new>
#include <numeric>
#include <optional>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "common/flat_hash_map.hpp"
#include "common/hash.hpp"
#include "common/incarnation.hpp"
#include "common/log_message.hpp"
#include "common/memory_budget.hpp"
#include "common/parallel_work.hpp"
#include "common/platform/process.hpp"
#include "common/scope_exit.hpp"
#include "common/serdes.hpp"
#include "common/value_type.hpp"
#include "page/page.hpp"
#include "page/page_manager.hpp"
#include "page/page_ref.hpp"
#include "page/row_page.hpp"
#include "table/pax_chunk/pax_chunk.hpp"
#include "table/table.hpp"
#include "table/tlcs_file.hpp"
#include "transaction/transaction.hpp"
#include "type/collation.hpp"
#include "type/column.hpp"
#include "type/column_name.hpp"
#include "type/constraint.hpp"
#include "type/row.hpp"
#include "type/schema.hpp"
#include "type/value.hpp"

namespace tinylamb {
namespace {

struct FullBuildHookState {
  std::mutex mu;
  std::function<void(uint64_t)> hook;
};

FullBuildHookState& BeforeFullBuildHookState() {
  // NOLINTNEXTLINE(cppcoreguidelines-owning-memory): immortal singleton.
  static auto* state = new FullBuildHookState();
  return *state;
}

std::atomic<bool> g_has_before_full_build_hook{false};

using StorePtr = std::shared_ptr<const LSTableStore>;
using ColEntryPtr = std::shared_ptr<const LSTableColumnCacheEntry>;
using ColEntryVec = std::vector<ColEntryPtr>;

constexpr bool IsByteStringType(ValueType type) noexcept {
  return type == ValueType::kVarChar || type == ValueType::kBytes;
}

constexpr bool IsIntOrDate(ValueType type) noexcept {
  return type == ValueType::kInt64 || type == ValueType::kDate ||
         type == ValueType::kTime;
}

constexpr bool IsTimestampType(ValueType type) noexcept {
  return type == ValueType::kTimestamp || type == ValueType::kDatetime;
}

constexpr bool IsScalar64Type(ValueType type) noexcept {
  return IsIntOrDate(type) || type == ValueType::kDouble;
}

constexpr bool IsScalar64Block(const LSTableColumnBlock& col) noexcept {
  return IsScalar64Type(col.type) ||
         col.decimal_kind == LSTableDecimalKind::kDec64;
}

inline bool IsScalar64Column(const Column& col) noexcept {
  return IsScalar64Type(col.Type()) ||
         ClassifyLSTableDecimal(col).kind == LSTableDecimalKind::kDec64;
}

template <typename T>
void UpdateMinMax(bool* has, T* lo, T* hi, T v) noexcept {
  *lo = *has ? std::min(*lo, v) : v;
  *hi = *has ? std::max(*hi, v) : v;
  *has = true;
}

std::span<const uint8_t> For16Bytes(const std::vector<uint16_t>& v) noexcept {
  return {reinterpret_cast<const uint8_t*>(v.data()),
          v.size() * sizeof(uint16_t)};
}

void BindFor16Span(LSTableColumnBlock* col) noexcept {
  if (!col->for16_codes.empty()) {
    col->for_bytes = For16Bytes(col->for16_codes);
  }
}

Value MakeVarCharView(std::string_view sv) noexcept {
  Value v;
  v.type = ValueType::kVarChar;
  v.value.varchar_value = sv;
  return v;
}

void ComputeCodesFollowStringOrder(LSTableColumnDictionary* dict) {
  dict->codes_follow_string_order =
      std::adjacent_find(dict->entries.begin(), dict->entries.end(),
                         [](const auto& a, const auto& b) {
                           return CompareVarCharForOrderBy(a, b, false) >= 0;
                         }) == dict->entries.end();
}

void InitStoreMetaVectors(LSTableStore* store, size_t col_count) {
  store->column_has_null.assign(col_count, 0);
  store->column_is_monotonic.assign(col_count, 0);
  store->column_is_unique_nonnull.assign(col_count, 0);
  store->column_is_identity_1_to_n.assign(col_count, 0);
  store->column_min_int.assign(col_count, std::numeric_limits<int64_t>::max());
  store->column_max_int.assign(col_count, std::numeric_limits<int64_t>::min());
}

void SetupProjectionOffsets(size_t col_count, const auto& has_col_fn,
                            std::vector<uint8_t>* loaded,
                            std::vector<size_t>* offsets) {
  loaded->assign(col_count, 0);
  offsets->assign(col_count, SIZE_MAX);
  size_t off = 0;
  for (size_t c = 0; c < col_count; ++c) {
    if (has_col_fn(c)) {
      (*loaded)[c] = 1;
      (*offsets)[c] = off++;
    }
  }
}

// Storage is always big-endian; serdes.hpp handles byte order.
std::optional<Schema> ConvertToLSTableSchema(const Schema& schema) {
  if (schema.ColumnCount() == 0) {
    return std::nullopt;
  }
  std::vector<Column> cols;
  cols.reserve(schema.ColumnCount() + 1);
  // Prepend synthetic unique rowid PK so MemTable/SortedRun keeps duplicate
  // rows in physical order without key collisions.
  cols.emplace_back(ColumnName("__rowid"), ValueType::kInt64,
                    Constraint(Constraint::kPrimaryKey));
  for (slot_t i = 0; i < schema.ColumnCount(); ++i) {
    const Column& c = schema.GetColumn(i);
    const ValueType vt = IsIntOrDate(c.Type()) ? ValueType::kInt64 : c.Type();
    const bool is_dec =
        ClassifyLSTableDecimal(c).kind != LSTableDecimalKind::kNone;
    if (vt != ValueType::kInt64 && vt != ValueType::kDouble &&
        !IsByteStringType(vt) && !IsTimestampType(vt) && !is_dec) {
      return std::nullopt;
    }
    ColumnName name(std::string(c.Name().name));
    // The numeric lanes use the storage type. String and NUMERIC lanes retain
    // their declared metadata even when the entire column is NULL.
    if (IsByteStringType(vt) || is_dec)
      cols.push_back(c.Projected(std::move(name)));
    else
      cols.emplace_back(std::move(name), vt);
  }
  return Schema(std::string(schema.Name()), std::move(cols));
}

bool ReadVarCharField(const char** cursor, const char* end,
                      std::string_view* out) {
  if (static_cast<size_t>(end - *cursor) < sizeof(bin_size_t)) {
    return false;
  }
  bin_size_t length = 0;
  *cursor += DeserializeSlot(*cursor, &length);
  if (std::cmp_less(end - *cursor, length)) {
    return false;
  }
  *out = std::string_view(*cursor, length);
  *cursor += length;
  return true;
}

bool DecodeRowImageIntoBlock(std::string_view image, slot_t slot_id,
                             const Schema& schema,
                             std::vector<std::vector<int64_t>>& integer_columns,
                             const std::vector<uint8_t>& loaded_columns,
                             LSTablePageBlock* block) {
  constexpr slot_t kNullBitmapFlag = slot_t{1} << 15;
  if (image.size() < sizeof(slot_t) || Row::HasOutOfLineRefs(image)) {
    return false;
  }
  const char* cursor = image.data();
  const char* const end = image.data() + image.size();
  slot_t encoded_count = 0;
  cursor += DeserializeSlot(cursor, &encoded_count);
  const bool has_null = (encoded_count & kNullBitmapFlag) != 0;
  const auto stored_count =
      static_cast<slot_t>(encoded_count & ~kNullBitmapFlag);
  if (stored_count != schema.ColumnCount()) {
    return false;
  }
  const char* bitmap = nullptr;
  if (has_null) {
    const size_t bitmap_bytes = (stored_count + 7) / 8;
    if (std::cmp_less(end - cursor, bitmap_bytes)) {
      return false;
    }
    bitmap = cursor;
    cursor += bitmap_bytes;
  }
  const uint32_t row_idx = block->row_count;
  for (slot_t i = 0; i < stored_count; ++i) {
    const bool is_null =
        has_null && (bitmap[i / 8] & static_cast<char>(1U << (i % 8))) != 0;
    if (!loaded_columns.empty() && loaded_columns[i] == 0) {
      if (!is_null) {
        if (IsByteStringType(schema.GetColumn(i).Type())) {
          std::string_view skipped;
          if (!ReadVarCharField(&cursor, end, &skipped)) {
            return false;
          }
        } else {
          const ValueType skip_vt = schema.GetColumn(i).Type();
          const size_t skip =
              IsTimestampType(skip_vt)         ? kTimestampSerializedSize
              : skip_vt == ValueType::kNumeric ? Numeric128::kSerializedSize
                                               : sizeof(uint64_t);
          if (static_cast<size_t>(end - cursor) < skip) {
            return false;
          }
          cursor += skip;
        }
      }
      continue;
    }
    LSTableColumnBlock& col = block->columns[i];
    if (is_null) {
      if (!col.has_null) {
        col.has_null = true;
        col.nulls.resize(row_idx, 0);
      }
      col.nulls.push_back(1);
      block->has_any_null = true;
      if (IsByteStringType(col.type)) {
        col.varchar_ends.push_back(
            static_cast<uint32_t>(col.varchar_bytes.size()));
      } else if (IsTimestampType(col.type)) {
        col.timestamps.push_back(TimestampValue{});
      } else if (col.decimal_kind == LSTableDecimalKind::kDec128) {
        col.decimals128.push_back(LSTableDecimal128{});
      } else {
        integer_columns[i].push_back(0);
      }
      continue;
    }
    if (col.has_null) {
      col.nulls.push_back(0);
    }
    if (IsByteStringType(col.type)) {
      std::string_view sv;
      if (!ReadVarCharField(&cursor, end, &sv)) {
        return false;
      }
      col.varchar_bytes.insert(col.varchar_bytes.end(), sv.begin(), sv.end());
      col.varchar_ends.push_back(
          static_cast<uint32_t>(col.varchar_bytes.size()));
    } else if (IsTimestampType(col.type)) {
      if (static_cast<size_t>(end - cursor) < kTimestampSerializedSize) {
        return false;
      }
      int64_t sec = 0;
      uint32_t raw_ns = 0;
      const size_t n1 = DeserializeInteger(cursor, &sec);
      const size_t n2 = DeserializeU32(cursor + n1, &raw_ns);
      cursor += n1 + n2;
      if (raw_ns >= static_cast<uint32_t>(kNanosPerSecond)) {
        return false;
      }
      const TimestampValue ts{
          .seconds = sec, .nanos = static_cast<int32_t>(raw_ns), .reserved = 0};
      if (!ts.IsValid()) {
        return false;
      }
      col.timestamps.push_back(ts);
    } else if (col.type == ValueType::kNumeric) {
      if (col.decimal_kind == LSTableDecimalKind::kNone ||
          static_cast<size_t>(end - cursor) < Numeric128::kSerializedSize) {
        return false;
      }
      const auto num_or = Numeric128::TryDeserialize(
          std::string_view(cursor, Numeric128::kSerializedSize));
      cursor += Numeric128::kSerializedSize;
      if (!num_or.HasValue() || num_or.Value().Scale() != col.decimal_scale) {
        return false;
      }
      if (col.decimal_kind == LSTableDecimalKind::kDec64) {
        int64_t unscaled = 0;
        if (!FitsLSTableDecimal64(num_or.Value(), &unscaled)) {
          return false;
        }
        integer_columns[i].push_back(unscaled);
      } else {
        const LSTableDecimal128 bits =
            LSTableDecimal128::FromNumeric(num_or.Value());
        if (!IsValidLSTableDecimal128(bits)) {
          return false;
        }
        col.decimals128.push_back(bits);
      }
    } else if (IsScalar64Type(col.type)) {
      if (static_cast<size_t>(end - cursor) < sizeof(uint64_t)) {
        return false;
      }
      uint64_t bits = 0;
      std::memcpy(&bits, cursor, sizeof(bits));
      cursor += sizeof(bits);
      const auto val = static_cast<int64_t>(TINYLAMB_BSWAP64(bits));
      if (col.type == ValueType::kTime && !IsValidTimeNanos(val)) {
        return false;
      }
      integer_columns[i].push_back(val);
      if (IsIntOrDate(col.type)) {
        UpdateMinMax(&col.has_min_max, &col.min_int, &col.max_int, val);
      } else if (const auto d = std::bit_cast<double>(val); std::isnan(d)) {
        col.has_nan = true;
      } else {
        UpdateMinMax(&col.has_double_min_max, &col.min_double, &col.max_double,
                     d);
      }
    } else {
      return false;
    }
  }
  block->slots.push_back(slot_id);
  ++block->row_count;
  return true;
}

template <typename Map>
bool ReserveFlatMapForCount(Map* map, size_t count, ProcessMemoryCharge* charge,
                            size_t* charged_bytes) {
  if (count == 0) {
    return true;
  }
  constexpr size_t kMaxCap = size_t{1} << (sizeof(size_t) * 8 - 1);
  constexpr size_t kSlotBytes =
      sizeof(uint8_t) + sizeof(typename Map::value_type);
  if (count > (kMaxCap / 4) * 3) {
    return false;
  }
  const size_t want_cap =
      std::bit_ceil(std::max<size_t>(16, (count * 4 + 2) / 3));
  if (want_cap <= map->capacity()) {
    return true;
  }
  if (want_cap > std::numeric_limits<size_t>::max() / kSlotBytes ||
      !charge->TryAdd(want_cap * kSlotBytes)) {
    return false;
  }
  const size_t new_bytes = want_cap * kSlotBytes;
  map->reserve(count);
  if (*charged_bytes > 0) {
    charge->Release(*charged_bytes);
  }
  const size_t actual = map->MemoryBytes();
  if (actual < new_bytes) {
    charge->Release(new_bytes - actual);
  }
  *charged_bytes = actual;
  return true;
}

template <typename Map, typename Key>
bool TryEmplaceFlatMapKey(Map* map, const Key& key, ProcessMemoryCharge* charge,
                          size_t* charged_bytes, size_t max_map_bytes,
                          bool* inserted) {
  *inserted = false;
  if (map->capacity() != 0 && (map->size() + 1) * 4 <= map->capacity() * 3) {
    *inserted = map->try_emplace(key, 0).second;
    return true;
  }
  if (map->contains(key)) {
    return true;
  }
  constexpr size_t kSlotBytes =
      sizeof(uint8_t) + sizeof(typename Map::value_type);
  const size_t old_cap = map->capacity();
  if (old_cap > std::numeric_limits<size_t>::max() / 2) {
    return false;
  }
  const size_t next_cap = old_cap == 0 ? 16 : old_cap * 2;
  if (next_cap > std::numeric_limits<size_t>::max() / kSlotBytes ||
      next_cap * kSlotBytes > max_map_bytes ||
      !ReserveFlatMapForCount(map, (next_cap / 4) * 3, charge, charged_bytes)) {
    return false;
  }
  *inserted = map->try_emplace(key, 0).second;
  return true;
}

inline void WriteWideCodeBit(uint8_t* wide_codes, size_t row_idx, uint8_t bits,
                             uint32_t code) noexcept {
  const size_t bit = row_idx * bits;
  auto* output = wide_codes + (bit / 8);
  uint64_t word = 0;
  std::memcpy(&word, output, sizeof(word));
  word = htole64(le64toh(word) | (static_cast<uint64_t>(code) << (bit % 8)));
  std::memcpy(output, &word, sizeof(word));
}

template <typename CodeAtFn>
bool EncodeWideCodeStream(LSTableStore* store, slot_t column_index,
                          size_t dict_size, uint64_t dict_payload_bytes,
                          uint64_t source_bytes, size_t* remaining_bytes,
                          size_t* summary_budget,
                          ProcessMemoryCharge* scratch_charge, bool is_varchar,
                          CodeAtFn&& code_at, auto&& init_dict_entries) {
  const uint8_t width = dict_size < UINT16_MAX ? 2 : 4;
  const auto bits = static_cast<uint8_t>(std::bit_width(dict_size));
  if (bits > 0 &&
      store->total_rows > (std::numeric_limits<uint64_t>::max() - 64) / bits) {
    return false;
  }
  const uint64_t stream_bytes = ((store->total_rows * bits + 7) / 8) + 7;
  if (stream_bytes > std::numeric_limits<size_t>::max() - dict_payload_bytes) {
    return false;
  }
  const uint64_t total_bytes = dict_payload_bytes + stream_bytes;
  if ((is_varchar ? (total_bytes >= source_bytes)
                  : (total_bytes > *remaining_bytes ||
                     total_bytes > source_bytes - (source_bytes / 5))) ||
      !scratch_charge->TryAdd(static_cast<size_t>(total_bytes))) {
    return false;
  }
  auto& dictionary = store->dictionaries[column_index];
  bool keep_summary = false;
  try {
    if (!init_dict_entries(dictionary)) {
      return false;
    }
    dictionary.wide_code_bytes = width;
    dictionary.packed_code_bits = bits;
    dictionary.packed_code_count = static_cast<size_t>(store->total_rows);
    dictionary.wide_codes.resize(static_cast<size_t>(stream_bytes), 0);
    const uint64_t sum_bytes =
        (dict_size + 1) *
        (sizeof(int64_t) + sizeof(uint64_t) + sizeof(uint32_t));
    keep_summary = store->total_rows <= static_cast<uint64_t>(INT64_MAX) &&
                   sum_bytes <= *summary_budget &&
                   sum_bytes < source_bytes - total_bytes &&
                   scratch_charge->TryAdd(static_cast<size_t>(sum_bytes));
    if (keep_summary) {
      dictionary.code_counts.resize(dict_size + 1, 0);
      dictionary.code_first_row.resize(dict_size + 1, UINT64_MAX);
      dictionary.encounter_codes.reserve(dict_size + 1);
      *summary_budget -= sum_bytes;
    }
  } catch (const std::bad_alloc&) {
    dictionary = LSTableColumnDictionary{};
    return false;
  }
  size_t row_offset = 0;
  for (auto& block : store->blocks) {
    auto& column = block.columns[column_index];
    for (uint32_t r = 0; r < block.row_count; ++r) {
      const bool is_null = column.IsNull(r);
      const uint32_t code =
          is_null ? static_cast<uint32_t>(dict_size) : code_at(column, r);
      if (keep_summary && dictionary.code_counts[code]++ == 0) {
        dictionary.code_first_row[code] = row_offset + r;
        dictionary.encounter_codes.push_back(code);
      }
      if (is_varchar && !is_null) {
        column.has_code_min_max = true;
        column.min_code = std::min(column.min_code, code);
        column.max_code = std::max(column.max_code, code);
      }
      WriteWideCodeBit(dictionary.wide_codes.data(), row_offset + r, bits,
                       code);
    }
    column.wide_code_begin = row_offset;
    column.wide_code_count = block.row_count;
    column.dict = &dictionary;
    if (is_varchar) {
      std::vector<uint8_t>().swap(column.varchar_bytes);
      std::vector<uint32_t>().swap(column.varchar_ends);
      column.all_single_byte_varchar = false;
    }
    row_offset += block.row_count;
  }
  if (!is_varchar && remaining_bytes != nullptr) {
    *remaining_bytes -= static_cast<size_t>(total_bytes);
  }
  return true;
}

void BuildWideStringDictionary(LSTableStore* store, slot_t column_index,
                               size_t* summary_budget) {
  ProcessMemoryCharge scratch_charge(MemoryPoolKind::kColumnar);
  FlatHashMap<std::string_view, uint32_t> codes;
  size_t codes_bytes = 0, dictionary_bytes = 0, source_bytes = 0;
  for (const auto& block : store->blocks) {
    const auto& col = block.columns[column_index];
    source_bytes +=
        col.varchar_bytes.size() + (col.varchar_ends.size() * sizeof(uint32_t));
  }
  for (const auto& block : store->blocks) {
    const auto& col = block.columns[column_index];
    for (uint32_t r = 0; r < block.row_count; ++r) {
      if (col.IsNull(r)) {
        continue;
      }
      const auto value = col.VarcharAt(r);
      bool inserted = false;
      if (!TryEmplaceFlatMapKey(&codes, value, &scratch_charge, &codes_bytes,
                                std::numeric_limits<size_t>::max(),
                                &inserted)) {
        return;
      }
      if (inserted) {
        const size_t need =
            sizeof(std::string) + value.size() + (value.size() > 15 ? 1 : 0);
        if (value.size() > source_bytes ||
            sizeof(std::string) > source_bytes - value.size() ||
            dictionary_bytes > source_bytes - need ||
            codes.size() >= UINT32_MAX) {
          return;
        }
        dictionary_bytes += need;
      }
    }
  }
  if (codes.empty()) {
    return;
  }
  EncodeWideCodeStream(
      store, column_index, codes.size(), dictionary_bytes, source_bytes,
      nullptr, summary_budget, &scratch_charge, /*is_varchar=*/true,
      [&](const LSTableColumnBlock& c, uint32_t r) {
        return codes.at(c.VarcharAt(r));
      },
      [&](LSTableColumnDictionary& dictionary) {
        dictionary.entries.reserve(codes.size());
        for (const auto& [value, unused] : codes) {
          dictionary.entries.emplace_back(value);
        }
        std::ranges::sort(dictionary.entries);
        ComputeCodesFollowStringOrder(&dictionary);
        const auto& entries = dictionary.entries;
        auto hash_fn = [&entries](uint32_t code) {
          return static_cast<uint64_t>(
              std::hash<Value>()(MakeVarCharView(entries[code])));
        };
        auto eq_fn = [&entries](uint32_t l, uint32_t r) {
          return MakeVarCharView(entries[l]) == MakeVarCharView(entries[r]);
        };
        dictionary.bytewise_equality = false;
        FlatHashMap<uint32_t, uint8_t, decltype(hash_fn), decltype(eq_fn)>
            peers(0, hash_fn, eq_fn);
        size_t peers_bytes = 0;
        if (ReserveFlatMapForCount(&peers, entries.size(), &scratch_charge,
                                   &peers_bytes)) {
          dictionary.bytewise_equality = true;
          for (size_t i = 0; i < entries.size(); ++i) {
            if (!peers.try_emplace(static_cast<uint32_t>(i), 0).second) {
              dictionary.bytewise_equality = false;
              break;
            }
          }
        }
        peers.clear();
        peers.shrink_to_fit();
        scratch_charge.Release(peers_bytes);
        codes.clear();
        for (size_t i = 0; i < entries.size(); ++i) {
          codes.emplace(entries[i], static_cast<uint32_t>(i));
        }
        return true;
      });
}

void AllocateNarrowCodes(LSTableStore& store, slot_t column) {
  auto& codes = store.dictionaries[column].narrow_codes;
  codes.resize(static_cast<size_t>(store.total_rows));
  size_t begin = 0;
  for (auto& block : store.blocks) {
    auto& encoded = block.columns[column];
    encoded.dict_codes =
        std::span<const uint8_t>(codes).subspan(begin, block.row_count);
    encoded.wide_code_begin = begin;
    encoded.wide_code_count = block.row_count;
    begin += block.row_count;
  }
}

bool ProveIntegerUniqueness(const LSTableStore& store, slot_t column) {
  if (store.total_rows == 0 || store.blocks.empty()) {
    return false;
  }
  ProcessMemoryCharge ptr_charge(MemoryPoolKind::kColumnar);
  const size_t meta_bytes =
      store.blocks.size() *
      (sizeof(const LSTableColumnBlock*) + sizeof(uint32_t));
  if (!ptr_charge.TryAdd(meta_bytes)) {
    return false;
  }
  try {
    std::vector<const LSTableColumnBlock*> ptrs;
    std::vector<uint32_t> counts;
    ptrs.reserve(store.blocks.size());
    counts.reserve(store.blocks.size());
    for (const auto& block : store.blocks) {
      if (!block.columns.Contains(column)) {
        return false;
      }
      ptrs.push_back(&block.columns[column]);
      counts.push_back(block.row_count);
    }
    return ProveInt64BlocksUnique(store.total_rows, ptrs, counts);
  } catch (const std::bad_alloc&) {
    return false;
  }
}

void BuildWideIntegerDictionary(LSTableStore* store, slot_t column_index,
                                ValueType type, size_t* remaining_bytes,
                                size_t* summary_budget) {
  ProcessMemoryCharge scratch_charge(MemoryPoolKind::kColumnar);
  FlatHashMap<int64_t, uint32_t> codes;
  size_t codes_bytes = 0;
  for (const auto& block : store->blocks) {
    const auto& column = block.columns[column_index];
    for (size_t row = 0; row < block.row_count; ++row) {
      if (!column.IsNull(row)) {
        bool inserted = false;
        if (!TryEmplaceFlatMapKey(&codes, column.int_cells[row],
                                  &scratch_charge, &codes_bytes,
                                  *remaining_bytes, &inserted)) {
          return;
        }
        if (inserted && (codes.size() >= UINT32_MAX ||
                         codes.size() > *remaining_bytes / sizeof(int64_t))) {
          return;
        }
      }
    }
  }
  if (codes.empty()) {
    return;
  }
  if (codes.size() == store->total_rows) {
    store->column_is_unique_nonnull[column_index] = 1;
  }
  EncodeWideCodeStream(
      store, column_index, codes.size(), codes.size() * sizeof(int64_t),
      store->total_rows * sizeof(int64_t), remaining_bytes, summary_budget,
      &scratch_charge, /*is_varchar=*/false,
      [&](const LSTableColumnBlock& c, uint32_t r) {
        return codes.at(c.int_cells[r]);
      },
      [&](LSTableColumnDictionary& dictionary) {
        dictionary.value_type = type;
        dictionary.int_entries.reserve(codes.size());
        for (const auto& [value, unused] : codes) {
          dictionary.int_entries.push_back(value);
        }
        std::ranges::sort(dictionary.int_entries);
        for (size_t code = 0; code < dictionary.int_entries.size(); ++code) {
          codes[dictionary.int_entries[code]] = static_cast<uint32_t>(code);
        }
        return true;
      });
}

size_t ColumnarPoolCap() {
  const auto& budget = ProcessMemoryBudget::Global();
  return std::min(budget.ColumnarPoolLimit(),
                  budget.EffectivePoolMaxBytes(MemoryPoolKind::kColumnar));
}

uint64_t EffectiveBuildByteLimit(uint64_t requested_max_bytes) {
  if (requested_max_bytes != LSTableStore::kBuildByteLimit) {
    return requested_max_bytes;
  }
  const uint64_t pool_cap =
      std::max<uint64_t>(uint64_t{1} << 20, ColumnarPoolCap() / 2);
  return std::min<uint64_t>(requested_max_bytes, pool_cap);
}

size_t EstimateDictionaryBytes(const LSTableColumnDictionary& dict) noexcept {
  size_t bytes = dict.narrow_codes.size() + dict.wide_codes.size() +
                 (dict.code_counts.size() * sizeof(int64_t)) +
                 (dict.code_first_row.size() * sizeof(uint64_t)) +
                 (dict.encounter_codes.size() * sizeof(uint32_t)) +
                 (dict.int_entries.size() * sizeof(int64_t)) +
                 (dict.double_entries.size() * sizeof(double));
  for (const std::string& entry : dict.entries) {
    bytes += sizeof(std::string) + entry.size();
  }
  return bytes;
}

size_t EstimateSecondaryStoreBytes(const LSTableStore& store,
                                   const Schema& schema) noexcept {
  size_t bytes = 0;
  for (const LSTableColumnDictionary& dict : store.dictionaries) {
    bytes += EstimateDictionaryBytes(dict);
  }
  for (const LSTablePageBlock& blk : store.blocks) {
    for (slot_t c = 0; c < schema.ColumnCount(); ++c) {
      if (store.HasColumn(c)) {
        bytes += blk.columns[c].for16_codes.size() * sizeof(uint16_t);
      }
    }
  }
  for (const auto& membership : store.integer_membership) {
    if (membership) {
      bytes += membership->Words().size() * sizeof(uint64_t);
    }
  }
  return bytes;
}

bool CanonicalizeProjection(const std::vector<slot_t>& projection,
                            slot_t col_count, std::vector<uint32_t>* out) {
  out->clear();
  out->reserve(projection.size());
  for (const slot_t c : projection) {
    if (c >= col_count) {
      return false;
    }
    out->push_back(static_cast<uint32_t>(c));
  }
  std::ranges::sort(*out);
  const auto dup = std::ranges::unique(*out);
  out->erase(dup.begin(), dup.end());
  return true;
}

LSTableColumnDictionary MakeDictionaryView(const LSTableColumnDictionary& src) {
  LSTableColumnDictionary out;
  out.dict_id = src.dict_id;
  out.active = src.active;
  out.wide_code_bytes = src.wide_code_bytes;
  out.packed_code_bits = src.packed_code_bits;
  out.bytewise_equality = src.bytewise_equality;
  out.codes_follow_string_order = src.codes_follow_string_order;
  out.all_single_byte = src.all_single_byte;
  out.ascii_only = src.ascii_only;
  out.value_type = src.value_type;
  out.all_canonical_utc_timestamps = src.all_canonical_utc_timestamps;
  out.packed_code_count = src.packed_code_count;
  out.single_byte_chars = src.single_byte_chars;
  out.narrow_codes_view = src.NarrowCodes();
  out.wide_codes_view = src.WideCodes();
  out.int_entries_view = src.IntEntries();
  out.double_entries_view = src.DoubleEntries();
  out.flat_str_offsets = src.flat_str_offsets;
  out.flat_str_bytes = src.flat_str_bytes;
  out.utc_minute_of_hour_view = src.utc_minute_of_hour_view;
  out.utc_minute_bucket_view = src.utc_minute_bucket_view;
  out.utc_minute_exemplar_code_view = src.utc_minute_exemplar_code_view;
  out.entries = src.entries;
  out.code_counts = src.code_counts;
  out.code_first_row = src.code_first_row;
  out.encounter_codes = src.encounter_codes;
  if (src.shared_entries != nullptr) {
    out.shared_entries = src.shared_entries;
  } else {
    out.PopulateSharedEntries();
  }
  return out;
}

std::shared_ptr<ProcessMemoryCharge> SplitColumnarCharge(
    const std::shared_ptr<ProcessMemoryCharge>& from, size_t bytes) {
  auto to = std::make_shared<ProcessMemoryCharge>(MemoryPoolKind::kColumnar);
  if (bytes > 0 && from != nullptr) {
    (void)from->TransferTo(*to, bytes);
  }
  return to;
}

void ExtractColumnsFromStore(
    LSTableStore& src, const Table& table, uint64_t generation,
    const std::vector<slot_t>& cols,
    std::shared_ptr<const LSTableBlockLayout>* layout_io,
    ColEntryVec* cols_io) {
  const Schema& schema = table.GetSchema();
  const size_t nblocks = src.blocks.size();
  if (!*layout_io || (*layout_io)->first_pid != src.first_pid ||
      (*layout_io)->uncommitted_owner_txn != src.uncommitted_owner_txn ||
      (*layout_io)->generation != generation ||
      (*layout_io)->total_rows != src.total_rows) {
    auto layout = std::make_shared<LSTableBlockLayout>();
    layout->generation = generation;
    layout->first_pid = src.first_pid;
    layout->uncommitted_owner_txn = src.uncommitted_owner_txn;
    layout->total_rows = src.total_rows;
    layout->lstable_schema = src.lstable_schema;
    layout->has_unsigned_column = src.has_unsigned_column;
    layout->is_persistent_tlcs = src.is_persistent_tlcs;
    layout->page_ids = std::move(src.page_ids);
    layout->flat_page_to_block = std::move(src.flat_page_to_block);
    layout->page_to_block = std::move(src.page_to_block);
    layout->block_row_counts.reserve(nblocks);
    layout->block_page_lsns.reserve(nblocks);
    layout->block_identity_slots.reserve(nblocks);
    const bool any_non_identity = std::ranges::any_of(
        src.blocks, [](const auto& blk) { return !blk.identity_slots; });
    if (any_non_identity) {
      layout->block_slots.resize(nblocks);
    }
    size_t layout_bytes =
        sizeof(LSTableBlockLayout) +
        (layout->page_ids.size() * sizeof(page_id_t)) +
        (layout->flat_page_to_block.size() * sizeof(uint32_t)) +
        (layout->page_to_block.size() * 32ULL) +
        (nblocks * (sizeof(uint32_t) + sizeof(lsn_t) + sizeof(uint8_t)));
    for (size_t bi = 0; bi < nblocks; ++bi) {
      LSTablePageBlock& blk = src.blocks[bi];
      layout->block_row_counts.push_back(blk.row_count);
      layout->block_page_lsns.push_back(blk.page_lsn);
      layout->block_identity_slots.push_back(blk.identity_slots ? 1 : 0);
      if (any_non_identity && !blk.identity_slots) {
        layout_bytes += blk.slots.size() * sizeof(slot_t);
        layout->block_slots[bi] = std::move(blk.slots);
      }
    }
    layout->memory_charge =
        SplitColumnarCharge(src.memory_charge, layout_bytes);
    *layout_io = std::move(layout);
    table.RefillLSTableBlockLayout(generation, *layout_io);
  }

  for (const slot_t c : cols) {
    if (c >= schema.ColumnCount() || !src.HasColumn(c)) {
      continue;
    }
    const auto flag = [c](const auto& v) { return c < v.size() && v[c] != 0; };
    const auto take = [c](auto& v, auto* dst) {
      if (c < v.size()) {
        *dst = std::move(v[c]);
      }
    };
    auto entry = std::make_shared<LSTableColumnCacheEntry>();
    entry->generation = generation;
    entry->col_index = c;
    entry->type = schema.GetColumn(c).Type();
    entry->is_unsigned = schema.GetColumn(c).IsUnsigned();
    const LSTableDecimalSpec dec_spec =
        ClassifyLSTableDecimal(schema.GetColumn(c));
    entry->decimal_kind = dec_spec.kind;
    entry->decimal_scale = dec_spec.scale;
    entry->has_null = flag(src.column_has_null);
    entry->is_monotonic = flag(src.column_is_monotonic);
    entry->is_unique_nonnull = flag(src.column_is_unique_nonnull);
    entry->is_identity_1_to_n = flag(src.column_is_identity_1_to_n);
    take(src.column_min_int, &entry->min_int);
    take(src.column_max_int, &entry->max_int);
    take(src.integer_columns, &entry->integer_column);
    take(src.dictionaries, &entry->dictionary);
    take(src.integer_membership, &entry->integer_membership);

    entry->blocks.resize(nblocks);
    size_t col_bytes =
        sizeof(LSTableColumnCacheEntry) +
        (nblocks * sizeof(LSTableColumnBlock)) +
        (entry->integer_column.size() * sizeof(int64_t)) +
        EstimateDictionaryBytes(entry->dictionary) +
        (entry->integer_membership
             ? entry->integer_membership->Words().size() * sizeof(uint64_t)
             : 0);
    size_t row_base = 0;
    const auto narrow_span = entry->dictionary.NarrowCodes();
    for (size_t bi = 0; bi < nblocks; ++bi) {
      const uint32_t rc = src.blocks[bi].row_count;
      LSTableColumnBlock& col = entry->blocks[bi];
      col = std::move(src.blocks[bi].columns[c]);
      if (col.dict != nullptr) {
        col.dict = &entry->dictionary;
      }
      if (entry->dictionary.active && !col.dict_codes.empty() &&
          row_base + rc <= narrow_span.size()) {
        col.dict_codes = narrow_span.subspan(row_base, rc);
      }
      if (!entry->integer_column.empty() &&
          row_base + rc <= entry->integer_column.size()) {
        col.int_cells = std::span<const int64_t>(entry->integer_column)
                            .subspan(row_base, rc);
      }
      BindFor16Span(&col);
      col_bytes +=
          col.nulls.size() + (col.timestamps.size() * sizeof(TimestampValue)) +
          (col.decimals128.size() * sizeof(LSTableDecimal128)) +
          col.varchar_bytes.size() +
          (col.varchar_ends.size() * sizeof(uint32_t)) +
          (col.for16_codes.size() * sizeof(uint16_t)) +
          (col.pax_native != nullptr ? col.pax_native->EncodedBytes() : 0);
      row_base += rc;
    }

    entry->estimated_bytes = col_bytes;
    entry->memory_charge = SplitColumnarCharge(src.memory_charge, col_bytes);
    table.RefillCachedLSTableColumn(c, generation, col_bytes, entry);
    if (c < cols_io->size()) {
      (*cols_io)[c] = std::move(entry);
    }
  }
}

}  // namespace

bool LSTablePageBlock::MatchesZoneMaps(
    const std::vector<IntegerPeekCompare>* peek_compares,
    const RuntimeFilterGroup* runtime_filter,
    std::optional<slot_t> runtime_filter_column,
    std::span<const std::pair<slot_t, const RuntimeFilterGroup*>>
        extra_runtime_filters) const noexcept {
  if (row_count == 0) {
    return false;
  }
  if (peek_compares != nullptr) {
    for (const IntegerPeekCompare& cmp : *peek_compares) {
      if (!columns.Contains(cmp.column)) {
        continue;
      }
      const LSTableColumnBlock& col = columns[cmp.column];
      if (!IsIntOrDate(col.type)) {
        return false;
      }
      if (col.is_unsigned) {
        continue;
      }
      if (!col.has_min_max) {
        return false;
      }
      const bool reject =
          (cmp.op == BinaryOperation::kEquals &&
           (cmp.constant < col.min_int || cmp.constant > col.max_int)) ||
          (cmp.op == BinaryOperation::kNotEquals &&
           col.min_int == cmp.constant && col.max_int == cmp.constant) ||
          (cmp.op == BinaryOperation::kLessThan &&
           col.min_int >= cmp.constant) ||
          (cmp.op == BinaryOperation::kLessThanEquals &&
           col.min_int > cmp.constant) ||
          (cmp.op == BinaryOperation::kGreaterThan &&
           col.max_int <= cmp.constant) ||
          (cmp.op == BinaryOperation::kGreaterThanEquals &&
           col.max_int < cmp.constant);
      if (reject) {
        return false;
      }
    }
  }
  const auto rf_matches_block = [&](slot_t col_id,
                                    const RuntimeFilterGroup* rf) -> bool {
    if (rf == nullptr || !columns.Contains(col_id)) {
      return rf == nullptr || !rf->RejectsAll();
    }
    if (rf->RejectsAll()) {
      return false;
    }
    const LSTableColumnBlock& col = columns[col_id];
    if (IsIntOrDate(col.type) && !col.is_unsigned) {
      return col.has_min_max && !rf->RejectRange(col.min_int, col.max_int);
    }
    return true;
  };
  if (runtime_filter_column.has_value() &&
      !rf_matches_block(*runtime_filter_column, runtime_filter)) {
    return false;
  }
  return std::ranges::all_of(extra_runtime_filters, [&](const auto& entry) {
    return rf_matches_block(entry.first, entry.second);
  });
}

bool LSTableStore::SupportsSchema(const Schema& schema) noexcept {
  if (schema.ColumnCount() == 0) {
    return false;
  }
  for (slot_t i = 0; i < schema.ColumnCount(); ++i) {
    const Column& c = schema.GetColumn(i);
    if (c.IsVector() ||
        (!IsScalar64Type(c.Type()) && !IsTimestampType(c.Type()) &&
         !IsByteStringType(c.Type()) &&
         ClassifyLSTableDecimal(c).kind == LSTableDecimalKind::kNone)) {
      return false;
    }
  }
  return true;
}

std::array<uint64_t, kPaxSchemeCount> LSTableStore::PaxNativeSchemeCounts()
    const noexcept {
  std::array<uint64_t, kPaxSchemeCount> counts{};
  for (const LSTablePageBlock& blk : blocks) {
    for (size_t c = 0; c < blk.columns.size(); ++c) {
      if (!blk.columns.Contains(c) || blk.columns[c].pax_native == nullptr) {
        continue;
      }
      for (const PaxNativeSubRegion& sub : blk.columns[c].pax_native->subs) {
        if (static_cast<size_t>(sub.scheme) < kPaxSchemeCount) {
          ++counts[static_cast<size_t>(sub.scheme)];
        }
      }
    }
  }
  return counts;
}

namespace {

constexpr size_t kStreamDictSlotCount = 512;
constexpr size_t kStreamDictSlotMask = kStreamDictSlotCount - 1;

struct StreamDictSlot {
  uint64_t hash{0};
  uint32_t entry_idx{0};
};

struct StreamVarCharDict {
  bool active{false};
  bool viable{false};
  bool all_blocks_single_byte{true};
  std::vector<std::string> entries;
  std::array<StreamDictSlot, kStreamDictSlotCount> slots{};
  std::vector<std::vector<uint8_t>> block_codes;
  size_t precharged_code_bytes{0};

  void ReleaseAndClear(ProcessMemoryCharge* charge) {
    if (precharged_code_bytes > 0 && charge != nullptr) {
      charge->Release(precharged_code_bytes);
      precharged_code_bytes = 0;
    }
    std::vector<std::vector<uint8_t>>().swap(block_codes);
    std::vector<std::string>().swap(entries);
  }

  bool TryEncodeBlock(LSTableColumnBlock* col, uint32_t row_count,
                      size_t* extra_code_bytes) {
    std::vector<uint8_t> codes(row_count, LSTableColumnDictionary::kNullCode);
    std::string_view prev_sv;
    uint8_t prev_code = 0;
    bool have_prev = false;
    for (uint32_t r = 0; r < row_count; ++r) {
      if (col->IsNull(r)) {
        all_blocks_single_byte = false;
        continue;
      }
      const std::string_view sv = col->VarcharAt(r);
      if (have_prev && sv == prev_sv) {
        codes[r] = prev_code;
        continue;
      }
      const uint64_t raw_h = HashBytes64(sv);
      const uint64_t h = raw_h == 0 ? 1ULL : raw_h;
      size_t slot = static_cast<size_t>(h) & kStreamDictSlotMask;
      while (slots[slot].hash != 0 &&
             (slots[slot].hash != h || entries[slots[slot].entry_idx] != sv)) {
        slot = (slot + 1) & kStreamDictSlotMask;
      }
      if (slots[slot].hash == 0) {
        if (entries.size() >= LSTableColumnDictionary::kMaxEntries) {
          return false;
        }
        slots[slot] = {.hash = h,
                       .entry_idx = static_cast<uint32_t>(entries.size())};
        entries.emplace_back(sv);
      }
      prev_code = static_cast<uint8_t>(slots[slot].entry_idx);
      codes[r] = prev_code;
      prev_sv = entries[prev_code];
      have_prev = true;
    }
    if (row_count > 0 && !col->all_single_byte_varchar) {
      all_blocks_single_byte = false;
      std::vector<uint8_t>().swap(col->varchar_bytes);
    }
    std::vector<uint32_t>().swap(col->varchar_ends);
    *extra_code_bytes += codes.size();
    precharged_code_bytes += codes.size();
    block_codes.push_back(std::move(codes));
    return true;
  }

  size_t RestoreRawBlocks(LSTableStore* store, slot_t c) const {
    size_t restored_raw_bytes = 0;
    for (size_t bi = 0; bi < store->blocks.size(); ++bi) {
      LSTableColumnBlock& prev_col = store->blocks[bi].columns[c];
      const std::vector<uint8_t>& bc = block_codes[bi];
      const uint32_t nrows = store->blocks[bi].row_count;
      prev_col.varchar_ends.resize(nrows);
      restored_raw_bytes += static_cast<size_t>(nrows) * sizeof(uint32_t);
      if (prev_col.all_single_byte_varchar) {
        std::iota(prev_col.varchar_ends.begin(), prev_col.varchar_ends.end(),
                  uint32_t{1});
        continue;
      }
      size_t total_chars = 0;
      for (uint32_t r = 0; r < nrows; ++r) {
        if (bc[r] != LSTableColumnDictionary::kNullCode) {
          total_chars += entries[bc[r]].size();
        }
      }
      prev_col.varchar_bytes.resize(total_chars);
      uint32_t cur_off = 0;
      for (uint32_t r = 0; r < nrows; ++r) {
        if (const uint8_t code = bc[r];
            code != LSTableColumnDictionary::kNullCode) {
          const std::string& s = entries[code];
          if (!s.empty()) {
            std::memcpy(prev_col.varchar_bytes.data() + cur_off, s.data(),
                        s.size());
          }
          cur_off += static_cast<uint32_t>(s.size());
        }
        prev_col.varchar_ends[r] = cur_off;
      }
      restored_raw_bytes += total_chars;
    }
    return restored_raw_bytes;
  }
};

void PopulateNarrowColumn(LSTableStore* store, slot_t col_idx,
                          LSTableColumnDictionary& dict, bool track_code_minmax,
                          bool drop_ends, bool drop_bytes, auto&& code_of_row) {
  AllocateNarrowCodes(*store, col_idx);
  for (size_t bi = 0; bi < store->blocks.size(); ++bi) {
    LSTablePageBlock& blk = store->blocks[bi];
    LSTableColumnBlock& col = blk.columns[col_idx];
    col.dict = &dict;
    col.dict_mask = {0ULL, 0ULL, 0ULL, 0ULL};
    uint8_t* __restrict codes = dict.narrow_codes.data() + col.wide_code_begin;
    for (uint32_t r = 0; r < blk.row_count; ++r) {
      const uint8_t code = code_of_row(bi, col, r);
      codes[r] = code;
      if (code != LSTableColumnDictionary::kNullCode) {
        col.dict_mask[code >> 6] |= uint64_t{1} << (code & 63);
        if (track_code_minmax) {
          col.has_code_min_max = true;
          col.min_code = std::min<uint32_t>(col.min_code, code);
          col.max_code = std::max<uint32_t>(col.max_code, code);
        }
      }
    }
    if (drop_bytes && !col.all_single_byte_varchar) {
      std::vector<uint8_t>().swap(col.varchar_bytes);
    }
    if (drop_ends) {
      std::vector<uint32_t>().swap(col.varchar_ends);
    }
  }
}

void AnalyzeIntOrDateColumn(LSTableStore* store, slot_t c, ValueType vt,
                            bool is_unsigned, bool any_null) {
  bool monotonic = !any_null && store->total_rows > 0;
  bool strict_monotonic = monotonic && !is_unsigned;
  bool identity_1_to_n = strict_monotonic && vt == ValueType::kInt64;
  bool have_prev = false;
  int64_t prev_val = 0;
  uint64_t expected_id = 1;
  int64_t c_min = std::numeric_limits<int64_t>::max();
  int64_t c_max = std::numeric_limits<int64_t>::min();
  for (const LSTablePageBlock& blk : store->blocks) {
    const LSTableColumnBlock& col = blk.columns[c];
    if (col.has_min_max) {
      c_min = std::min(c_min, col.min_int);
      c_max = std::max(c_max, col.max_int);
    }
    if (!monotonic) {
      continue;
    }
    const int64_t* __restrict cells = col.int_cells.data();
    for (uint32_t r = 0; r < blk.row_count; ++r) {
      const int64_t v = cells[r];
      if (have_prev && v <= prev_val) {
        strict_monotonic = identity_1_to_n = false;
        if (v < prev_val) {
          monotonic = false;
          break;
        }
      }
      identity_1_to_n = identity_1_to_n && std::cmp_equal(v, expected_id);
      ++expected_id;
      prev_val = v;
      have_prev = true;
    }
  }
  if (!strict_monotonic && c == 0 && !any_null && store->total_rows > 0 &&
      vt == ValueType::kInt64 && !is_unsigned && c_min <= c_max) {
    const uint64_t span =
        static_cast<uint64_t>(c_max) - static_cast<uint64_t>(c_min);
    if (span <= 33'554'432ULL && span + 1 >= store->total_rows) {
      const auto word_count = static_cast<size_t>((span >> 6U) + 1U);
      ProcessMemoryCharge seen_charge(MemoryPoolKind::kColumnar);
      if (seen_charge.TryAdd(word_count * sizeof(uint64_t))) {
        try {
          std::vector<uint64_t> seen_bits(word_count, 0ULL);
          const auto base_u = static_cast<uint64_t>(c_min);
          bool all_unique = true;
          for (const LSTablePageBlock& blk : store->blocks) {
            const int64_t* __restrict cells = blk.columns[c].int_cells.data();
            for (uint32_t r = 0; r < blk.row_count && all_unique; ++r) {
              const uint64_t off = static_cast<uint64_t>(cells[r]) - base_u;
              const uint64_t mask = uint64_t{1} << (off & 63U);
              uint64_t& word = seen_bits[static_cast<size_t>(off >> 6U)];
              all_unique = (word & mask) == 0;
              word |= mask;
            }
            if (!all_unique) {
              break;
            }
          }
          strict_monotonic = all_unique;
        } catch (const std::bad_alloc&) {
          strict_monotonic = false;
        }
      }
    }
  }
  store->column_is_monotonic[c] = monotonic ? 1 : 0;
  store->column_is_unique_nonnull[c] = strict_monotonic ? 1 : 0;
  store->column_is_identity_1_to_n[c] = identity_1_to_n ? 1 : 0;
  store->column_min_int[c] = c_min;
  store->column_max_int[c] = c_max;
  if (any_null || store->total_rows == 0 || c_min > c_max) {
    return;
  }
  const uint64_t span =
      static_cast<uint64_t>(c_max) - static_cast<uint64_t>(c_min);
  const auto base_u = static_cast<uint64_t>(c_min);
  if (vt == ValueType::kInt64 && span <= 512ULL) {
    std::array<uint8_t, 513> seen{};
    size_t distinct_count = 0;
    for (const LSTablePageBlock& blk : store->blocks) {
      const int64_t* __restrict cells = blk.columns[c].int_cells.data();
      for (uint32_t r = 0; r < blk.row_count; ++r) {
        const auto off =
            static_cast<size_t>(static_cast<uint64_t>(cells[r]) - base_u);
        if (seen[off] == 0) {
          seen[off] = 1;
          ++distinct_count;
        }
      }
    }
    if (distinct_count > 0 &&
        distinct_count <= LSTableColumnDictionary::kMaxEntries) {
      LSTableColumnDictionary& dict = store->dictionaries[c];
      dict.active = true;
      dict.value_type = ValueType::kInt64;
      dict.int_entries.reserve(distinct_count);
      std::array<uint8_t, 513> off_to_code{};
      off_to_code.fill(LSTableColumnDictionary::kNullCode);
      for (size_t off = 0; off <= static_cast<size_t>(span); ++off) {
        if (seen[off] != 0) {
          off_to_code[off] = static_cast<uint8_t>(dict.int_entries.size());
          dict.int_entries.push_back(static_cast<int64_t>(base_u + off));
        }
      }
      PopulateNarrowColumn(
          store, c, dict, false, false, false,
          [&](size_t, const LSTableColumnBlock& col, uint32_t r) {
            return off_to_code[static_cast<size_t>(
                static_cast<uint64_t>(col.int_cells[r]) - base_u)];
          });
    }
  }
  if (span <= 65535ULL) {
    for (LSTablePageBlock& blk : store->blocks) {
      LSTableColumnBlock& col = blk.columns[c];
      col.for_base = c_min;
      col.for_width = 2;
      col.for16_codes.resize(blk.row_count);
      const int64_t* __restrict cells = col.int_cells.data();
      uint16_t* __restrict codes16 = col.for16_codes.data();
      for (uint32_t r = 0; r < blk.row_count; ++r) {
        codes16[r] =
            static_cast<uint16_t>(static_cast<uint64_t>(cells[r]) - base_u);
      }
      BindFor16Span(&col);
    }
  }
}

void AnalyzeDoubleColumn(LSTableStore* store, slot_t c) {
  struct Slot {
    uint64_t hash{0};
    int64_t bits{0};
    uint8_t code{0};
  };
  constexpr size_t kCap = 512, kMask = kCap - 1;
  std::array<Slot, kCap> slots{};
  std::vector<double> distinct;
  distinct.reserve(LSTableColumnDictionary::kMaxEntries);
  const auto hash_b = [](int64_t b) noexcept {
    const uint64_t z = SplitMix64(static_cast<uint64_t>(b));
    return z == 0 ? 1ULL : z;
  };
  const auto canon_bits = [](int64_t b) noexcept {
    return std::bit_cast<double>(b) == 0.0 ? int64_t{0} : b;
  };
  const auto find_slot = [&](int64_t cb, uint64_t h) {
    size_t s = static_cast<size_t>(h) & kMask;
    while (slots[s].hash != 0 && slots[s].bits != cb) {
      s = (s + 1) & kMask;
    }
    return s;
  };
  bool have_prev = false;
  int64_t prev_b = 0;
  for (const LSTablePageBlock& blk : store->blocks) {
    const int64_t* __restrict cells = blk.columns[c].int_cells.data();
    for (uint32_t r = 0; r < blk.row_count; ++r) {
      const int64_t b = cells[r];
      if (have_prev && b == prev_b) {
        continue;
      }
      const auto raw_d = std::bit_cast<double>(b);
      if (std::isnan(raw_d)) {
        return;
      }
      const double d = raw_d == 0.0 ? 0.0 : raw_d;
      const int64_t cb = raw_d == 0.0 ? 0 : b;
      prev_b = b;
      have_prev = true;
      const uint64_t h = hash_b(cb);
      const size_t s = find_slot(cb, h);
      if (slots[s].hash == 0) {
        if (distinct.size() >= LSTableColumnDictionary::kMaxEntries) {
          return;
        }
        slots[s] = {.hash = h,
                    .bits = cb,
                    .code = static_cast<uint8_t>(distinct.size())};
        distinct.push_back(d);
      }
    }
  }
  if (distinct.empty()) {
    return;
  }
  std::ranges::sort(distinct);
  LSTableColumnDictionary& dict = store->dictionaries[c];
  dict.active = true;
  dict.value_type = ValueType::kDouble;
  dict.bytewise_equality = true;
  dict.double_entries = std::move(distinct);
  slots.fill(Slot{});
  for (size_t idx = 0; idx < dict.double_entries.size(); ++idx) {
    const auto cb = std::bit_cast<int64_t>(dict.double_entries[idx]);
    const uint64_t h = hash_b(cb);
    slots[find_slot(cb, h)] = {
        .hash = h, .bits = cb, .code = static_cast<uint8_t>(idx)};
  }
  int64_t last_b = 0;
  uint8_t last_code = 0;
  bool have_last = false;
  PopulateNarrowColumn(store, c, dict, true, false, false,
                       [&](size_t, const LSTableColumnBlock& col, uint32_t r) {
                         const int64_t b = col.int_cells[r];
                         if (!have_last || b != last_b) {
                           const int64_t cb = canon_bits(b);
                           last_b = b;
                           last_code = slots[find_slot(cb, hash_b(cb))].code;
                           have_last = true;
                         }
                         return last_code;
                       });
}

void AnalyzeByteStringColumn(LSTableStore* store, slot_t c, bool any_null,
                             StreamVarCharDict* sd, size_t* summary_budget) {
  bool all_single_byte =
      !any_null && (!sd->active || !sd->viable || sd->all_blocks_single_byte);
  if (all_single_byte && (!sd->active || !sd->viable)) {
    all_single_byte =
        std::ranges::all_of(store->blocks, [&](const LSTablePageBlock& blk) {
          return blk.row_count == 0 || blk.columns[c].all_single_byte_varchar;
        });
  }
  if (all_single_byte) {
    sd->ReleaseAndClear(store->memory_charge.get());
    std::array<uint8_t, 256> seen{};
    size_t distinct_count = 0;
    for (const LSTablePageBlock& blk : store->blocks) {
      const uint8_t* __restrict bytes = blk.columns[c].varchar_bytes.data();
      for (uint32_t r = 0; r < blk.row_count; ++r) {
        if (seen[bytes[r]] == 0) {
          seen[bytes[r]] = 1;
          ++distinct_count;
        }
      }
    }
    if (distinct_count > 0 &&
        distinct_count <= LSTableColumnDictionary::kMaxEntries) {
      LSTableColumnDictionary& dict = store->dictionaries[c];
      dict.active = true;
      dict.all_single_byte = true;
      dict.entries.reserve(distinct_count);
      std::array<uint8_t, 256> byte_to_code{};
      byte_to_code.fill(LSTableColumnDictionary::kNullCode);
      for (size_t b = 0; b < 256; ++b) {
        if (seen[b] != 0) {
          const auto code = static_cast<uint8_t>(dict.entries.size());
          byte_to_code[b] = code;
          dict.single_byte_chars[code] = static_cast<uint8_t>(b);
          dict.entries.emplace_back(1, static_cast<char>(b));
        }
      }
      PopulateNarrowColumn(
          store, c, dict, false, true, false,
          [&](size_t, const LSTableColumnBlock& col, uint32_t r) {
            return byte_to_code[col.varchar_bytes[r]];
          });
      dict.PopulateSharedEntries();
    }
    return;
  }
  if (sd->active && sd->viable) {
    if (!sd->entries.empty()) {
      const size_t n_ent = sd->entries.size();
      std::vector<size_t> order(n_ent);
      std::iota(order.begin(), order.end(), size_t{0});
      std::ranges::sort(order, [&](size_t a, size_t b) {
        return sd->entries[a] < sd->entries[b];
      });
      std::array<uint8_t, 256> old_to_new{};
      old_to_new.fill(LSTableColumnDictionary::kNullCode);
      LSTableColumnDictionary& dict = store->dictionaries[c];
      dict.active = true;
      dict.entries.reserve(n_ent);
      dict.all_single_byte = !any_null;
      for (size_t new_idx = 0; new_idx < n_ent; ++new_idx) {
        const size_t old_idx = order[new_idx];
        old_to_new[old_idx] = static_cast<uint8_t>(new_idx);
        std::string& s = sd->entries[old_idx];
        if (s.size() != 1) {
          dict.all_single_byte = false;
        } else {
          dict.single_byte_chars[new_idx] = static_cast<uint8_t>(s[0]);
        }
        dict.entries.push_back(std::move(s));
      }
      ComputeCodesFollowStringOrder(&dict);
      PopulateNarrowColumn(
          store, c, dict, false, true, true,
          [&](size_t bi, const LSTableColumnBlock&, uint32_t r) {
            return old_to_new[sd->block_codes[bi][r]];
          });
      dict.PopulateSharedEntries();
    }
    sd->ReleaseAndClear(store->memory_charge.get());
    return;
  }
  BuildWideStringDictionary(store, c, summary_budget);
}

// Encoding workers charge kColumnar bytes in slabs of this size, not once
// or twice per block: per-block reservations from every worker contend on
// the global ProcessMemoryBudget counters.
constexpr size_t kPaxEncodeChargeSlabBytes = size_t{256} << 10;

void PopulatePaxNativeBlocks(LSTableStore* store, slot_t col_count) {
  if (platform::EnvTruthy("TINYLAMB_DISABLE_PAX_NATIVE_ENCODING") ||
      store->blocks.empty()) {
    return;
  }
  std::vector<slot_t> active_cols;
  active_cols.reserve(col_count);
  for (slot_t c = 0; c < col_count; ++c) {
    if (store->HasColumn(c)) {
      active_cols.push_back(c);
    }
  }
  const size_t num_blocks = store->blocks.size();
  std::vector<std::vector<std::shared_ptr<const PaxNativeBlock>>> encoded(
      active_cols.size());
  std::vector<ProcessMemoryCharge> charges;
  charges.reserve(active_cols.size());
  for (size_t i = 0; i < active_cols.size(); ++i) {
    charges.emplace_back(MemoryPoolKind::kColumnar);
  }
  std::atomic<bool> aborted{false}, logged{false};

  auto encode_col = [&](size_t idx) {
    auto& col_blocks = encoded[idx];
    ProcessMemoryCharge& col_charge = charges[idx];
    auto abort_col = [&](const char* msg) {
      aborted.store(true, std::memory_order_relaxed);
      col_blocks.clear();
      col_charge.ReleaseAll();
      if (msg != nullptr && !logged.exchange(true, std::memory_order_relaxed)) {
        LOG(WARN) << "PaxNative encoding skipped: " << msg;
      }
    };
    try {
      const slot_t c = active_cols[idx];
      col_blocks.resize(num_blocks);
      std::vector<uint8_t> tmp_bytes;
      std::vector<uint32_t> tmp_ends;
      PaxColumnSchemeHint pax_hint;
      // Bytes reserved in col_charge but not backing a block yet: capped at
      // kPaxEncodeChargeSlabBytes after each block, then released after the
      // last block. `ahead` extrapolates from the current block's
      // `est_bytes * left`, capped at kPaxEncodeChargeSlabBytes, and never runs
      // reclaim hooks; only the exact shortfall does.
      size_t credit = 0;
      auto charge = [&](size_t bytes, size_t ahead) {
        if (bytes <= credit) {
          credit -= bytes;
          return true;
        }
        const size_t need = bytes - credit;
        const size_t slab =
            need > kPaxEncodeChargeSlabBytes
                ? need
                : std::min(kPaxEncodeChargeSlabBytes, need + ahead);
        if (slab > need && col_charge.TryAdd(slab)) {
          credit = slab - need;
          return true;
        }
        if (col_charge.TryAddWithReclaim(need)) {
          credit = 0;
          return true;
        }
        return false;
      };
      for (size_t bi = 0; bi < num_blocks; ++bi) {
        if (aborted.load(std::memory_order_relaxed)) {
          abort_col(nullptr);
          return;
        }
        const LSTablePageBlock& blk = store->blocks[bi];
        const uint32_t n = blk.row_count;
        if (n == 0 || !blk.columns.Contains(c)) {
          continue;
        }
        const LSTableColumnBlock& col = blk.columns[c];
        const auto nulls = col.Nulls();
        const bool is_str = IsByteStringType(col.type);
        if (IsTimestampType(col.type) ||
            col.decimal_kind == LSTableDecimalKind::kDec128 ||
            (!is_str && col.int_cells.size() != n)) {
          continue;
        }
        const size_t est_bytes =
            (is_str ? ((col.VarcharEnds().size() == n
                            ? col.VarcharBytes().size()
                            : static_cast<size_t>(n) * 16) +
                       (static_cast<size_t>(n) * sizeof(uint32_t)))
                    : (static_cast<size_t>(n) * sizeof(int64_t))) +
            nulls.size() + sizeof(PaxNativeBlock);
        const size_t left = num_blocks - bi - 1;
        const size_t ahead = left >= kPaxEncodeChargeSlabBytes / est_bytes
                                 ? kPaxEncodeChargeSlabBytes
                                 : est_bytes * left;
        if (!charge(est_bytes, ahead)) {
          abort_col(nullptr);
          return;
        }
        PaxNativeBlock pax_blk;
        if (is_str) {
          auto vb = col.VarcharBytes();
          auto ve = col.VarcharEnds();
          if (ve.size() != n) {
            tmp_bytes.clear();
            tmp_ends.resize(n);
            for (uint32_t r = 0; r < n; ++r) {
              if (!col.IsNull(r)) {
                const auto sv = col.VarcharAt(r);
                const auto* p = reinterpret_cast<const uint8_t*>(sv.data());
                tmp_bytes.insert(tmp_bytes.end(), p, p + sv.size());
              }
              tmp_ends[r] = static_cast<uint32_t>(tmp_bytes.size());
            }
            vb = tmp_bytes;
            ve = tmp_ends;
          }
          pax_blk = EncodePaxNativeVarcharBlock(vb, ve, nulls, n, &pax_hint);
        } else {
          pax_blk = EncodePaxNativeNumericBlock(
              col.type, col.is_unsigned, col.int_cells, nulls, &pax_hint);
        }
        const size_t actual_bytes = pax_blk.EncodedBytes();
        if (actual_bytes > est_bytes && !charge(actual_bytes - est_bytes, 0)) {
          abort_col(nullptr);
          return;
        }
        if (est_bytes > actual_bytes) {
          credit += est_bytes - actual_bytes;
          if (credit > kPaxEncodeChargeSlabBytes) {
            col_charge.Release(credit - kPaxEncodeChargeSlabBytes);
            credit = kPaxEncodeChargeSlabBytes;
          }
        }
        col_blocks[bi] =
            std::make_shared<const PaxNativeBlock>(std::move(pax_blk));
      }
      col_charge.Release(credit);
    } catch (const std::exception& e) {
      abort_col(e.what());
    } catch (...) {
      abort_col("unknown exception");
    }
  };

  std::atomic<size_t> next_idx{0};
  auto worker = [&](size_t) {
    while (!aborted.load(std::memory_order_relaxed)) {
      const size_t idx = next_idx.fetch_add(1, std::memory_order_relaxed);
      if (idx >= active_cols.size()) {
        break;
      }
      encode_col(idx);
    }
  };
  const size_t max_threads =
      (store->total_rows >= 4096 && active_cols.size() >= 2)
          ? ParallelWorkerCount(active_cols.size())
          : 1;
  if (max_threads <= 1) {
    worker(0);
  } else if (const Status st = RunParallelTasks(max_threads, worker);
             st != Status::kSuccess) {
    aborted.store(true, std::memory_order_relaxed);
    LOG(WARN) << "PaxNative parallel encoding aborted: " << st;
  }
  if (!aborted.load(std::memory_order_relaxed) &&
      store->memory_charge != nullptr) {
    for (size_t idx = 0; idx < active_cols.size(); ++idx) {
      charges[idx].TransferTo(*store->memory_charge, charges[idx].Bytes());
      const slot_t c = active_cols[idx];
      for (size_t bi = 0; bi < num_blocks; ++bi) {
        if (encoded[idx][bi] != nullptr &&
            store->blocks[bi].columns.Contains(c)) {
          LSTableColumnBlock& col = store->blocks[bi].columns[c];
          col.pax_scheme = encoded[idx][bi]->DominantScheme();
          col.pax_native = std::move(encoded[idx][bi]);
        }
      }
    }
  }
}

}  // namespace

// NOLINTNEXTLINE(misc-use-anonymous-namespace): bridge helper is file-local.
static std::shared_ptr<const LSTableStore> BuildLSTableStoreImpl(
    Transaction& txn, const Table& table, const std::vector<slot_t>* projection,
    uint64_t max_bytes, bool cache_in_table,
    std::shared_ptr<LSTableStore>* mutable_out) {
  const Schema& schema = table.GetSchema();
  const slot_t col_count = schema.ColumnCount();
  const uint64_t generation = table.LayoutGeneration();
  if (txn.IsFailed() || table.RowsRewrittenInPlace() || generation == 0 ||
      !LSTableStore::SupportsSchema(schema)) {
    return nullptr;
  }
  const uint64_t effective_max_bytes = EffectiveBuildByteLimit(max_bytes);
  std::vector<uint8_t> projection_mask;
  const auto& incarnation = table.IncarnationState();
  if (projection != nullptr) {
    projection_mask.assign(col_count, 0);
    for (slot_t col : *projection) {
      if (col >= col_count) {
        return nullptr;
      }
      projection_mask[col] = 1;
    }
    if (incarnation != nullptr &&
        incarnation->ProjectionRejected(generation, effective_max_bytes,
                                        projection_mask)) {
      return nullptr;
    }
  }
  const auto remember_projection_limit = [&] {
    if (incarnation != nullptr && !projection_mask.empty() &&
        txn.WriteSetEmpty() && table.LayoutGeneration() == generation) {
      incarnation->RejectProjection(generation, effective_max_bytes,
                                    projection_mask);
    }
  };
  const std::shared_ptr<const TlcsFile> backing_tlcs =
      table.GetBackingTlcsStore();
  if (backing_tlcs != nullptr &&
      backing_tlcs->LayoutGeneration() == generation &&
      backing_tlcs->FirstPageId() == table.FirstPageId()) {
    if (projection == nullptr) {
      if (auto resident = backing_tlcs->ResidentStore(); resident != nullptr) {
        table.RefillLSTableStore(resident);
        return resident;
      }
      if (backing_tlcs->IsPaged()) {
        return nullptr;
      }
    } else {
      bool capacity_rejected = false;
      if (auto projected = backing_tlcs->BuildProjectedResidentStore(
              schema, projection, effective_max_bytes, &capacity_rejected);
          projected != nullptr) {
        table.RefillProjectedLSTableStore(projected);
        return projected;
      }
      if (backing_tlcs->IsPaged()) {
        if (capacity_rejected) {
          remember_projection_limit();
        }
        return nullptr;
      }
    }
  }
  StatusOr<TableLease> lease = table.AcquireLease(txn.ID());
  if (!lease.HasValue()) {
    return nullptr;
  }

  txn.SweepCommittedVersionChains();
  auto store = std::make_shared<LSTableStore>();
  store->layout_generation = generation;
  store->first_pid = table.FirstPageId();
  store->integer_columns.resize(col_count);
  size_t projected_count = col_count;
  if (projection != nullptr) {
    SetupProjectionOffsets(
        col_count, [&](size_t c) { return projection_mask[c] != 0; },
        &store->loaded_columns, &store->column_offsets);
    projected_count = static_cast<size_t>(
        std::ranges::count(store->loaded_columns, uint8_t{1}));
  }

  page_id_t page_id = table.FirstPageId(), max_page_id = 0;
  const bool any_version_chains = txn.HasAnyPageVersionChains();
  FlatHashMap<page_id_t, uint8_t> visited;
  uint64_t estimated_bytes = 0;
  auto mem_charge =
      std::make_shared<ProcessMemoryCharge>(MemoryPoolKind::kColumnar);
  const auto note_full_cap_rejection = [&] {
    if (projection == nullptr && max_bytes == LSTableStore::kBuildByteLimit &&
        table.LayoutGeneration() == generation) {
      table.NoteLSTableCapacityRejected(generation);
    }
  };

  std::vector<StreamVarCharDict> stream_varchar_dicts(col_count);
  for (slot_t c = 0; c < col_count; ++c) {
    if (store->HasColumn(c) && IsByteStringType(schema.GetColumn(c).Type())) {
      stream_varchar_dicts[c].active = true;
      stream_varchar_dicts[c].viable = true;
      stream_varchar_dicts[c].entries.reserve(
          LSTableColumnDictionary::kMaxEntries);
    }
  }

  // Phase 4A: Parallel RowPage decode for clean uncompacted tables.
  // Eliminates the single-threaded 24s cold-build cliff on freshly inserted
  // tables while preserving exact page_id / RowPosition / MVCC semantics.
  bool parallel_decoded = false;
  if (backing_tlcs == nullptr && !any_version_chains &&
      (txn.IsReadOnly() || txn.WriteSetEmpty())) {
    std::vector<page_id_t> pids;
    if (auto dir = table.GetCleanPageDirectory();
        dir != nullptr && dir->layout_generation == generation &&
        dir->first_pid == store->first_pid && !dir->page_ids.empty()) {
      pids = dir->page_ids;
    } else {
      page_id_t walk_pid = store->first_pid;
      FlatHashMap<page_id_t, uint8_t> walk_visited;
      bool walk_ok = true;
      while (walk_pid != 0) {
        try {
          if (!walk_visited.try_emplace(walk_pid, 0).second) {
            walk_ok = false;
            break;
          }
        } catch (const std::bad_alloc&) {
          walk_ok = false;
          break;
        }
        StatusOr<PageRef> p_or = txn.GetPageManager()->GetPage(walk_pid, true);
        if (!p_or.HasValue() || p_or.Value().IsNull() ||
            p_or.Value()->Type() != PageType::kRowPage ||
            p_or.Value()->body.row_page.IsColumnarStub()) {
          walk_ok = false;
          break;
        }
        const page_id_t next_p = p_or.Value()->body.row_page.next_page_id_;
        p_or.Value().PageUnlock();
        if (next_p != 0 &&
            txn.GetPageManager()->CheckTableTailPage(
                txn.ID(), store->first_pid, next_p) != Status::kSuccess) {
          walk_ok = false;
          break;
        }
        pids.push_back(walk_pid);
        walk_pid = next_p;
      }
      if (!walk_ok) {
        pids.clear();
      }
    }
    const size_t num_workers =
        pids.size() >= 64 ? ParallelWorkerCount(pids.size() / 32) : 1;
    if (num_workers > 1) {
      struct WorkerSlice {
        std::vector<LSTablePageBlock> blocks;
        std::vector<std::vector<int64_t>> int_cols;
        uint64_t rows{0};
        uint64_t bytes{0};
        page_id_t max_pid{0};
        bool cap_exceeded{false};
        bool failed{false};
      };
      std::vector<WorkerSlice> slices(num_workers);
      std::atomic<bool> abort_par{false};
      std::atomic<uint64_t> par_bytes{0};
      const Status par_st = RunParallelTasks(num_workers, [&](size_t w) {
        const size_t p_begin = (pids.size() * w) / num_workers;
        const size_t p_end = (pids.size() * (w + 1)) / num_workers;
        WorkerSlice& s = slices[w];
        s.blocks.reserve(p_end - p_begin);
        s.int_cols.resize(col_count);
        for (size_t idx = p_begin; idx < p_end; ++idx) {
          if (abort_par.load(std::memory_order_relaxed)) {
            return;
          }
          const page_id_t pid = pids[idx];
          StatusOr<PageRef> p_or = txn.GetPageManager()->GetPage(pid, true);
          if (!p_or.HasValue() || p_or.Value().IsNull() ||
              p_or.Value()->Type() != PageType::kRowPage) {
            s.failed = true;
            abort_par.store(true, std::memory_order_relaxed);
            return;
          }
          PageRef& page = p_or.Value();
          const RowPage& rp = page->body.row_page;
          if (rp.IsColumnarStub()) {
            s.failed = true;
            abort_par.store(true, std::memory_order_relaxed);
            return;
          }
          LSTablePageBlock block;
          block.page_id = pid;
          block.page_lsn = page->PageLSN();
          if (projection == nullptr) {
            block.columns.resize(col_count);
          } else {
            block.columns.Project(store->column_offsets, projected_count);
          }
          const slot_t rmax = rp.RowMax();
          block.slots.reserve(rmax);
          for (slot_t c = 0; c < col_count; ++c) {
            if (!store->HasColumn(c)) {
              continue;
            }
            block.columns[c].type = schema.GetColumn(c).Type();
            block.columns[c].is_unsigned = schema.GetColumn(c).IsUnsigned();
            const LSTableDecimalSpec dec =
                ClassifyLSTableDecimal(schema.GetColumn(c));
            block.columns[c].decimal_kind = dec.kind;
            block.columns[c].decimal_scale = dec.scale;
            if (IsByteStringType(block.columns[c].type)) {
              block.columns[c].varchar_ends.reserve(rmax);
            } else if (IsTimestampType(block.columns[c].type)) {
              block.columns[c].timestamps.reserve(rmax);
            } else if (dec.kind == LSTableDecimalKind::kDec128) {
              block.columns[c].decimals128.reserve(rmax);
            }
          }
          for (slot_t slot = 0; slot < rmax; ++slot) {
            const std::string_view image = rp.GetRow(slot);
            if (!image.empty() &&
                !DecodeRowImageIntoBlock(image, slot, schema, s.int_cols,
                                         store->loaded_columns, &block)) {
              s.failed = true;
              abort_par.store(true, std::memory_order_relaxed);
              return;
            }
          }
          for (LSTableColumnBlock& col : block.columns.Stored()) {
            if (IsByteStringType(col.type) && !col.has_null &&
                block.row_count > 0 &&
                col.varchar_bytes.size() == block.row_count &&
                col.varchar_ends.size() == block.row_count) {
              bool all_one = true;
              for (uint32_t r = 0; r < block.row_count; ++r) {
                if (col.varchar_ends[r] != r + 1) {
                  all_one = false;
                  break;
                }
              }
              col.all_single_byte_varchar = all_one;
            }
          }
          p_or.Value().PageUnlock();
          size_t bbytes = 0;
          for (const LSTableColumnBlock& col : block.columns.Stored()) {
            bbytes += ((IsScalar64Block(col) ? block.row_count : 0) *
                       sizeof(int64_t)) +
                      (col.timestamps.size() * sizeof(TimestampValue)) +
                      (col.decimals128.size() * sizeof(LSTableDecimal128)) +
                      col.varchar_bytes.size() +
                      (col.varchar_ends.size() * sizeof(uint32_t)) +
                      col.nulls.size();
          }
          s.bytes += bbytes;
          s.rows += block.row_count;
          s.max_pid = std::max(s.max_pid, pid);
          if (par_bytes.fetch_add(bbytes, std::memory_order_relaxed) + bbytes >
              effective_max_bytes) {
            s.cap_exceeded = true;
            abort_par.store(true, std::memory_order_relaxed);
            return;
          }
          s.blocks.push_back(std::move(block));
        }
      });
      bool any_failed = !par_st.ok();
      bool any_cap = false;
      uint64_t total_par_rows = 0;
      uint64_t total_par_bytes = 0;
      for (const WorkerSlice& s : slices) {
        any_failed = any_failed || s.failed;
        any_cap = any_cap || s.cap_exceeded;
        total_par_rows += s.rows;
        total_par_bytes += s.bytes;
        max_page_id = std::max(max_page_id, s.max_pid);
      }
      if (any_cap || total_par_bytes > effective_max_bytes ||
          total_par_rows > static_cast<uint64_t>(INT64_MAX)) {
        remember_projection_limit();
        note_full_cap_rejection();
        return nullptr;
      }
      if (!any_failed) {
        if (!mem_charge->TryAddWithReclaim(total_par_bytes)) {
          note_full_cap_rejection();
          return nullptr;
        }
        estimated_bytes = total_par_bytes;
        store->total_rows = total_par_rows;
        store->page_ids = std::move(pids);
        store->blocks.reserve(store->page_ids.size());
        for (slot_t c = 0; c < col_count; ++c) {
          if (store->HasColumn(c) && IsScalar64Column(schema.GetColumn(c))) {
            store->integer_columns[c].reserve(total_par_rows);
          }
        }
        for (WorkerSlice& s : slices) {
          for (LSTablePageBlock& blk : s.blocks) {
            size_t extra_code_bytes = 0;
            for (slot_t c = 0; c < col_count; ++c) {
              StreamVarCharDict& sd = stream_varchar_dicts[c];
              if (!sd.viable ||
                  sd.TryEncodeBlock(&blk.columns[c], blk.row_count,
                                    &extra_code_bytes)) {
                continue;
              }
              const size_t restored_raw_bytes =
                  sd.RestoreRawBlocks(store.get(), c);
              if (sd.precharged_code_bytes > 0) {
                mem_charge->Release(sd.precharged_code_bytes);
                estimated_bytes -= sd.precharged_code_bytes;
                sd.precharged_code_bytes = 0;
              }
              estimated_bytes += restored_raw_bytes;
              if (estimated_bytes > effective_max_bytes ||
                  !mem_charge->TryAddWithReclaim(restored_raw_bytes)) {
                if (estimated_bytes > effective_max_bytes) {
                  remember_projection_limit();
                  note_full_cap_rejection();
                }
                return nullptr;
              }
              sd.ReleaseAndClear(nullptr);
              sd.viable = false;
            }
            if (extra_code_bytes > 0) {
              estimated_bytes += extra_code_bytes;
              if (estimated_bytes > effective_max_bytes ||
                  !mem_charge->TryAddWithReclaim(extra_code_bytes)) {
                if (estimated_bytes > effective_max_bytes) {
                  remember_projection_limit();
                }
                note_full_cap_rejection();
                return nullptr;
              }
            }
            store->blocks.push_back(std::move(blk));
          }
          s.blocks.clear();
          for (slot_t c = 0; c < col_count; ++c) {
            if (!s.int_cols[c].empty()) {
              store->integer_columns[c].insert(store->integer_columns[c].end(),
                                               s.int_cols[c].begin(),
                                               s.int_cols[c].end());
              s.int_cols[c].clear();
              s.int_cols[c].shrink_to_fit();
            }
          }
        }
        parallel_decoded = true;
      }
    }
  }

  while (!parallel_decoded && page_id != 0) {
    try {
      if (!visited.try_emplace(page_id, 0).second) {
        return nullptr;
      }
    } catch (const std::bad_alloc&) {
      return nullptr;
    }
    StatusOr<PageRef> page_or = txn.GetPageManager()->GetPage(page_id, true);
    if (!page_or.HasValue() || page_or.Value().IsNull() ||
        page_or.Value()->Type() != PageType::kRowPage) {
      return nullptr;
    }
    PageRef& page = page_or.Value();
    const bool has_chains =
        any_version_chains && txn.HasPageVersionChains(page_id);
    const page_id_t next_page = page->body.row_page.next_page_id_;
    if (next_page != 0 &&
        txn.GetPageManager()->CheckTableTailPage(
            txn.ID(), store->first_pid, next_page) != Status::kSuccess) {
      return nullptr;
    }

    LSTablePageBlock block;
    block.page_id = page_id;
    block.page_lsn = page->PageLSN();
    if (projection == nullptr) {
      block.columns.resize(col_count);
    } else {
      block.columns.Project(store->column_offsets, projected_count);
    }
    const RowPage& row_page = page->body.row_page;
    const slot_t row_max = row_page.RowMax();
    block.slots.reserve(row_max);
    for (slot_t c = 0; c < col_count; ++c) {
      if (!store->HasColumn(c)) {
        continue;
      }
      block.columns[c].type = schema.GetColumn(c).Type();
      block.columns[c].is_unsigned = schema.GetColumn(c).IsUnsigned();
      const LSTableDecimalSpec dec =
          ClassifyLSTableDecimal(schema.GetColumn(c));
      block.columns[c].decimal_kind = dec.kind;
      block.columns[c].decimal_scale = dec.scale;
      if (IsByteStringType(block.columns[c].type)) {
        block.columns[c].varchar_ends.reserve(row_max);
      } else if (IsTimestampType(block.columns[c].type)) {
        block.columns[c].timestamps.reserve(row_max);
      } else if (dec.kind == LSTableDecimalKind::kDec128) {
        block.columns[c].decimals128.reserve(row_max);
      }
    }

    const auto decode_slot = [&](slot_t slot, std::string_view image) {
      return DecodeRowImageIntoBlock(image, slot, schema,
                                     store->integer_columns,
                                     store->loaded_columns, &block);
    };
    if (row_page.IsColumnarStub()) {
      if (backing_tlcs == nullptr || has_chains || !txn.IsReadOnly()) {
        return nullptr;
      }
      page_or.Value().PageUnlock();
      std::vector<std::string> stub_rows;
      if (backing_tlcs->DecodeBlockEncodedRowsByPid(
              page_id, schema, &stub_rows) != Status::kSuccess) {
        return nullptr;
      }
      for (size_t i = 0; i < stub_rows.size(); ++i) {
        if (!stub_rows[i].empty() &&
            !decode_slot(static_cast<slot_t>(i), stub_rows[i])) {
          return nullptr;
        }
      }
    } else if (!has_chains) {
      for (slot_t slot = 0; slot < row_max; ++slot) {
        const std::string_view image = row_page.GetRow(slot);
        if (!image.empty() && !decode_slot(slot, image)) {
          return nullptr;
        }
      }
    } else {
      store->uncommitted_owner_txn = txn.ID();
      for (slot_t slot = 0; slot < row_max; ++slot) {
        StatusOr<std::string_view> visible =
            page->Read(txn, slot, /*resolve_head=*/false);
        if (visible.GetStatus() == Status::kNotExists) {
          continue;
        }
        if (!visible.HasValue() || !decode_slot(slot, visible.Value())) {
          return nullptr;
        }
      }
    }

    for (LSTableColumnBlock& col : block.columns.Stored()) {
      if (IsByteStringType(col.type) && !col.has_null && block.row_count > 0 &&
          col.varchar_bytes.size() == block.row_count &&
          col.varchar_ends.size() == block.row_count) {
        bool all_one = true;
        for (uint32_t r = 0; r < block.row_count; ++r) {
          if (col.varchar_ends[r] != r + 1) {
            all_one = false;
            break;
          }
        }
        col.all_single_byte_varchar = all_one;
      }
    }

    page_or.Value().PageUnlock();
    max_page_id = std::max(max_page_id, page_id);
    store->page_ids.push_back(page_id);
    store->total_rows += block.row_count;

    size_t extra_code_bytes_this_block = 0;
    for (slot_t c = 0; c < col_count; ++c) {
      StreamVarCharDict& sd = stream_varchar_dicts[c];
      if (!sd.viable || sd.TryEncodeBlock(&block.columns[c], block.row_count,
                                          &extra_code_bytes_this_block)) {
        continue;
      }
      const size_t restored_raw_bytes = sd.RestoreRawBlocks(store.get(), c);
      if (sd.precharged_code_bytes > 0) {
        mem_charge->Release(sd.precharged_code_bytes);
        estimated_bytes -= sd.precharged_code_bytes;
        sd.precharged_code_bytes = 0;
      }
      estimated_bytes += restored_raw_bytes;
      if (estimated_bytes > effective_max_bytes ||
          !mem_charge->TryAddWithReclaim(restored_raw_bytes)) {
        if (estimated_bytes > effective_max_bytes) {
          remember_projection_limit();
          note_full_cap_rejection();
        }
        return nullptr;
      }
      sd.ReleaseAndClear(nullptr);
      sd.viable = false;
    }

    size_t block_bytes = extra_code_bytes_this_block;
    for (const LSTableColumnBlock& col : block.columns.Stored()) {
      block_bytes +=
          ((IsScalar64Block(col) ? block.row_count : 0) * sizeof(int64_t)) +
          (col.timestamps.size() * sizeof(TimestampValue)) +
          (col.decimals128.size() * sizeof(LSTableDecimal128)) +
          col.varchar_bytes.size() +
          (col.varchar_ends.size() * sizeof(uint32_t)) + col.nulls.size();
    }
    estimated_bytes += block_bytes;
    if (store->total_rows > static_cast<uint64_t>(INT64_MAX) ||
        estimated_bytes > effective_max_bytes ||
        !mem_charge->TryAddWithReclaim(block_bytes)) {
      if (estimated_bytes > effective_max_bytes) {
        remember_projection_limit();
      }
      note_full_cap_rejection();
      return nullptr;
    }
    store->blocks.push_back(std::move(block));
    page_id = next_page;
  }

  visited = FlatHashMap<page_id_t, uint8_t>{};
  store->memory_charge = std::move(mem_charge);
  if (table.LayoutGeneration() != generation || table.RowsRewrittenInPlace() ||
      txn.IsFailed()) {
    return nullptr;
  }

  size_t row_base = 0;
  for (auto& block : store->blocks) {
    for (slot_t c = 0; c < col_count; ++c) {
      if (store->HasColumn(c) && IsScalar64Block(block.columns[c])) {
        const auto& cells = store->integer_columns[c];
        if (cells.size() != store->total_rows) {
          return nullptr;
        }
        block.columns[c].int_cells =
            std::span<const int64_t>(cells).subspan(row_base, block.row_count);
      }
    }
    row_base += block.row_count;
  }

  constexpr page_id_t kMaxFlatPageId = 16'777'216ULL;
  if (max_page_id < kMaxFlatPageId &&
      store->blocks.size() <= std::numeric_limits<uint32_t>::max() - 1 &&
      store->memory_charge->TryAddWithReclaim(
          static_cast<size_t>(max_page_id + 1) * sizeof(uint32_t))) {
    store->flat_page_to_block.assign(static_cast<size_t>(max_page_id + 1),
                                     LSTableStore::kInvalidBlockIndex);
    for (size_t idx = 0; idx < store->page_ids.size(); ++idx) {
      store->flat_page_to_block[store->page_ids[idx]] =
          static_cast<uint32_t>(idx);
    }
  }
  if (store->flat_page_to_block.empty() && !store->page_ids.empty()) {
    if (!store->memory_charge->TryAddWithReclaim(store->page_ids.size() * 32)) {
      note_full_cap_rejection();
      return nullptr;
    }
    store->page_to_block.reserve(store->page_ids.size());
    for (size_t idx = 0; idx < store->page_ids.size(); ++idx) {
      store->page_to_block.emplace(store->page_ids[idx], idx);
    }
  }

  const size_t col_pool_max = ColumnarPoolCap();
  store->dictionaries.resize(col_count);
  size_t dictionary_summary_budget =
      std::min<size_t>(size_t{256} << 20, col_pool_max / 4);
  InitStoreMetaVectors(store.get(), col_count);

  for (slot_t c = 0; c < col_count; ++c) {
    if (!store->HasColumn(c)) {
      continue;
    }
    const Column& col_meta = schema.GetColumn(c);
    const ValueType vt = col_meta.Type();
    const bool any_null =
        std::ranges::any_of(store->blocks, [&](const LSTablePageBlock& blk) {
          return blk.row_count > 0 && blk.columns[c].has_null;
        });
    store->column_has_null[c] = any_null ? 1 : 0;
    if (IsIntOrDate(vt)) {
      AnalyzeIntOrDateColumn(store.get(), c, vt, col_meta.IsUnsigned(),
                             any_null);
    } else if (vt == ValueType::kDouble && !any_null && store->total_rows > 0) {
      AnalyzeDoubleColumn(store.get(), c);
    } else if (IsByteStringType(vt) && store->total_rows > 0) {
      AnalyzeByteStringColumn(store.get(), c, any_null,
                              &stream_varchar_dicts[c],
                              &dictionary_summary_budget);
    }
  }

  size_t code_index_budget =
      std::min<size_t>(size_t{64} << 20, col_pool_max / 8);
  store->integer_membership.resize(col_count);
  if (store->total_rows >= 8192) {
    for (slot_t c = 0; c < col_count; ++c) {
      const auto& col_meta = schema.GetColumn(c);
      if (!store->HasColumn(c) || col_meta.IsUnsigned() ||
          !IsIntOrDate(col_meta.Type())) {
        continue;
      }
      if (store->column_has_null[c] == 0 &&
          store->column_is_unique_nonnull[c] == 0 &&
          ProveIntegerUniqueness(*store, c)) {
        store->column_is_unique_nonnull[c] = 1;
      }
      if (!store->dictionaries[c].active &&
          store->column_is_unique_nonnull[c] == 0) {
        BuildWideIntegerDictionary(store.get(), c, col_meta.Type(),
                                   &code_index_budget,
                                   &dictionary_summary_budget);
      }
    }
    const size_t bit_count = std::min<size_t>(
        BloomRuntimeFilter::BitsForKeys(store->total_rows), size_t{1} << 24);
    const size_t bloom_bytes = (bit_count / 64) * sizeof(uint64_t);
    ProcessMemoryCharge bloom_scratch(MemoryPoolKind::kColumnar);
    for (slot_t c = 0; c < col_count; ++c) {
      if (!store->HasColumn(c) ||
          schema.GetColumn(c).Type() != ValueType::kInt64 ||
          schema.GetColumn(c).IsUnsigned() || store->dictionaries[c].active ||
          store->column_min_int[c] >= store->column_max_int[c] ||
          !bloom_scratch.TryAdd(bloom_bytes)) {
        continue;
      }
      std::vector<uint64_t> bits(bit_count / 64);
      for (const auto& block : store->blocks) {
        const auto& input = block.columns[c];
        for (uint32_t r = 0; r < block.row_count; ++r) {
          if (input.IsNull(r)) {
            continue;
          }
          for (unsigned probe = 0; probe < BloomRuntimeFilter::kHashProbes;
               ++probe) {
            const size_t bit = static_cast<size_t>(BloomRuntimeFilter::Hash(
                                   input.int_cells[r], probe)) &
                               (bit_count - 1);
            bits[bit / 64] |= uint64_t{1} << (bit % 64);
          }
        }
      }
      store->integer_membership[c] = std::make_shared<const BloomRuntimeFilter>(
          std::move(bits), bit_count, store->total_rows);
    }
  }

  auto try_charge_secondary = [&] {
    const size_t extra = EstimateSecondaryStoreBytes(*store, schema);
    return extra == 0 || store->memory_charge->TryAddWithReclaim(extra);
  };
  if (!try_charge_secondary()) {
    std::vector<std::shared_ptr<const BloomRuntimeFilter>>(col_count).swap(
        store->integer_membership);
    for (LSTableColumnDictionary& dict : store->dictionaries) {
      std::vector<int64_t>().swap(dict.code_counts);
      std::vector<uint64_t>().swap(dict.code_first_row);
      std::vector<uint32_t>().swap(dict.encounter_codes);
    }
    if (!try_charge_secondary()) {
      for (slot_t c = 0; c < col_count; ++c) {
        if (!IsByteStringType(schema.GetColumn(c).Type()) &&
            !store->dictionaries[c].wide_codes.empty()) {
          store->dictionaries[c] = LSTableColumnDictionary{};
          for (LSTablePageBlock& blk : store->blocks) {
            blk.columns[c].dict = nullptr;
            blk.columns[c].wide_code_begin = 0;
            blk.columns[c].wide_code_count = 0;
          }
        }
      }
      if (!try_charge_secondary()) {
        note_full_cap_rejection();
        return nullptr;
      }
    }
  }

  for (LSTableColumnDictionary& dict : store->dictionaries) {
    if ((dict.active || dict.wide_code_bytes > 0) && dict.dict_id == 0) {
      dict.dict_id = NextDictionaryId();
    }
  }

  PopulatePaxNativeBlocks(store.get(), col_count);

  for (slot_t i = 0; i < col_count; ++i) {
    store->has_unsigned_column =
        store->has_unsigned_column || schema.GetColumn(i).IsUnsigned();
  }
  const std::optional<Schema> lst_schema = ConvertToLSTableSchema(schema);
  if (lst_schema.has_value()) {
    store->lstable_schema = *lst_schema;
  }

  if (cache_in_table) {
    if (projection != nullptr) {
      table.RefillProjectedLSTableStore(store);
    } else if (store->uncommitted_owner_txn == 0 ||
               table.GetLSTableStore() == nullptr) {
      table.RefillLSTableStore(store);
    }
  }
  if (mutable_out != nullptr) {
    *mutable_out = store;
  }
  return store;
}

std::shared_ptr<const LSTableStore> BuildLSTableStore(
    Transaction& txn, const Table& table, const std::vector<slot_t>* projection,
    uint64_t max_bytes) {
  return BuildLSTableStoreImpl(txn, table, projection, max_bytes,
                               /*cache_in_table=*/true,
                               /*mutable_out=*/nullptr);
}

namespace {

void CopyColumnBlockView(const LSTableColumnBlock& src,
                         const LSTableColumnDictionary* dst_dict,
                         LSTableColumnBlock* dst) noexcept {
  dst->nulls.clear();
  dst->timestamps.clear();
  dst->decimals128.clear();
  dst->varchar_bytes.clear();
  dst->varchar_ends.clear();
  dst->for16_codes.clear();
  dst->type = src.type;
  dst->is_unsigned = src.is_unsigned;
  dst->decimal_kind = src.decimal_kind;
  dst->decimal_scale = src.decimal_scale;
  dst->has_null = src.has_null;
  dst->has_min_max = src.has_min_max;
  dst->has_double_min_max = src.has_double_min_max;
  dst->has_nan = src.has_nan;
  dst->all_single_byte_varchar = src.all_single_byte_varchar;
  dst->for_width = src.for_width;
  dst->for_base = src.for_base;
  dst->min_int = src.min_int;
  dst->max_int = src.max_int;
  dst->min_double = src.min_double;
  dst->max_double = src.max_double;
  dst->dict = dst_dict;
  dst->wide_code_begin = src.wide_code_begin;
  dst->wide_code_count = src.wide_code_count;
  dst->dict_mask = src.dict_mask;
  dst->dict_codes = src.dict_codes;
  dst->int_cells = src.int_cells;
  dst->is_const_code = src.is_const_code;
  dst->has_code_min_max = src.has_code_min_max;
  dst->const_code = src.const_code;
  dst->min_code = src.min_code;
  dst->max_code = src.max_code;
  dst->min_nonzero_code = src.min_nonzero_code;
  dst->for_bytes = (src.for_bytes.empty() && !src.for16_codes.empty())
                       ? For16Bytes(src.for16_codes)
                       : src.for_bytes;
  dst->nulls_view = src.Nulls();
  dst->timestamps_view = src.Timestamps();
  dst->decimals128_view = src.Decimals128();
  dst->varchar_bytes_view = src.VarcharBytes();
  dst->varchar_ends_view = src.VarcharEnds();
  dst->pax_native = src.pax_native;
  dst->pax_native_bytes = src.pax_native_bytes;
  dst->pax_scheme = src.pax_scheme;
}

bool IsStoreUsable(const std::shared_ptr<const LSTableStore>& store,
                   uint64_t generation, page_id_t first_pid, txn_id_t txn_id,
                   bool allow_block_lazy) noexcept {
  return store != nullptr && store->layout_generation == generation &&
         store->first_pid == first_pid &&
         (allow_block_lazy || !store->is_block_lazy) &&
         (store->uncommitted_owner_txn == 0 ||
          store->uncommitted_owner_txn == txn_id);
}

bool PublishBuiltColumnEntries(
    const Table& table, uint64_t generation,
    const std::vector<slot_t>& missing_cols,
    std::vector<std::shared_ptr<const LSTableColumnCacheEntry>>& built,
    bool publish_lazy_bytes,
    std::vector<std::shared_ptr<const LSTableColumnCacheEntry>>* col_entries) {
  bool all_built = built.size() == missing_cols.size();
  for (size_t i = 0; i < missing_cols.size(); ++i) {
    if (i < built.size() && built[i] != nullptr) {
      const slot_t c = missing_cols[i];
      table.RefillCachedLSTableColumn(
          c, generation, built[i]->estimated_bytes, built[i],
          (publish_lazy_bytes && built[i]->lazy_state)
              ? built[i]->lazy_state->lazy_bytes_used
              : nullptr);
      (*col_entries)[c] = std::move(built[i]);
    } else {
      all_built = false;
    }
  }
  return all_built;
}

bool CollectMissingCachedColumns(const Table& table, uint64_t generation,
                                 const std::vector<uint32_t>& req_cols,
                                 bool use_block_lazy, ColEntryVec* col_entries,
                                 std::vector<slot_t>* missing_cols,
                                 ColEntryVec* existing_lazy,
                                 bool* has_existing_lazy) {
  for (const uint32_t c32 : req_cols) {
    const auto c = static_cast<slot_t>(c32);
    auto cached = table.GetCachedLSTableColumn(c, generation);
    if (cached && (use_block_lazy || !cached->is_block_lazy)) {
      (*col_entries)[c] = std::move(cached);
      continue;
    }
    if ((cached || !use_block_lazy) &&
        table.LSTableColumnRejected(c, generation)) {
      return false;
    }
    missing_cols->push_back(c);
    if (existing_lazy != nullptr) {
      *has_existing_lazy = *has_existing_lazy || cached != nullptr;
      existing_lazy->push_back(std::move(cached));
    }
  }
  return true;
}

std::mutex& LazyStripe(const LSTableLazyColumnState& lazy, size_t bi) noexcept {
  return lazy.lazy_stripes[bi & (LSTableLazyColumnState::kLazyStripeCount - 1)];
}

// One CLOCK step budget per cache miss: visiting few slots keeps the hand
// slower than a cyclic scan, so blocks re-read once per pass keep their place
// instead of being flushed by each newly decoded block.
constexpr size_t kLazyClockVisitSlots = 64;
constexpr size_t kLazyClockInspectBlocks = 4;
constexpr size_t kLazyClockMaxVictims = 4;

// Evicts cold, unpinned cached blocks of `lazy` until `need` bytes are freed
// or the step budget runs out. A block whose owner is shared with a reader
// (use_count() > 1) is never evicted. Victims are dropped after every stripe
// lock is released; each victim frees its buffers before its kColumnar charge.
size_t EvictColdLazyBlocks(const LSTableLazyColumnState& lazy,
                           size_t need) noexcept {
  const size_t n = lazy.lazy_owners.size();
  if (need == 0 || n == 0 || lazy.lazy_ref == nullptr) {
    return 0;
  }
  std::array<std::shared_ptr<const LSTableLazyDecodedBlock>,
             kLazyClockMaxVictims>
      victims;
  size_t victim_n = 0;
  size_t freed = 0;
  size_t inspected = 0;
  const size_t visits = std::min(n, kLazyClockVisitSlots);
  const size_t start = lazy.clock_hand.load(std::memory_order_relaxed) % n;
  size_t step = 0;
  for (; step < visits && freed < need && victim_n < kLazyClockMaxVictims &&
         inspected < kLazyClockInspectBlocks;
       ++step) {
    const size_t i = (start + step) % n;
    if (lazy.lazy_blocks[i].load(std::memory_order_relaxed) == nullptr) {
      continue;
    }
    ++inspected;
    if (lazy.lazy_ref[i].load(std::memory_order_relaxed) != 0U) {
      lazy.lazy_ref[i].store(0U, std::memory_order_relaxed);
      continue;
    }
    std::unique_lock lk(LazyStripe(lazy, i), std::try_to_lock);
    std::shared_ptr<const LSTableLazyDecodedBlock>& owner = lazy.lazy_owners[i];
    if (!lk.owns_lock() || owner == nullptr || owner.use_count() != 1) {
      continue;
    }
    const size_t charged = owner->charged_bytes;
    lazy.lazy_blocks[i].store(nullptr, std::memory_order_release);
    if (lazy.lazy_bytes_used && charged > 0) {
      lazy.lazy_bytes_used->fetch_sub(charged, std::memory_order_relaxed);
    }
    victims[victim_n++] = std::move(owner);
    freed += charged;
  }
  // Advance by the slots actually visited, so a stop at pinned or hot blocks
  // resumes after them on the next miss instead of rescanning the same ones.
  lazy.clock_hand.store((start + step) % n, std::memory_order_relaxed);
  return freed;
}

}  // namespace

const LSTableColumnBlock* LSTableStore::ResolveBlockColumn(
    size_t bi, slot_t col,
    std::vector<std::unique_ptr<LSTableLazyDecodedBlock>>* transient_out,
    bool* memory_limited, QueryMemoryGrant* grant,
    std::shared_ptr<const LSTableLazyDecodedBlock>* cached_pin) const {
  if (cached_pin != nullptr) {
    cached_pin->reset();
  }
  if (memory_limited != nullptr) {
    *memory_limited = false;
  }
  if (bi >= blocks.size() || !HasColumn(col)) {
    return nullptr;
  }
  if (!ColumnIsLazy(col)) {
    return &blocks[bi].columns[col];
  }
  const std::shared_ptr<const LSTableColumnCacheEntry>& entry =
      column_owners[col];
  if (!entry || !entry->lazy_state || !entry->lazy_state->lazy_blocks ||
      bi >= entry->blocks.size()) {
    return nullptr;
  }
  const LSTableLazyColumnState& lazy = *entry->lazy_state;
  // A hit sets its CLOCK bit (one relaxed store, only when clear) and hands
  // the caller a shared owner so eviction cannot free a block in use.
  const auto take_cached =
      [&](const std::shared_ptr<const LSTableLazyDecodedBlock>& owner) {
        if (lazy.lazy_ref != nullptr &&
            lazy.lazy_ref[bi].load(std::memory_order_relaxed) == 0U) {
          lazy.lazy_ref[bi].store(1U, std::memory_order_relaxed);
        }
        if (cached_pin != nullptr) {
          *cached_pin = owner;
        }
        return &owner->block;
      };
  if (lazy.lazy_blocks[bi].load(std::memory_order_acquire) != nullptr) {
    std::scoped_lock lk(LazyStripe(lazy, bi));
    if (const auto& owner = lazy.lazy_owners[bi]; owner != nullptr) {
      return take_cached(owner);
    }
  }
  std::unique_ptr<LSTableLazyDecodedBlock> decoded;
  if (!lazy.backing_tlcs ||
      !lazy.backing_tlcs->DecodeSingleColumnBlockForCache(
          static_cast<uint32_t>(bi), col, *entry, &decoded) ||
      decoded == nullptr) {
    return nullptr;
  }
  const auto& gbudget = ProcessMemoryBudget::Global();
  const size_t lazy_cache_cap =
      gbudget.EffectivePoolMaxBytes(MemoryPoolKind::kColumnar) / 2;
  const auto fits_cap = [&]() noexcept {
    return decoded->charged_bytes <= lazy_cache_cap &&
           gbudget.ColumnarUsed() <= lazy_cache_cap - decoded->charged_bytes;
  };
  bool allow_perm =
      transient_out == nullptr || lazy_cache_cap == 0 || fits_cap();
  if (!allow_perm && decoded->charged_bytes <= lazy_cache_cap) {
    // At the cap, replace cold cached blocks of this column rather than
    // leaving every later block transient (decoded again on every scan).
    // Evict only when one CLOCK step can make room: if other kColumnar users
    // hold the pool over the cap, dropping blocks here would not admit this
    // one.
    const size_t used = gbudget.ColumnarUsed();
    const size_t want = used + decoded->charged_bytes;
    const size_t over = want > lazy_cache_cap ? want - lazy_cache_cap : 0;
    if (over <= decoded->charged_bytes * kLazyClockMaxVictims) {
      allow_perm =
          (over == 0 || EvictColdLazyBlocks(lazy, over) > 0) && fits_cap();
    }
  }
  auto charge =
      std::make_shared<ProcessMemoryCharge>(MemoryPoolKind::kColumnar);
  // Cache admission is optional when the caller can own the decoded
  // block. Do not ask running operators to spill to grow this cache.
  bool budgeted =
      allow_perm &&
      (transient_out ? charge->TryAdd(decoded->charged_bytes, true)
                     : charge->TryAddWithReclaim(decoded->charged_bytes));
  if (budgeted && transient_out != nullptr && lazy_cache_cap > 0 &&
      decoded->charged_bytes > 0 && gbudget.ColumnarUsed() > lazy_cache_cap) {
    charge.reset();
    budgeted = false;
  }
  if (budgeted) {
    decoded->memory_charge = std::move(charge);
    std::shared_ptr<const LSTableLazyDecodedBlock> owned = std::move(decoded);
    std::scoped_lock lk(LazyStripe(lazy, bi));
    if (const auto& winner = lazy.lazy_owners[bi]; winner != nullptr) {
      return take_cached(winner);
    }
    const size_t charged = owned->charged_bytes;
    if (lazy.lazy_bytes_used && charged > 0) {
      lazy.lazy_bytes_used->fetch_add(charged, std::memory_order_relaxed);
    }
    // Admitted blocks start cold: only a later hit earns the reference bit,
    // so a one-pass scan cannot displace blocks that are read repeatedly.
    if (lazy.lazy_ref != nullptr) {
      lazy.lazy_ref[bi].store(0U, std::memory_order_relaxed);
    }
    lazy.lazy_owners[bi] = owned;
    lazy.lazy_blocks[bi].store(&owned->block, std::memory_order_release);
    if (cached_pin != nullptr) {
      *cached_pin = owned;
    }
    return &lazy.lazy_owners[bi]->block;
  }
  if (transient_out == nullptr) {
    return nullptr;
  }
  // A limited grant already reserves query pool bytes. Charge short-lived
  // decoded blocks against it before asking the process for more space.
  if (grant && !grant->Unlimited()) {
    auto reserved =
        std::make_unique<QueryMemoryGrant::LocalBatchCache>(grant, 0);
    if (reserved->Reserve(decoded->charged_bytes)) {
      decoded->grant_charge = std::move(reserved);
      transient_out->push_back(std::move(decoded));
      return &transient_out->back()->block;
    }
  }
  auto transient_charge =
      std::make_shared<ProcessMemoryCharge>(MemoryPoolKind::kQuery);
  if (decoded->charged_bytes > 0 &&
      !transient_charge->TryAddWithReclaim(decoded->charged_bytes)) {
    if (memory_limited != nullptr) {
      *memory_limited = true;
    }
    return nullptr;
  }
  decoded->memory_charge = std::move(transient_charge);
  transient_out->push_back(std::move(decoded));
  return &transient_out->back()->block;
}

void SetBeforeFullBuildHookForTest(std::function<void(uint64_t)> hook) {
  std::function<void(uint64_t)> old;
  {
    auto& state = BeforeFullBuildHookState();
    std::scoped_lock lk(state.mu);
    old = std::move(state.hook);
    state.hook = std::move(hook);
    g_has_before_full_build_hook.store(static_cast<bool>(state.hook),
                                       std::memory_order_release);
  }
}

std::shared_ptr<const LSTableStore> AssembleLSTableStoreView(
    uint64_t generation, size_t col_count,
    const std::shared_ptr<const LSTableBlockLayout>& layout,
    const std::vector<std::shared_ptr<const LSTableColumnCacheEntry>>& columns,
    const std::vector<slot_t>* projection) {
  (void)projection;
  if (!layout || columns.size() != col_count) {
    return nullptr;
  }
  auto store = std::make_shared<LSTableStore>();
  store->layout_generation = generation;
  store->first_pid = layout->first_pid;
  store->uncommitted_owner_txn = layout->uncommitted_owner_txn;
  store->total_rows = layout->total_rows;
  store->lstable_schema = layout->lstable_schema;
  store->has_unsigned_column = layout->has_unsigned_column;
  store->is_persistent_tlcs = layout->is_persistent_tlcs;
  store->owned_column_stats = layout->owned_column_stats;
  store->serialized_column_stats = layout->serialized_column_stats;
  store->backing_mmap = layout->backing_mmap;
  if (!store->backing_mmap) {
    for (const auto& entry : columns) {
      if (entry && entry->backing_mmap) {
        store->backing_mmap = entry->backing_mmap;
        break;
      }
    }
  }
  store->memory_charge =
      std::make_shared<ProcessMemoryCharge>(MemoryPoolKind::kColumnar);
  const size_t nblocks = layout->block_row_counts.size();
  size_t view_bytes = nblocks * sizeof(LSTablePageBlock);
  for (size_t c = 0; c < col_count; ++c) {
    const auto& entry = columns[c];
    if (!entry) {
      continue;
    }
    if (entry->blocks.size() != nblocks) {
      return nullptr;
    }
    for (const std::string& s : entry->dictionary.entries) {
      view_bytes += sizeof(std::string) + s.size();
    }
  }
  const auto is_identity = [&](size_t bi) {
    return bi >= layout->block_identity_slots.size() ||
           layout->block_identity_slots[bi] != 0;
  };
  for (size_t bi = 0; bi < nblocks; ++bi) {
    if (!is_identity(bi) && bi < layout->block_slots.size()) {
      view_bytes += layout->block_slots[bi].size() * sizeof(slot_t);
    }
  }
  if (view_bytes > 0 && !store->memory_charge->TryAddWithReclaim(view_bytes)) {
    return nullptr;
  }
  store->page_ids = layout->page_ids;
  store->flat_page_to_block = layout->flat_page_to_block;
  store->page_to_block = layout->page_to_block;
  store->layout_owner = layout;
  store->column_owners = columns;

  const auto kept = static_cast<size_t>(std::ranges::count_if(
      columns, [](const auto& e) { return e != nullptr; }));
  if (kept < col_count) {
    SetupProjectionOffsets(
        col_count, [&](size_t c) { return columns[c] != nullptr; },
        &store->loaded_columns, &store->column_offsets);
  }
  store->dictionaries.resize(col_count);
  store->integer_columns.resize(col_count);
  store->integer_columns_view.resize(col_count);
  store->integer_membership.resize(col_count);
  InitStoreMetaVectors(store.get(), col_count);

  for (size_t c = 0; c < col_count; ++c) {
    const auto& entry = columns[c];
    if (!entry) {
      continue;
    }
    store->column_has_null[c] = entry->has_null ? 1 : 0;
    store->column_is_monotonic[c] = entry->is_monotonic ? 1 : 0;
    store->column_is_unique_nonnull[c] = entry->is_unique_nonnull ? 1 : 0;
    store->column_is_identity_1_to_n[c] = entry->is_identity_1_to_n ? 1 : 0;
    store->column_min_int[c] = entry->min_int;
    store->column_max_int[c] = entry->max_int;
    store->dictionaries[c] = MakeDictionaryView(entry->dictionary);
    store->integer_columns_view[c] = entry->IntegerColumnSpan();
    store->integer_membership[c] = entry->integer_membership;
    store->is_block_lazy = store->is_block_lazy || entry->is_block_lazy;
  }

  store->blocks.resize(nblocks);
  for (size_t bi = 0; bi < nblocks; ++bi) {
    LSTablePageBlock& dst_b = store->blocks[bi];
    if (bi < layout->page_ids.size()) {
      dst_b.page_id = layout->page_ids[bi];
    }
    if (bi < layout->block_page_lsns.size()) {
      dst_b.page_lsn = layout->block_page_lsns[bi];
    }
    dst_b.row_count = layout->block_row_counts[bi];
    dst_b.identity_slots = is_identity(bi);
    if (!dst_b.identity_slots && bi < layout->block_slots.size()) {
      dst_b.slots = layout->block_slots[bi];
    }
    if (kept == col_count) {
      dst_b.columns.resize(col_count);
    } else {
      dst_b.columns.Project(store->column_offsets, kept);
    }
    for (size_t c = 0; c < col_count; ++c) {
      if (!columns[c]) {
        continue;
      }
      const LSTableColumnBlock& src = columns[c]->blocks[bi];
      LSTableColumnBlock& dst = dst_b.columns[c];
      CopyColumnBlockView(
          src, (src.dict != nullptr) ? &store->dictionaries[c] : nullptr, &dst);
      dst_b.has_any_null = dst_b.has_any_null || dst.has_null;
    }
  }
  return store;
}

std::shared_ptr<const LSTableStore> GetOrBuildLSTableStore(
    Transaction& txn, const Table& table, bool allow_lazy_build,
    const std::vector<slot_t>* projection, bool allow_block_lazy) {
  const uint64_t generation = table.LayoutGeneration();
  if (txn.IsFailed() || table.RowsRewrittenInPlace() || generation == 0) {
    return nullptr;
  }
  const auto physical_snapshot_safe = [&]() {
    txn.SweepCommittedVersionChains();
    return !txn.HasAnyPageVersionChains() &&
           (txn.IsReadOnly() || txn.WriteSetEmpty());
  };
  const page_id_t first_pid = table.FirstPageId();
  std::shared_ptr<const LSTableStore> current = table.GetLSTableStore();
  if (current != nullptr && current->layout_generation == generation &&
      current->first_pid == first_pid &&
      (allow_block_lazy || !current->is_block_lazy)) {
    if ((current->uncommitted_owner_txn == 0 ||
         current->uncommitted_owner_txn == txn.ID()) &&
        physical_snapshot_safe()) {
      return current;
    }
    if (physical_snapshot_safe()) {
      if (auto rebuilt = BuildLSTableStore(txn, table);
          rebuilt != nullptr &&
          rebuilt->layout_generation == table.LayoutGeneration()) {
        return rebuilt;
      }
    }
    return nullptr;
  }
  const Schema& schema = table.GetSchema();
  const slot_t col_count = schema.ColumnCount();
  std::vector<uint32_t> req_cols;
  if (projection != nullptr) {
    if (!CanonicalizeProjection(*projection, col_count, &req_cols)) {
      return nullptr;
    }
  } else {
    req_cols.resize(col_count);
    std::iota(req_cols.begin(), req_cols.end(), uint32_t{0});
  }
  const auto publish_view = [&](const auto& layout, const ColEntryVec& cols,
                                bool require_all) -> StorePtr {
    auto view = AssembleLSTableStoreView(generation, col_count, layout, cols,
                                         projection);
    if (!view ||
        (require_all && !std::ranges::all_of(req_cols, [&](uint32_t c32) {
           return view->HasColumn(static_cast<slot_t>(c32));
         }))) {
      return nullptr;
    }
    table.RefillCachedLSTableView(generation, req_cols, view);
    return view;
  };
  if (!req_cols.empty()) {
    if (auto cached_view = table.GetCachedLSTableView(generation, req_cols);
        IsStoreUsable(cached_view, generation, first_pid, txn.ID(),
                      allow_block_lazy) &&
        physical_snapshot_safe()) {
      return cached_view;
    }
  }
  if (projection != nullptr) {
    const auto partial = table.GetProjectedLSTableStore();
    if (IsStoreUsable(partial, generation, first_pid, txn.ID(),
                      allow_block_lazy) &&
        std::ranges::all_of(req_cols,
                            [&](uint32_t c) {
                              return c < col_count &&
                                     partial->HasColumn(static_cast<slot_t>(c));
                            }) &&
        physical_snapshot_safe()) {
      return partial;
    }
  }
  if (!req_cols.empty() && LSTableStore::SupportsSchema(schema)) {
    auto cached_layout = table.GetLSTableBlockLayout(generation);
    if (cached_layout != nullptr && cached_layout->first_pid == first_pid &&
        (cached_layout->uncommitted_owner_txn == 0 ||
         cached_layout->uncommitted_owner_txn == txn.ID())) {
      ColEntryVec cached_entries(col_count);
      const bool all_cached = std::ranges::all_of(req_cols, [&](uint32_t c32) {
        auto e =
            table.GetCachedLSTableColumn(static_cast<slot_t>(c32), generation);
        if (!e || (!allow_block_lazy && e->is_block_lazy)) {
          return false;
        }
        cached_entries[c32] = std::move(e);
        return true;
      });
      if (all_cached && physical_snapshot_safe()) {
        if (auto view = publish_view(cached_layout, cached_entries, true)) {
          return view;
        }
      }
    }
  }
  if (!allow_lazy_build ||
      (current != nullptr && current->total_rows > 0 &&
       current->layout_generation == generation &&
       current->first_pid == first_pid) ||
      !physical_snapshot_safe()) {
    return nullptr;
  }

  const std::shared_ptr<const TlcsFile> backing_tlcs =
      table.GetBackingTlcsStore();
  if (backing_tlcs != nullptr &&
      backing_tlcs->LayoutGeneration() == generation &&
      backing_tlcs->FirstPageId() == first_pid) {
    if (auto resident = backing_tlcs->ResidentStore();
        resident != nullptr && resident->layout_generation == generation &&
        resident->first_pid == first_pid) {
      table.RefillLSTableStore(resident);
      return resident;
    }
    const bool use_block_lazy = allow_block_lazy &&
                                backing_tlcs->TotalRows() >= 65536 &&
                                backing_tlcs->HasColumnSynopses();
    if ((!use_block_lazy && projection == nullptr &&
         table.LSTableCapacityRejected(generation)) ||
        !LSTableStore::SupportsSchema(schema)) {
      return nullptr;
    }
    if (!use_block_lazy && projection == nullptr) {
      std::vector<slot_t> all_slots(req_cols.begin(), req_cols.end());
      const uint64_t est_all =
          backing_tlcs->EstimateColumnsCacheBytes(schema, all_slots);
      const uint64_t eff_limit =
          EffectiveBuildByteLimit(LSTableStore::kBuildByteLimit);
      const size_t col_limit = ColumnarPoolCap();
      if (est_all > eff_limit || (col_limit > 0 && est_all > col_limit)) {
        table.NoteLSTableCapacityRejected(generation);
        return nullptr;
      }
    }
    ColEntryVec col_entries(col_count), existing_lazy;
    std::vector<slot_t> missing_cols;
    bool has_existing_lazy = false;
    if (!CollectMissingCachedColumns(
            table, generation, req_cols, use_block_lazy, &col_entries,
            &missing_cols, &existing_lazy, &has_existing_lazy)) {
      return nullptr;
    }
    auto layout = table.GetLSTableBlockLayout(generation);
    if (!layout || layout->first_pid != first_pid) {
      layout = backing_tlcs->BuildBlockLayout(schema, generation);
      if (!layout) {
        return nullptr;
      }
      table.RefillLSTableBlockLayout(generation, layout);
    }
    if (!missing_cols.empty()) {
      std::vector<std::shared_ptr<const LSTableColumnCacheEntry>> built;
      if (use_block_lazy) {
        built = backing_tlcs->BuildLazyColumnCacheEntries(schema, generation,
                                                          missing_cols);
      } else {
        std::vector<slot_t> rejected_cols;
        built = backing_tlcs->BuildColumnCacheEntries(
            schema, generation, missing_cols,
            EffectiveBuildByteLimit(LSTableStore::kBuildByteLimit),
            &rejected_cols, has_existing_lazy ? &existing_lazy : nullptr);
        for (const slot_t rc : rejected_cols) {
          if (std::ranges::find(missing_cols, rc) != missing_cols.end()) {
            table.NoteLSTableColumnRejected(rc, generation);
          }
        }
      }
      if (!PublishBuiltColumnEntries(table, generation, missing_cols, built,
                                     use_block_lazy, &col_entries)) {
        return nullptr;
      }
    }
    return publish_view(layout, col_entries, false);
  }

  if (!table.LSTableCapacityRejected(generation)) {
    struct FullBuildKey {
      uint64_t incarnation_id;
      uint64_t generation;
      bool operator==(const FullBuildKey&) const = default;
    };
    struct FullBuildKeyHash {
      size_t operator()(const FullBuildKey& k) const noexcept {
        return static_cast<size_t>(HashCombine64(HashUint64(k.incarnation_id),
                                                 HashUint64(k.generation)));
      }
    };
    struct InflightFullBuild {
      std::mutex mu;
      std::condition_variable cv;
      bool done{false};
      std::shared_ptr<const LSTableStore> store;
    };
    struct FullBuildSingleflight {
      std::mutex mu;
      FlatHashMap<FullBuildKey, std::shared_ptr<InflightFullBuild>,
                  FullBuildKeyHash>
          inflight;
    };
    // NOLINTNEXTLINE(cppcoreguidelines-owning-memory): immortal singleton.
    static auto* sf = new FullBuildSingleflight();

    const auto& inc = table.IncarnationState();
    const uint64_t inc_id = inc != nullptr ? inc->Id() : 0U;
    const bool use_sf = inc_id != 0U && txn.IsReadOnly();
    const FullBuildKey key{.incarnation_id = inc_id, .generation = generation};
    std::shared_ptr<InflightFullBuild> flight;
    bool is_leader = true;
    if (use_sf) {
      std::unique_lock lk(sf->mu);
      if (auto it = sf->inflight.find(key); it != sf->inflight.end()) {
        is_leader = false;
        flight = it->second;
      } else {
        auto created = std::make_shared<InflightFullBuild>();
        sf->inflight.emplace(key, created);
        flight = std::move(created);
      }
    }
    if (!is_leader) {
      std::shared_ptr<const LSTableStore> shared_store;
      {
        std::unique_lock flk(flight->mu);
        flight->cv.wait(flk, [&] { return flight->done; });
        shared_store = flight->store;
      }
      // Validate outside flight->mu: physical_snapshot_safe() sweeps MVCC
      // version chains and must not serialize the other woken followers.
      // A null/unusable store (leader build failed or was rejected) falls
      // through to the projection path below, as before.
      if (IsStoreUsable(shared_store, table.LayoutGeneration(), first_pid,
                        txn.ID(), true) &&
          physical_snapshot_safe()) {
        return shared_store;
      }
    } else {
      std::shared_ptr<const LSTableStore> built;
      {
        const ScopeExit finish_flight([&] {
          if (!use_sf) {
            return;
          }
          {
            std::scoped_lock slk(sf->mu);
            if (auto it = sf->inflight.find(key);
                it != sf->inflight.end() && it->second == flight) {
              sf->inflight.erase(it);
            }
          }
          {
            std::scoped_lock flk(flight->mu);
            flight->store = built;
            flight->done = true;
          }
          flight->cv.notify_all();
        });
        if (use_sf &&
            g_has_before_full_build_hook.load(std::memory_order_acquire)) {
          std::function<void(uint64_t)> hook;
          {
            auto& state = BeforeFullBuildHookState();
            std::scoped_lock hlk(state.mu);
            hook = state.hook;
          }
          if (hook) {
            hook(inc_id);
          }
        }
        if (auto full = BuildLSTableStore(txn, table, nullptr,
                                          LSTableStore::kBuildByteLimit);
            full != nullptr &&
            full->layout_generation == table.LayoutGeneration()) {
          built = std::move(full);
        }
      }
      if (built != nullptr) {
        return built;
      }
    }
  }
  if (projection == nullptr || !table.LSTableCapacityRejected(generation) ||
      !LSTableStore::SupportsSchema(schema) || req_cols.size() >= col_count) {
    return nullptr;
  }
  std::vector<uint8_t> req_mask(col_count, 0);
  for (const uint32_t c : req_cols) {
    req_mask[c] = 1;
  }
  if (const auto& incarnation = table.IncarnationState();
      incarnation &&
      incarnation->ProjectionRejected(
          generation, EffectiveBuildByteLimit(LSTableStore::kBuildByteLimit),
          req_mask)) {
    return nullptr;
  }

  ColEntryVec col_entries(col_count);
  std::vector<slot_t> missing_cols;
  if (!CollectMissingCachedColumns(table, generation, req_cols, false,
                                   &col_entries, &missing_cols, nullptr,
                                   nullptr)) {
    return nullptr;
  }
  auto layout = table.GetLSTableBlockLayout(generation);
  const bool need_layout = !layout || layout->first_pid != first_pid;
  if (!missing_cols.empty() || need_layout) {
    if (!missing_cols.empty() && layout != nullptr) {
      uint64_t est_missing =
          sizeof(LSTablePageBlock) * layout->block_row_counts.size();
      for (const slot_t mc : missing_cols) {
        const Column& mcol = schema.GetColumn(mc);
        const ValueType mvt = mcol.Type();
        const bool is_wide =
            IsByteStringType(mvt) || IsTimestampType(mvt) ||
            ClassifyLSTableDecimal(mcol).kind == LSTableDecimalKind::kDec128;
        est_missing += layout->total_rows * (is_wide ? 16ULL : 12ULL);
      }
      const auto& budget = ProcessMemoryBudget::Global();
      const size_t col_limit = ColumnarPoolCap();
      if (col_limit > 0 && budget.ColumnarUsed() + est_missing > col_limit) {
        static_cast<void>(table.EvictIdleColumnarHeadroom(
            (budget.ColumnarUsed() + est_missing) - col_limit));
      }
    }
    std::shared_ptr<LSTableStore> mutable_built;
    for (int attempt = 0; attempt < 2; ++attempt) {
      if (attempt == 1) {
        if (req_cols.size() <= missing_cols.size()) {
          break;
        }
        static_cast<void>(table.EvictIdleColumnarHeadroom(size_t{256} << 20));
      }
      auto built = BuildLSTableStoreImpl(
          txn, table, &missing_cols, LSTableStore::kBuildByteLimit,
          /*cache_in_table=*/false, &mutable_built);
      if (built != nullptr && !mutable_built) {
        return built;
      }
      if (mutable_built) {
        break;
      }
    }
    if (!mutable_built) {
      if (missing_cols.size() == 1 && table.LayoutGeneration() == generation) {
        table.NoteLSTableColumnRejected(missing_cols[0], generation);
      }
      return nullptr;
    }
    ExtractColumnsFromStore(*mutable_built, table, generation, missing_cols,
                            &layout, &col_entries);
    if (std::ranges::any_of(missing_cols, [&](slot_t mc) {
          return col_entries[mc] == nullptr;
        })) {
      return nullptr;
    }
  }
  return publish_view(layout, col_entries, false);
}

bool ProveInt64BlocksUnique(uint64_t total_rows,
                            std::span<const LSTableColumnBlock* const> blocks,
                            std::span<const uint32_t> row_counts,
                            size_t max_scratch_bytes) noexcept {
  if (total_rows == 0 || blocks.size() != row_counts.size() ||
      !Transaction::CheckThreadStatementTimeout().ok()) {
    return false;
  }
  try {
    const size_t scratch_cap =
        max_scratch_bytes > 0
            ? max_scratch_bytes
            : std::min<size_t>(
                  size_t{64} << 20,
                  std::max<size_t>(size_t{4} << 10, ColumnarPoolCap() / 8));
    const size_t scratch_rows = scratch_cap / sizeof(int64_t);

    uint64_t sum_rows = 0;
    size_t nonempty_blocks = 0;
    bool all_have_min_max = true;
    int64_t global_min = std::numeric_limits<int64_t>::max();
    int64_t global_max = std::numeric_limits<int64_t>::min();
    for (size_t bi = 0; bi < blocks.size(); ++bi) {
      const uint32_t n = row_counts[bi];
      if (n > total_rows - sum_rows) {
        return false;
      }
      sum_rows += n;
      if (n == 0) {
        continue;
      }
      ++nonempty_blocks;
      if (blocks[bi] == nullptr) {
        return false;
      }
      const LSTableColumnBlock& b = *blocks[bi];
      if (b.has_null || b.is_unsigned) {
        return false;
      }
      if (!b.int_cells.empty()) {
        if (b.int_cells.size() < n) {
          return false;
        }
      } else {
        const bool ok_for = b.for_width == 0 || b.for_width == 1 ||
                            b.for_width == 2 || b.for_width == 4;
        if (b.dict != nullptr || !ok_for ||
            b.for_bytes.size() < size_t{n} * b.for_width) {
          return false;
        }
        if (b.for_width == 0 && n > 1) {
          return false;
        }
      }
      if (b.has_min_max) {
        if (b.min_int > b.max_int) {
          return false;
        }
        const uint64_t bspan =
            static_cast<uint64_t>(b.max_int) - static_cast<uint64_t>(b.min_int);
        if (bspan < uint64_t{n - 1}) {
          return false;
        }
        global_min = std::min(global_min, b.min_int);
        global_max = std::max(global_max, b.max_int);
      } else {
        all_have_min_max = false;
      }
    }
    if (sum_rows != total_rows) {
      return false;
    }
    if (total_rows == 1) {
      return true;
    }
    if (all_have_min_max) {
      if (global_min > global_max) {
        return false;
      }
      const uint64_t global_span =
          static_cast<uint64_t>(global_max) - static_cast<uint64_t>(global_min);
      if (global_span < total_rows - 1) {
        return false;
      }
      // Tier 1: if block [min, max] ranges are pairwise disjoint, prove each
      // block independently (O(1) memory for strictly ordered blocks, at most
      // one block in scratch otherwise). Re-check every cell against its
      // block's [min, max] so corrupt metadata cannot cause a false proof.
      struct BlockRange {
        int64_t min_int;
        int64_t max_int;
        size_t bi;
        uint32_t rows;
      };
      ProcessMemoryCharge ranges_charge(MemoryPoolKind::kColumnar);
      const size_t ranges_bytes = nonempty_blocks * sizeof(BlockRange);
      if (ranges_charge.TryAdd(ranges_bytes)) {
        std::vector<BlockRange> ranges;
        ranges.reserve(nonempty_blocks);
        for (size_t bi = 0; bi < blocks.size(); ++bi) {
          if (row_counts[bi] > 0) {
            const LSTableColumnBlock& b = *blocks[bi];
            ranges.push_back({b.min_int, b.max_int, bi, row_counts[bi]});
          }
        }
        std::sort(ranges.begin(), ranges.end(),
                  [](const BlockRange& a, const BlockRange& b) {
                    return a.min_int != b.min_int ? a.min_int < b.min_int
                                                  : a.max_int < b.max_int;
                  });
        bool disjoint = true;
        for (size_t i = 1; i < ranges.size(); ++i) {
          if (ranges[i - 1].max_int >= ranges[i].min_int) {
            disjoint = false;
            break;
          }
        }
        if (disjoint) {
          ProcessMemoryCharge blk_charge(MemoryPoolKind::kColumnar);
          std::vector<int64_t> blk_buf;
          uint32_t max_unsorted_rows = 0;
          bool all_blocks_checked = true;
          for (size_t i = 0; i < ranges.size(); ++i) {
            if ((i & 63U) == 0 &&
                !Transaction::CheckThreadStatementTimeout().ok()) {
              return false;
            }
            const BlockRange& r = ranges[i];
            const LSTableColumnBlock& b = *blocks[r.bi];
            int64_t prev = b.IntAt(0);
            if (prev < r.min_int || prev > r.max_int) {
              return false;
            }
            bool inc = true;
            bool dec = true;
            for (uint32_t j = 1; j < r.rows; ++j) {
              const int64_t v = b.IntAt(j);
              if (v < r.min_int || v > r.max_int || v == prev) {
                return false;
              }
              inc = inc && (v > prev);
              dec = dec && (v < prev);
              prev = v;
            }
            if (inc || dec) {
              continue;
            }
            if (r.rows > max_unsorted_rows) {
              const size_t need = size_t{r.rows} * sizeof(int64_t);
              if (need > scratch_cap) {
                all_blocks_checked = false;
                break;
              }
              const size_t delta = need - blk_charge.Bytes();
              if (delta > 0 && !blk_charge.TryAdd(delta)) {
                all_blocks_checked = false;
                break;
              }
              std::vector<int64_t>().swap(blk_buf);
              blk_buf.resize(r.rows);
              max_unsorted_rows = r.rows;
            } else {
              blk_buf.resize(r.rows);
            }
            for (uint32_t j = 0; j < r.rows; ++j) {
              blk_buf[j] = b.IntAt(j);
            }
            std::ranges::sort(blk_buf);
            if (std::ranges::adjacent_find(blk_buf) != blk_buf.end()) {
              return false;
            }
          }
          if (all_blocks_checked) {
            return true;
          }
        }
      }
    }

    // Fast prefix duplicate rejection before allocating larger buffers.
    const size_t sample = static_cast<size_t>(
        std::min<uint64_t>(total_rows, std::min<size_t>(4096, scratch_rows)));
    if (sample >= 2) {
      ProcessMemoryCharge sample_charge(MemoryPoolKind::kColumnar);
      if (sample_charge.TryAdd(sample * sizeof(int64_t))) {
        std::vector<int64_t> vals;
        vals.reserve(sample);
        for (size_t bi = 0; bi < blocks.size() && vals.size() < sample; ++bi) {
          const uint32_t n = row_counts[bi];
          const LSTableColumnBlock* b = blocks[bi];
          for (uint32_t j = 0; j < n && vals.size() < sample; ++j) {
            vals.push_back(b->IntAt(j));
          }
        }
        std::ranges::sort(vals);
        if (std::ranges::adjacent_find(vals) != vals.end()) {
          return false;
        }
        if (sample == total_rows) {
          return true;
        }
      }
    }

    // Tier 2: dense global bitset (1 bit per distinct value in [min, max]).
    if (all_have_min_max) {
      const uint64_t global_span =
          static_cast<uint64_t>(global_max) - static_cast<uint64_t>(global_min);
      const uint64_t words_u64 = (global_span >> 6U) + 1ULL;
      if (words_u64 <= scratch_cap / sizeof(uint64_t)) {
        const auto words = static_cast<size_t>(words_u64);
        ProcessMemoryCharge bit_charge(MemoryPoolKind::kColumnar);
        if (bit_charge.TryAdd(words * sizeof(uint64_t))) {
          std::vector<uint64_t> seen(words, 0ULL);
          const auto base_u = static_cast<uint64_t>(global_min);
          for (size_t bi = 0; bi < blocks.size(); ++bi) {
            if ((bi & 63U) == 0 &&
                !Transaction::CheckThreadStatementTimeout().ok()) {
              return false;
            }
            const uint32_t n = row_counts[bi];
            if (n == 0) {
              continue;
            }
            const LSTableColumnBlock& b = *blocks[bi];
            for (uint32_t j = 0; j < n; ++j) {
              const int64_t v = b.IntAt(j);
              if (v < global_min || v > global_max) {
                return false;
              }
              const uint64_t off = static_cast<uint64_t>(v) - base_u;
              const uint64_t mask = uint64_t{1} << (off & 63U);
              uint64_t& w = seen[static_cast<size_t>(off >> 6U)];
              if ((w & mask) != 0) {
                return false;
              }
              w |= mask;
            }
          }
          return true;
        }
      }
    }

    // Tier 3: single-shot sort when the entire column fits in scratch.
    if (scratch_rows > 0 && total_rows <= scratch_rows) {
      const auto total = static_cast<size_t>(total_rows);
      ProcessMemoryCharge sort_charge(MemoryPoolKind::kColumnar);
      if (sort_charge.TryAdd(total * sizeof(int64_t))) {
        std::vector<int64_t> vals;
        vals.reserve(total);
        for (size_t bi = 0; bi < blocks.size(); ++bi) {
          if ((bi & 63U) == 0 &&
              !Transaction::CheckThreadStatementTimeout().ok()) {
            return false;
          }
          const uint32_t n = row_counts[bi];
          if (n == 0) {
            continue;
          }
          const LSTableColumnBlock& b = *blocks[bi];
          for (uint32_t j = 0; j < n; ++j) {
            vals.push_back(b.IntAt(j));
          }
        }
        std::ranges::sort(vals);
        return std::ranges::adjacent_find(vals) == vals.end();
      }
      return false;
    }

    // Tier 4: bounded hash-radix partitioned sort for sparse overlapping
    // columns larger than a single scratch buffer.
    constexpr size_t kBuckets = 64;
    if (scratch_rows == 0 ||
        total_rows > uint64_t{kBuckets} * uint64_t{scratch_rows}) {
      return false;
    }
    std::array<uint64_t, kBuckets> counts{};
    for (size_t bi = 0; bi < blocks.size(); ++bi) {
      if ((bi & 63U) == 0 && !Transaction::CheckThreadStatementTimeout().ok()) {
        return false;
      }
      const uint32_t n = row_counts[bi];
      if (n == 0) {
        continue;
      }
      const LSTableColumnBlock& b = *blocks[bi];
      for (uint32_t j = 0; j < n; ++j) {
        const size_t bucket = static_cast<size_t>(SplitMix64Finalizer(
                                  static_cast<uint64_t>(b.IntAt(j)))) &
                              (kBuckets - 1);
        ++counts[bucket];
      }
    }
    for (uint64_t c : counts) {
      if (c > scratch_rows) {
        return false;
      }
    }
    struct Wave {
      size_t lo;
      size_t hi;
    };
    std::array<Wave, kBuckets> waves{};
    size_t wave_count = 0;
    size_t max_wave_rows = 0;
    for (size_t b = 0; b < kBuckets;) {
      const size_t lo = b;
      size_t rows = 0;
      while (b < kBuckets && counts[b] <= scratch_rows - rows) {
        rows += static_cast<size_t>(counts[b++]);
      }
      if (rows > 0) {
        waves[wave_count++] = {lo, b};
        max_wave_rows = std::max(max_wave_rows, rows);
      }
    }
    ProcessMemoryCharge wave_charge(MemoryPoolKind::kColumnar);
    if (!wave_charge.TryAdd(max_wave_rows * sizeof(int64_t))) {
      return false;
    }
    std::vector<int64_t> buf(max_wave_rows);
    for (size_t wi = 0; wi < wave_count; ++wi) {
      if (!Transaction::CheckThreadStatementTimeout().ok()) {
        return false;
      }
      const size_t lo = waves[wi].lo;
      const size_t hi = waves[wi].hi;
      std::array<size_t, kBuckets> offs{};
      std::array<size_t, kBuckets> write{};
      size_t cursor = 0;
      for (size_t b = lo; b < hi; ++b) {
        offs[b] = cursor;
        write[b] = cursor;
        cursor += static_cast<size_t>(counts[b]);
      }
      for (size_t bi = 0; bi < blocks.size(); ++bi) {
        if ((bi & 63U) == 0 &&
            !Transaction::CheckThreadStatementTimeout().ok()) {
          return false;
        }
        const uint32_t n = row_counts[bi];
        if (n == 0) {
          continue;
        }
        const LSTableColumnBlock& blk = *blocks[bi];
        for (uint32_t j = 0; j < n; ++j) {
          const int64_t v = blk.IntAt(j);
          const size_t bucket = static_cast<size_t>(SplitMix64Finalizer(
                                    static_cast<uint64_t>(v))) &
                                (kBuckets - 1);
          if (bucket >= lo && bucket < hi) {
            buf[write[bucket]++] = v;
          }
        }
      }
      for (size_t b = lo; b < hi; ++b) {
        auto begin = buf.begin() + static_cast<std::ptrdiff_t>(offs[b]);
        auto end = buf.begin() + static_cast<std::ptrdiff_t>(write[b]);
        std::sort(begin, end);
        if (std::adjacent_find(begin, end) != end) {
          return false;
        }
      }
    }
    return true;
  } catch (const std::bad_alloc&) {
    return false;
  }
}

}  // namespace tinylamb
