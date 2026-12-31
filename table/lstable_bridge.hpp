/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#ifndef TINYLAMB_LSTABLE_BRIDGE_HPP
#define TINYLAMB_LSTABLE_BRIDGE_HPP

#include <array>
#include <atomic>
#include <bit>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <functional>
#include <limits>
#include <memory>
#include <mutex>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>

#include "common/constants.hpp"
#include "common/memory_budget.hpp"
#include "common/platform/endian.hpp"
#include "common/platform/file_io.hpp"
#include "common/query_grant.hpp"
#include "common/runtime_filter.hpp"
#include "common/value_type.hpp"
#include "page/row_position.hpp"
#include "table/full_scan_iterator.hpp"
#include "table/pax_chunk/pax_chunk.hpp"
#include "type/date.hpp"
#include "type/numeric.hpp"
#include "type/row.hpp"
#include "type/schema.hpp"

namespace tinylamb {

class Table;
class TlcsFile;
class Transaction;

struct LSTableColumnDictionary {
  static constexpr uint8_t kNullCode = 0xFFU;
  static constexpr size_t kMaxEntries = 254;
  // Process-wide unique identity minted once per immutable dictionary instance
  // via NextDictionaryId() (0 = none/unidentified). Preserved across views.
  uint64_t dict_id{0};
  bool active{false};
  // Wide dictionaries keep active false: 8-bit kernels use 256-entry masks.
  uint8_t wide_code_bytes{0};
  // Wide codes may use their exact bit width instead of the logical
  // 2/4-byte lane width. NULL uses the dictionary entry count.
  uint8_t packed_code_bits{0};
  // True only after every distinct byte string has been checked against
  // Value equality. Interval-equivalent spellings otherwise remain peers.
  bool bytewise_equality{false};
  // Strict ORDER BY proof under the uncollated string comparator.
  bool codes_follow_string_order{false};
  bool all_single_byte{false};
  bool ascii_only{false};
  ValueType value_type{ValueType::kVarChar};
  bool all_canonical_utc_timestamps{false};
  size_t packed_code_count{0};
  // Own the 8-bit stream once per column; page blocks borrow subspans.
  std::vector<uint8_t> narrow_codes;
  // Wide code streams follow physical block/row order. Page blocks keep
  // offsets into this owner. Packed streams are little-endian, with seven
  // zero padding bytes for a safe unaligned 64-bit read at the final row.
  std::vector<uint8_t> wide_codes;
  std::vector<std::string> entries;
  // Exact physical code frequencies and encounter positions, built together
  // with encoding. Snapshot-owned metadata, independent of SQL expressions.
  // The final slot represents NULL. Empty vectors mean no summary was kept.
  std::vector<int64_t> code_counts;
  std::vector<uint64_t> code_first_row;
  std::vector<uint32_t> encounter_codes;
  std::vector<int64_t> int_entries;
  std::vector<double> double_entries;
  // Zero-copy views for persistent memory-mapped `.tlcs` stores.
  std::span<const uint8_t> narrow_codes_view{};
  std::span<const uint8_t> wide_codes_view{};
  std::span<const uint64_t> flat_str_offsets{};
  std::span<const char> flat_str_bytes{};
  std::span<const int64_t> int_entries_view{};
  std::span<const double> double_entries_view{};
  std::span<const uint8_t> utc_minute_of_hour_view{};
  std::span<const uint32_t> utc_minute_bucket_view{};
  std::span<const uint32_t> utc_minute_exemplar_code_view{};
  std::array<uint8_t, 256> single_byte_chars{};
  std::shared_ptr<const std::vector<std::string>> shared_entries;

  void ComputeAsciiOnly() noexcept {
    if (value_type != ValueType::kVarChar && value_type != ValueType::kBytes) {
      ascii_only = false;
      return;
    }
    const size_t cnt = StringEntryCount();
    if (cnt == 0) {
      ascii_only = false;
      return;
    }
    for (size_t i = 0; i < cnt; ++i) {
      for (char ch : StringEntryAt(i)) {
        if ((static_cast<unsigned char>(ch) & 0x80U) != 0U) {
          ascii_only = false;
          return;
        }
      }
    }
    ascii_only = true;
  }

  void PopulateSharedEntries() {
    ComputeAsciiOnly();
    if (!active || value_type != ValueType::kVarChar) {
      shared_entries.reset();
      return;
    }
    const size_t cnt = StringEntryCount();
    if (cnt == 0 || cnt > kMaxEntries) {
      shared_entries.reset();
      return;
    }
    auto v = std::make_shared<std::vector<std::string>>();
    v->reserve(cnt);
    for (size_t i = 0; i < cnt; ++i) {
      v->emplace_back(StringEntryAt(i));
    }
    shared_entries = std::move(v);
  }

  [[nodiscard]] std::span<const uint8_t> NarrowCodes() const noexcept {
    return !narrow_codes_view.empty() ? narrow_codes_view
                                      : std::span<const uint8_t>(narrow_codes);
  }

  [[nodiscard]] std::span<const uint8_t> WideCodes() const noexcept {
    return !wide_codes_view.empty() ? wide_codes_view
                                    : std::span<const uint8_t>(wide_codes);
  }

  [[nodiscard]] size_t StringEntryCount() const noexcept {
    return !flat_str_offsets.empty() ? (flat_str_offsets.size() - 1)
                                     : entries.size();
  }

  [[nodiscard]] std::string_view StringEntryAt(size_t code) const noexcept {
    if (!flat_str_offsets.empty()) {
      if (code >= StringEntryCount()) {
        return {};
      }
      const uint64_t b = flat_str_offsets[code];
      const uint64_t e = flat_str_offsets[code + 1];
      if (b >= e || e > flat_str_bytes.size()) {
        return {};
      }
      return {flat_str_bytes.data() + b, static_cast<size_t>(e - b)};
    }
    return code < entries.size() ? std::string_view(entries[code])
                                 : std::string_view{};
  }

  [[nodiscard]] std::span<const int64_t> IntEntries() const noexcept {
    return !int_entries_view.empty() ? int_entries_view
                                     : std::span<const int64_t>(int_entries);
  }

  [[nodiscard]] size_t IntEntryCount() const noexcept {
    return IntEntries().size();
  }

  [[nodiscard]] int64_t IntEntryAt(size_t code) const noexcept {
    const auto values = IntEntries();
    // Match the numeric block decoder's fallback for absent codes.
    return code < values.size() ? values[code] : 0;
  }

  [[nodiscard]] std::span<const double> DoubleEntries() const noexcept {
    return !double_entries_view.empty()
               ? double_entries_view
               : std::span<const double>(double_entries);
  }

  [[nodiscard]] size_t DoubleEntryCount() const noexcept {
    return DoubleEntries().size();
  }

  [[nodiscard]] size_t DictionaryCodeCount() const noexcept {
    return active                  ? NarrowCodes().size()
           : packed_code_bits != 0 ? packed_code_count
           : wide_code_bytes != 0  ? WideCodes().size() / wide_code_bytes
                                   : 0;
  }

  [[nodiscard]] uint32_t DictionaryCodeAt(size_t row) const noexcept {
    if (row >= DictionaryCodeCount()) {
      return UINT32_MAX;
    }
    if (active) {
      return NarrowCodes()[row];
    }
    const auto wc = WideCodes();
    if (packed_code_bits != 0) {
      size_t bit = 0;
      if (packed_code_bits > 32 ||
          __builtin_mul_overflow(row, static_cast<size_t>(packed_code_bits),
                                 &bit)) {
        return UINT32_MAX;
      }
      const size_t offset = bit / 8;
      uint64_t word = 0;
      if (offset > wc.size() || sizeof(word) > wc.size() - offset) {
        return UINT32_MAX;
      }
      std::memcpy(&word, wc.data() + offset, sizeof(word));
      return static_cast<uint32_t>((le64toh(word) >> (bit % 8)) &
                                   ((uint64_t{1} << packed_code_bits) - 1));
    }
    if (wide_code_bytes != 2 && wide_code_bytes != 4) {
      return UINT32_MAX;
    }
    const auto* data = wc.data() + (row * wide_code_bytes);
    if (wide_code_bytes == 2) {
      uint16_t code = 0;
      std::memcpy(&code, data, sizeof(code));
      return code;
    }
    uint32_t code = 0;
    std::memcpy(&code, data, sizeof(code));
    return code;
  }
};

// Physical storage layout for uniform-scale ValueType::kNumeric columns inside
// LSTable/TLCS (mirrors expression/data_chunk.hpp's DecimalLayout without
// introducing a table -> expression layering edge).
enum class LSTableDecimalKind : uint8_t {
  kNone = 0,
  kDec64 = 1,   // p <= 18, scale <= 9, |unscaled| < 10^18 (int64_t, 8B/row).
  kDec128 = 2,  // 19 <= p <= 38, scale <= 9, |unscaled| < 10^38 (16B/row).
};

inline constexpr uint8_t kLSTableDecimal64MaxPrecision = 18;
inline constexpr int64_t kLSTableDecimal64MaxUnscaled =
    999'999'999'999'999'999LL;
inline constexpr int64_t kLSTableDecimal64MinUnscaled =
    -999'999'999'999'999'999LL;

struct LSTableDecimalSpec {
  LSTableDecimalKind kind{LSTableDecimalKind::kNone};
  uint8_t precision{0};
  uint8_t scale{Column::kUnspecifiedNumericScale};

  [[nodiscard]] constexpr bool operator==(
      const LSTableDecimalSpec&) const noexcept = default;
};

[[nodiscard]] constexpr bool IsValidLSTableDecimal64Unscaled(
    int64_t v) noexcept {
  return v >= kLSTableDecimal64MinUnscaled && v <= kLSTableDecimal64MaxUnscaled;
}

[[nodiscard]] constexpr bool FitsLSTableDecimal64(
    const Numeric128& n, int64_t* out = nullptr) noexcept {
  const int64_t hi = n.RawHi();
  const uint64_t lo = n.RawLo();
  if (hi == 0 && lo <= static_cast<uint64_t>(kLSTableDecimal64MaxUnscaled)) {
    if (out != nullptr) {
      *out = static_cast<int64_t>(lo);
    }
    return true;
  }
  if (hi == -1 && lo >= static_cast<uint64_t>(kLSTableDecimal64MinUnscaled)) {
    if (out != nullptr) {
      *out = static_cast<int64_t>(lo);
    }
    return true;
  }
  return false;
}

[[nodiscard]] constexpr Numeric128 LSTableDecimal64ToNumeric(
    int64_t v, uint8_t scale) noexcept {
  return Numeric128::FromRaw(v < 0 ? int64_t{-1} : int64_t{0},
                             static_cast<uint64_t>(v), scale);
}

struct alignas(16) LSTableDecimal128 {
  uint64_t lo{0};
  int64_t hi{0};

  [[nodiscard]] constexpr bool operator==(
      const LSTableDecimal128&) const noexcept = default;

  [[nodiscard]] static constexpr LSTableDecimal128 FromInt64(
      int64_t v) noexcept {
    return {static_cast<uint64_t>(v), v < 0 ? int64_t{-1} : int64_t{0}};
  }
  [[nodiscard]] static constexpr LSTableDecimal128 FromNumeric(
      const Numeric128& n) noexcept {
    return {n.RawLo(), n.RawHi()};
  }
  [[nodiscard]] constexpr Numeric128 ToNumeric(uint8_t scale) const noexcept {
    return Numeric128::FromRaw(hi, lo, scale);
  }
  [[nodiscard]] constexpr bool FitsInt64() const noexcept {
    const int64_t sign_hi =
        static_cast<int64_t>(lo) < 0 ? int64_t{-1} : int64_t{0};
    return hi == sign_hi;
  }
};
static_assert(sizeof(LSTableDecimal128) == 16);
static_assert(alignof(LSTableDecimal128) == 16);
static_assert(std::is_standard_layout_v<LSTableDecimal128>);
static_assert(std::is_trivially_copyable_v<LSTableDecimal128>);
static_assert(offsetof(LSTableDecimal128, lo) == 0);
static_assert(offsetof(LSTableDecimal128, hi) == 8);
static_assert(std::has_unique_object_representations_v<LSTableDecimal128>);

[[nodiscard]] constexpr bool IsValidLSTableDecimal128(
    LSTableDecimal128 b) noexcept {
  // Exact check for |((hi << 64) | lo)| < 10^38 without UB on INT128_MIN.
  constexpr uint64_t kBoundHi = 0x4b3b4ca85a86c47aULL;
  constexpr uint64_t kBoundLo = 0x098a224000000000ULL;
  auto mag_hi = static_cast<uint64_t>(b.hi);
  uint64_t mag_lo = b.lo;
  if (b.hi < 0) {
    mag_lo = ~mag_lo + 1ULL;
    mag_hi = ~mag_hi + (mag_lo == 0 ? 1ULL : 0ULL);
  }
  return mag_hi < kBoundHi || (mag_hi == kBoundHi && mag_lo < kBoundLo);
}

[[nodiscard]] constexpr LSTableDecimalSpec MakeLSTableDecimalSpec(
    uint8_t precision, uint8_t scale) noexcept {
  if (precision < 1 || precision > Numeric128::kMaxPrecision ||
      scale > Numeric128::kMaxNumericScale || scale > precision) {
    return {};
  }
  return {.kind = precision <= kLSTableDecimal64MaxPrecision
                      ? LSTableDecimalKind::kDec64
                      : LSTableDecimalKind::kDec128,
          .precision = precision,
          .scale = scale};
}

[[nodiscard]] inline LSTableDecimalSpec ClassifyLSTableDecimal(
    const Column& col) noexcept {
  if (col.Type() != ValueType::kNumeric ||
      col.GetDeclaredNumericKind() != DeclaredNumericKind::kNumeric) {
    return {};
  }
  // Bare NUMERIC has precision=0 and no explicit scale; Column::ValidateAnd-
  // CoerceValue (and TPC-H ingestion) normalizes it to NUMERIC(38, 9).
  if (col.NumericPrecision() == 0 && !col.HasNumericScale()) {
    return MakeLSTableDecimalSpec(Numeric128::kDefaultPrecision,
                                  Numeric128::kDefaultScale);
  }
  if (!col.HasNumericScale()) {
    return {};
  }
  return MakeLSTableDecimalSpec(col.NumericPrecision(), col.NumericScale());
}

struct LSTableColumnBlock {
  ValueType type{ValueType::kNull};
  bool is_unsigned{false};
  LSTableDecimalKind decimal_kind{LSTableDecimalKind::kNone};
  uint8_t decimal_scale{Column::kUnspecifiedNumericScale};
  bool has_null{false};
  bool has_min_max{false};
  bool has_double_min_max{false};
  bool has_nan{false};
  bool all_single_byte_varchar{false};
  uint8_t for_width{0};
  int64_t for_base{0};
  int64_t min_int{std::numeric_limits<int64_t>::max()};
  int64_t max_int{std::numeric_limits<int64_t>::min()};
  double min_double{std::numeric_limits<double>::infinity()};
  double max_double{-std::numeric_limits<double>::infinity()};
  const LSTableColumnDictionary* dict{nullptr};
  size_t wide_code_begin{0};
  size_t wide_code_count{0};
  std::array<uint64_t, 4> dict_mask{};
  std::span<const uint8_t> dict_codes;
  std::vector<uint16_t> for16_codes;
  std::span<const int64_t> int_cells;
  std::vector<TimestampValue> timestamps;
  std::vector<LSTableDecimal128> decimals128;
  std::vector<uint8_t> varchar_bytes;
  std::vector<uint32_t> varchar_ends;
  std::vector<uint8_t> nulls;
  // Zero-copy views and per-granule synopses for `.tlcs` blocks.
  bool is_const_code{false};
  bool has_code_min_max{false};
  uint32_t const_code{UINT32_MAX};
  uint32_t min_code{UINT32_MAX};
  uint32_t max_code{0};
  uint32_t min_nonzero_code{UINT32_MAX};
  std::span<const uint8_t> for_bytes{};
  std::span<const uint8_t> nulls_view{};
  std::span<const TimestampValue> timestamps_view{};
  std::span<const LSTableDecimal128> decimals128_view{};
  std::span<const uint8_t> varchar_bytes_view{};
  std::span<const uint32_t> varchar_ends_view{};
  // LSTable-native 11-scheme adaptive PAX representation for this block.
  // `pax_native` holds owned blocks for in-memory stores; `pax_native_bytes`
  // holds a zero-copy mmap slice of serialized `kPaxNative*` bytes for `.tlcs`.
  std::shared_ptr<const PaxNativeBlock> pax_native;
  std::span<const uint8_t> pax_native_bytes{};
  PaxChunk::Scheme pax_scheme{PaxChunk::Scheme::kPlain};

  // Owned vectors back stores built in memory; persistent `.tlcs` stores
  // leave them empty and expose zero-copy views instead. Readers must go
  // through these accessors rather than the raw vectors.
  [[nodiscard]] std::span<const uint8_t> Nulls() const noexcept {
    return !nulls_view.empty() ? nulls_view : std::span<const uint8_t>(nulls);
  }
  [[nodiscard]] std::span<const TimestampValue> Timestamps() const noexcept {
    return !timestamps_view.empty()
               ? timestamps_view
               : std::span<const TimestampValue>(timestamps);
  }
  [[nodiscard]] TimestampValue TimestampAt(size_t row) const noexcept {
    const std::span<const TimestampValue> ts = Timestamps();
    return row < ts.size() ? ts[row] : TimestampValue{};
  }
  [[nodiscard]] std::span<const LSTableDecimal128> Decimals128()
      const noexcept {
    return !decimals128_view.empty()
               ? decimals128_view
               : std::span<const LSTableDecimal128>(decimals128);
  }
  [[nodiscard]] LSTableDecimal128 Decimal128At(size_t row) const noexcept {
    const std::span<const LSTableDecimal128> d = Decimals128();
    return row < d.size() ? d[row] : LSTableDecimal128{};
  }
  [[nodiscard]] std::span<const uint8_t> VarcharBytes() const noexcept {
    return !varchar_bytes_view.empty()
               ? varchar_bytes_view
               : std::span<const uint8_t>(varchar_bytes);
  }
  [[nodiscard]] std::span<const uint32_t> VarcharEnds() const noexcept {
    return !varchar_ends_view.empty() ? varchar_ends_view
                                      : std::span<const uint32_t>(varchar_ends);
  }

  [[nodiscard]] bool IsNull(size_t row) const noexcept {
    if (!has_null) {
      return false;
    }
    const std::span<const uint8_t> n = Nulls();
    return row < n.size() && n[row] != 0;
  }

  [[nodiscard]] bool HasRawIntCells() const noexcept {
    return !int_cells.empty();
  }

  [[nodiscard]] int64_t IntAt(size_t row) const noexcept {
    if (!int_cells.empty()) {
      return int_cells[row];
    }
    const auto load = [&]<typename T>() noexcept {
      T v = 0;
      std::memcpy(&v, for_bytes.data() + (row * sizeof(T)), sizeof(T));
      return static_cast<int64_t>(static_cast<uint64_t>(for_base) + v);
    };
    return for_width == 0   ? for_base
           : for_width == 1 ? load.template operator()<uint8_t>()
           : for_width == 2 ? load.template operator()<uint16_t>()
           : for_width == 4 ? load.template operator()<uint32_t>()
                            : 0;
  }

  [[nodiscard]] Numeric128 NumericAt(size_t row) const noexcept {
    if (decimal_kind == LSTableDecimalKind::kDec64) {
      return LSTableDecimal64ToNumeric(IntAt(row), decimal_scale);
    }
    if (decimal_kind == LSTableDecimalKind::kDec128) {
      return Decimal128At(row).ToNumeric(decimal_scale);
    }
    return Numeric128{};
  }

  void MaterializeIntSlice(size_t r0, size_t count,
                           int64_t* __restrict dst) const noexcept {
    if (!int_cells.empty()) {
      std::memcpy(dst, int_cells.data() + r0, count * sizeof(int64_t));
      return;
    }
    const auto base_u = static_cast<uint64_t>(for_base);
    const auto unpack = [&]<typename T>() noexcept {
      const auto* __restrict src = for_bytes.data() + (r0 * sizeof(T));
      for (size_t i = 0; i < count; ++i) {
        T offset = 0;
        std::memcpy(&offset, src + (i * sizeof(T)), sizeof(T));
        dst[i] = static_cast<int64_t>(base_u + offset);
      }
    };
    if (for_width == 0) {
      for (size_t i = 0; i < count; ++i) {
        dst[i] = for_base;
      }
    } else if (for_width == 1) {
      unpack.template operator()<uint8_t>();
    } else if (for_width == 2) {
      unpack.template operator()<uint16_t>();
    } else if (for_width == 4) {
      unpack.template operator()<uint32_t>();
    } else {
      std::memset(dst, 0, count * sizeof(int64_t));
    }
  }

  [[nodiscard]] std::string_view VarcharAt(size_t row) const noexcept {
    if (dict != nullptr && dict->active) {
      if (!is_const_code && row >= dict_codes.size()) {
        return {};
      }
      return dict->StringEntryAt(is_const_code ? const_code : dict_codes[row]);
    }
    if (dict != nullptr &&
        (dict->packed_code_bits != 0 || dict->wide_code_bytes != 0)) {
      return dict->StringEntryAt(is_const_code ? const_code
                                               : DictionaryCodeAt(row));
    }
    const std::span<const uint32_t> ends = VarcharEnds();
    const std::span<const uint8_t> bytes = VarcharBytes();
    if (row >= ends.size()) {
      return {};
    }
    const uint32_t begin = row == 0 ? 0U : ends[row - 1];
    const uint32_t end = ends[row];
    return (end < begin || end > bytes.size())
               ? std::string_view{}
               : std::string_view(
                     reinterpret_cast<const char*>(bytes.data()) + begin,
                     end - begin);
  }

  [[nodiscard]] uint32_t DictionaryCodeAt(size_t row) const noexcept {
    if (is_const_code) {
      return const_code;
    }
    if (row < dict_codes.size()) {
      return dict_codes[row];
    }
    if (dict == nullptr || row >= wide_code_count) {
      return UINT32_MAX;
    }
    return dict->DictionaryCodeAt(wide_code_begin + row);
  }
};

// Indexed by the original table column number, with storage only for loaded
// columns. The optional offset map belongs to the enclosing immutable store,
// just like dictionary pointers and numeric spans in LSTableColumnBlock.
class LSTableBlockColumns {
 public:
  void resize(size_t count) {
    offsets_ = {};
    values_.resize(count);
  }
  void Project(std::span<const size_t> offsets, size_t count) {
    offsets_ = offsets;
    values_.resize(count);
  }
  [[nodiscard]] size_t size() const {
    return offsets_.empty() ? values_.size() : offsets_.size();
  }
  [[nodiscard]] bool Contains(size_t column) const noexcept {
    return offsets_.empty() ? column < values_.size()
                            : (column < offsets_.size() &&
                               offsets_[column] < values_.size());
  }
  LSTableColumnBlock& operator[](size_t column) {
    return offsets_.empty() ? values_[column] : values_.at(offsets_[column]);
  }
  const LSTableColumnBlock& operator[](size_t column) const {
    return offsets_.empty() ? values_[column] : values_.at(offsets_[column]);
  }
  [[nodiscard]] std::span<LSTableColumnBlock> Stored() { return values_; }
  [[nodiscard]] std::span<const LSTableColumnBlock> Stored() const {
    return values_;
  }

 private:
  std::span<const size_t> offsets_{};
  std::vector<LSTableColumnBlock> values_;
};

struct LSTablePageBlock {
  page_id_t page_id{0};
  lsn_t page_lsn{0};
  uint32_t row_count{0};
  bool has_any_null{false};
  bool identity_slots{false};
  std::vector<slot_t> slots;
  LSTableBlockColumns columns;

  [[nodiscard]] slot_t SlotAt(uint32_t row) const noexcept {
    return identity_slots ? static_cast<slot_t>(row) : slots[row];
  }

  [[nodiscard]] bool MatchesZoneMaps(
      const std::vector<IntegerPeekCompare>* peek_compares,
      const RuntimeFilterGroup* runtime_filter,
      std::optional<slot_t> runtime_filter_column,
      std::span<const std::pair<slot_t, const RuntimeFilterGroup*>>
          extra_runtime_filters = {}) const noexcept;
};

struct LSTableBlockLayout {
  uint64_t generation{0};
  page_id_t first_pid{0};
  txn_id_t uncommitted_owner_txn{0};
  uint64_t total_rows{0};
  std::optional<Schema> lstable_schema;
  bool has_unsigned_column{false};
  bool is_persistent_tlcs{false};
  std::vector<uint32_t> block_row_counts;
  std::vector<lsn_t> block_page_lsns;
  std::vector<uint8_t> block_identity_slots;
  std::vector<std::vector<slot_t>> block_slots;
  std::vector<page_id_t> page_ids;
  std::vector<uint32_t> flat_page_to_block;
  std::unordered_map<page_id_t, size_t> page_to_block;
  std::shared_ptr<const platform::MemoryMap> backing_mmap;
  std::shared_ptr<const std::string> owned_column_stats;
  std::string_view serialized_column_stats;
  std::shared_ptr<ProcessMemoryCharge> memory_charge;
};

struct LSTableLazyDecodedBlock {
  // Charges are declared first so they are released only after the buffers
  // below have been freed.
  std::unique_ptr<QueryMemoryGrant::LocalBatchCache> grant_charge;
  std::shared_ptr<ProcessMemoryCharge> memory_charge;
  LSTableColumnBlock block;
  // NOLINTNEXTLINE(modernize-avoid-c-arrays): runtime-sized cache payload.
  std::unique_ptr<int64_t[]> owned_ints;
  // NOLINTNEXTLINE(modernize-avoid-c-arrays): runtime-sized cache payload.
  std::unique_ptr<uint8_t[]> owned_nulls;
  // NOLINTNEXTLINE(modernize-avoid-c-arrays): runtime-sized cache payload.
  std::unique_ptr<uint8_t[]> owned_dict_codes;
  std::vector<TimestampValue> owned_timestamps;
  std::vector<LSTableDecimal128> owned_decimals128;
  std::vector<uint8_t> owned_varchar_bytes;
  std::vector<uint32_t> owned_varchar_ends;
  std::shared_ptr<const platform::MemoryMap> backing_mmap;
  size_t charged_bytes{0};
};

struct LSTableLazyBlockMeta {
  uint64_t data_offset{0};
  uint64_t aux_offset{0};
  uint64_t nulls_offset{0};
  uint32_t data_size{0};
  uint32_t aux_size{0};
  uint32_t nulls_size{0};
  uint32_t row_count{0};
  int64_t for_base{0};
  uint8_t encoding{0};
  uint8_t for_width{0};
  bool has_null{false};
};

struct LSTableLazyColumnState {
  static constexpr size_t kLazyStripeCount = 64;
  std::shared_ptr<const TlcsFile> backing_tlcs;
  // NOLINTNEXTLINE(modernize-avoid-c-arrays): runtime-sized atomic cache.
  std::unique_ptr<std::atomic<const LSTableColumnBlock*>[]> lazy_blocks;
  mutable std::vector<std::shared_ptr<const LSTableLazyDecodedBlock>>
      lazy_owners;
  mutable std::array<std::mutex, kLazyStripeCount> lazy_stripes;
  std::vector<LSTableLazyBlockMeta> block_meta;
  std::shared_ptr<std::atomic<size_t>> lazy_bytes_used;
  // CLOCK state for evicting cold cached blocks once the lazy cache cap is
  // reached: one reference bit per block (set on a hit, cleared by the hand)
  // and the hand position. A null `lazy_ref` disables eviction.
  // NOLINTNEXTLINE(modernize-avoid-c-arrays): runtime-sized atomic bits.
  std::unique_ptr<std::atomic<uint8_t>[]> lazy_ref;
  mutable std::atomic<size_t> clock_hand{0};
};

struct LSTableColumnCacheEntry {
  uint64_t generation{0};
  slot_t col_index{0};
  size_t estimated_bytes{0};
  ValueType type{ValueType::kNull};
  bool is_unsigned{false};
  LSTableDecimalKind decimal_kind{LSTableDecimalKind::kNone};
  uint8_t decimal_scale{Column::kUnspecifiedNumericScale};
  bool has_null{false};
  bool is_monotonic{false};
  bool is_unique_nonnull{false};
  bool is_identity_1_to_n{false};
  bool is_block_lazy{false};
  int64_t min_int{std::numeric_limits<int64_t>::max()};
  int64_t max_int{std::numeric_limits<int64_t>::min()};
  std::vector<int64_t> integer_column;
  // NOLINTNEXTLINE(modernize-avoid-c-arrays): runtime-sized cache payload.
  std::unique_ptr<int64_t[]> integer_column_raw;
  size_t integer_column_raw_size{0};
  // NOLINTNEXTLINE(modernize-avoid-c-arrays): runtime-sized cache payload.
  std::unique_ptr<uint8_t[]> narrow_codes_raw;
  size_t narrow_codes_raw_size{0};
  LSTableColumnDictionary dictionary;
  std::shared_ptr<const BloomRuntimeFilter> integer_membership;
  std::vector<LSTableColumnBlock> blocks;
  std::shared_ptr<const platform::MemoryMap> backing_mmap;
  std::shared_ptr<const LSTableLazyColumnState> lazy_state;
  std::shared_ptr<ProcessMemoryCharge> memory_charge;

  [[nodiscard]] std::span<const int64_t> IntegerColumnSpan() const noexcept {
    if (integer_column_raw != nullptr) {
      return {integer_column_raw.get(), integer_column_raw_size};
    }
    return integer_column;
  }

  [[nodiscard]] size_t LazyDecodedBlockCount() const noexcept {
    if (!lazy_state || !lazy_state->lazy_blocks) {
      return 0;
    }
    size_t count = 0;
    const size_t n = blocks.size();
    for (size_t i = 0; i < n; ++i) {
      if (lazy_state->lazy_blocks[i].load(std::memory_order_acquire) !=
          nullptr) {
        ++count;
      }
    }
    return count;
  }
};

struct LSTableStore {
  static constexpr uint64_t kBuildByteLimit = uint64_t{4} << 30;
  static constexpr uint32_t kInvalidBlockIndex =
      std::numeric_limits<uint32_t>::max();
  std::atomic<uint64_t> layout_generation{0};
  page_id_t first_pid{0};
  txn_id_t uncommitted_owner_txn{0};
  uint64_t total_rows{0};
  std::vector<page_id_t> page_ids;
  std::vector<LSTablePageBlock> blocks;
  std::vector<uint32_t> flat_page_to_block;
  std::unordered_map<page_id_t, size_t> page_to_block;
  std::vector<LSTableColumnDictionary> dictionaries;
  // Numeric cells are owned once per column in physical row order. Page
  // blocks borrow slices only after construction has finished growing these
  // buffers. VARCHAR columns have empty entries here.
  std::vector<std::vector<int64_t>> integer_columns;
  std::vector<std::span<const int64_t>> integer_columns_view;
  std::shared_ptr<const LSTableBlockLayout> layout_owner;
  std::vector<std::shared_ptr<const LSTableColumnCacheEntry>> column_owners;

  [[nodiscard]] std::span<const int64_t> IntegerColumn(
      slot_t col) const noexcept {
    if (col < integer_columns_view.size() &&
        !integer_columns_view[col].empty()) {
      return integer_columns_view[col];
    }
    if (col < integer_columns.size()) {
      return integer_columns[col];
    }
    return {};
  }
  // Empty means every column. Partial stores retain original column indexes
  // and are published only in the separate, single-entry projection cache.
  std::vector<uint8_t> loaded_columns;
  std::vector<size_t> column_offsets;
  [[nodiscard]] bool HasColumn(slot_t column) const {
    return loaded_columns.empty() ||
           (column < loaded_columns.size() && loaded_columns[column] != 0);
  }
  // Immutable column membership synopses, valid under the same generation
  // and snapshot checks as the encoded blocks. A positive probe is only a
  // candidate; it never substitutes for the row predicate.
  std::vector<std::shared_ptr<const BloomRuntimeFilter>> integer_membership;
  // Monotonic in raw signed int64 bit order. For unsigned columns a 2^63
  // wrap is still "monotonic" here; callers needing numeric order must also
  // check !IsUnsigned() (see strict_monotonic / ProveIntegerUniqueness).
  std::vector<uint8_t> column_is_monotonic;
  std::vector<uint8_t> column_is_unique_nonnull;
  std::vector<uint8_t> column_is_identity_1_to_n;
  std::vector<uint8_t> column_has_null;
  std::vector<int64_t> column_min_int;
  std::vector<int64_t> column_max_int;
  std::optional<Schema> lstable_schema;
  // The SQL schema had a UINT* column. lstable_schema re-creates columns as
  // plain INT64 (no unsigned flag), so consumers check this flag instead.
  bool has_unsigned_column{false};
  bool is_persistent_tlcs{false};
  std::shared_ptr<const platform::MemoryMap> backing_mmap;
  std::shared_ptr<ProcessMemoryCharge> memory_charge;
  // Shared immutable backing (and single kColumnar charge) for
  // `serialized_column_stats`, shared with TlcsFile and LSTableBlockLayout.
  std::shared_ptr<const std::string> owned_column_stats;
  std::string_view serialized_column_stats;
  bool is_block_lazy{false};

  [[nodiscard]] bool ColumnIsLazy(slot_t col) const noexcept {
    return is_block_lazy && col < column_owners.size() &&
           column_owners[col] != nullptr && column_owners[col]->is_block_lazy;
  }

  // Returns block `bi` of column `col`. A lazily decoded block is either
  // cached (shared, CLOCK-evictable) or owned by `transient_out`. A cached
  // block stays valid only while `*cached_pin` holds it, so callers that keep
  // the pointer past this call must pass `cached_pin`.
  [[nodiscard]] const LSTableColumnBlock* ResolveBlockColumn(
      size_t bi, slot_t col,
      std::vector<std::unique_ptr<LSTableLazyDecodedBlock>>* transient_out,
      bool* memory_limited = nullptr, QueryMemoryGrant* grant = nullptr,
      std::shared_ptr<const LSTableLazyDecodedBlock>* cached_pin =
          nullptr) const;

  [[nodiscard]] const LSTablePageBlock* FindBlock(
      page_id_t pid) const noexcept {
    if (pid < flat_page_to_block.size()) {
      const uint32_t idx = flat_page_to_block[pid];
      return idx < blocks.size() ? &blocks[idx] : nullptr;
    }
    const auto it = page_to_block.find(pid);
    return (it != page_to_block.end() && it->second < blocks.size())
               ? &blocks[it->second]
               : nullptr;
  }

  [[nodiscard]] static bool SupportsSchema(const Schema& schema) noexcept;

  [[nodiscard]] bool MayContainInteger(slot_t column, int64_t value) const {
    return column >= integer_membership.size() || !integer_membership[column] ||
           !integer_membership[column]->Reject(value);
  }

  // Returns counts of LSTable-native PaxChunk::Scheme sub-regions across all
  // materialized blocks in this store.
  [[nodiscard]] std::array<uint64_t, kPaxSchemeCount> PaxNativeSchemeCounts()
      const noexcept;
};

[[nodiscard]] std::shared_ptr<const LSTableStore> BuildLSTableStore(
    Transaction& txn, const Table& table,
    const std::vector<slot_t>* projection = nullptr,
    uint64_t max_bytes = LSTableStore::kBuildByteLimit);

[[nodiscard]] std::shared_ptr<const LSTableStore> GetOrBuildLSTableStore(
    Transaction& txn, const Table& table, bool allow_lazy_build,
    const std::vector<slot_t>* projection = nullptr,
    bool allow_block_lazy = false);

void SetBeforeFullBuildHookForTest(std::function<void(uint64_t)> hook);

[[nodiscard]] std::shared_ptr<const LSTableStore> AssembleLSTableStoreView(
    uint64_t generation, size_t col_count,
    const std::shared_ptr<const LSTableBlockLayout>& layout,
    const std::vector<std::shared_ptr<const LSTableColumnCacheEntry>>& columns,
    const std::vector<slot_t>* projection = nullptr);

// Attempts to prove every non-null signed INT64/DATE value across `blocks` is
// distinct without requiring `total_rows * 8` bytes at once (disjoint block
// zone-map ranges, budgeted dense bitset, single-shot sort, then bounded
// hash-radix partitioning). Conservative: returns false on duplicates,
// unreadable/unsigned/nullable blocks, corrupt min/max, insufficient
// `kColumnar` scratch budget, or statement timeout. `max_scratch_bytes == 0`
// selects a default derived from the `kColumnar` pool (up to 64 MiB).
[[nodiscard]] bool ProveInt64BlocksUnique(
    uint64_t total_rows, std::span<const LSTableColumnBlock* const> blocks,
    std::span<const uint32_t> row_counts,
    size_t max_scratch_bytes = 0) noexcept;

}  // namespace tinylamb

#endif  // TINYLAMB_LSTABLE_BRIDGE_HPP
