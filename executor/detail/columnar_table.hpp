/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#ifndef TINYLAMB_EXECUTOR_DETAIL_COLUMNAR_TABLE_HPP
#define TINYLAMB_EXECUTOR_DETAIL_COLUMNAR_TABLE_HPP

#include <algorithm>
#include <bit>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <deque>
#include <memory>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <vector>

#include "common/container_util.hpp"
#include "common/status_or.hpp"
#include "executor/query_memory.hpp"
#include "expression/bytecode.hpp"
#include "expression/expression.hpp"
#include "table/lstable_bridge.hpp"
#include "type/collation.hpp"
#include "type/column_name.hpp"
#include "type/row.hpp"
#include "type/schema.hpp"
#include "type/value.hpp"
#include "type/value_type.hpp"

namespace tinylamb::relational_detail {

inline constexpr size_t kColumnarChunkRows = 2048;

// Append-only slab arena owning computed/copied VARCHAR payloads inside a
// chunk. Slabs are uninitialized (make_unique_for_overwrite) because Store()
// immediately overwrites allocated bytes.
struct ChunkStringArena {
  static constexpr size_t kDefaultSlabBytes = 16384;
  struct Slab {
    std::unique_ptr<char[]> data;  // NOLINT(modernize-avoid-c-arrays):
                                   // runtime-sized stable slab storage.
    size_t capacity{0};
  };
  std::deque<Slab> slabs;
  size_t tail_used{0};
  size_t allocated_bytes{0};

  // Explicit noexcept move so vector::resize selects move over copy.
  ChunkStringArena() = default;
  ChunkStringArena(ChunkStringArena&&) noexcept = default;
  ChunkStringArena& operator=(ChunkStringArena&&) noexcept = default;
  ChunkStringArena(const ChunkStringArena&) = delete;
  ChunkStringArena& operator=(const ChunkStringArena&) = delete;
  ~ChunkStringArena() = default;

  [[nodiscard]] std::string_view Store(std::string_view text);
};

struct ColumnarTable;

// Shared per-chunk gather index for late-materialization pointer columns; maps
// row r to (src_chunks[r], src_rows[r]) or kNullRow for SQL NULL.
struct ChunkGatherIndex {
  static constexpr uint32_t kNullRow = UINT32_MAX;
  std::shared_ptr<const ColumnarTable> source_table;
  std::vector<uint32_t> src_chunks;
  std::vector<uint32_t> src_rows;
  bool has_null{false};
};

// One contiguous column within a ColumnarChunk (SoA flat, constant, dict,
// frame-of-reference, gathered, or heterogeneous fallback Values).
struct ColumnarColumn {
  enum class Encoding : uint8_t {
    kFlat = 0,
    kConstant = 1,
    kDictionary = 2,
    kFrameOfReference = 3,
    kGathered = 4,
  };

  static constexpr uint32_t kNullDictCode = UINT32_MAX;

  ValueType type{ValueType::kNull};
  bool is_unsigned{false};
  bool is_interval{false};
  bool is_uniform{true};
  bool has_null{false};
  Encoding encoding{Encoding::kFlat};

  std::vector<uint8_t> nulls;
  std::vector<int64_t> ints;
  std::vector<double> doubles;
  std::vector<std::string_view> strings;
  std::vector<Value> fallback;

  std::shared_ptr<const void> encoding_owner;
  std::vector<std::shared_ptr<const void>> extra_owners;
  std::shared_ptr<ChunkStringArena> local_arena;

  size_t const_rows{0};
  bool const_is_null{true};
  int64_t const_int{0};
  double const_double{0.0};
  std::string_view const_string;

  const LSTableColumnDictionary* dict{nullptr};
  const uint8_t* borrowed_dict_u8{nullptr};
  const uint8_t* borrowed_nulls{nullptr};
  size_t borrowed_count{0};
  std::vector<uint32_t> dict_codes;

  uint8_t for_width{0};
  int64_t for_base{0};
  const uint8_t* for_bytes{nullptr};

  std::shared_ptr<const ChunkGatherIndex> gather_index;
  size_t gather_col{0};

  void ResetEncodingState() noexcept;
  void ClearFlatVectors() noexcept;

  [[nodiscard]] bool IsFlat() const noexcept {
    return encoding == Encoding::kFlat;
  }
  [[nodiscard]] bool IsEncoded() const noexcept {
    return encoding != Encoding::kFlat;
  }

  void Init(ValueType value_type, bool unsigned_flag = false,
            bool interval_flag = false, size_t reserve_rows = 0);
  void InitEmptyLike(const ColumnarColumn& proto, size_t reserve_rows = 0);

  [[nodiscard]] size_t DictEntryCount() const noexcept {
    if (dict == nullptr) {
      return 0;
    }
    switch (type) {
      case ValueType::kVarChar:
        return dict->StringEntryCount();
      case ValueType::kInt64:
      case ValueType::kDate:
        return dict->IntEntryCount();
      case ValueType::kDouble:
        return dict->DoubleEntryCount();
      default:
        return 0;
    }
  }

  [[nodiscard]] uint32_t DictCodeAt(size_t row_idx) const noexcept {
    if (borrowed_dict_u8 != nullptr) {
      if (has_null &&
          ((borrowed_nulls != nullptr && borrowed_nulls[row_idx] != 0) ||
           borrowed_dict_u8[row_idx] == LSTableColumnDictionary::kNullCode)) {
        return kNullDictCode;
      }
      return borrowed_dict_u8[row_idx];
    }
    return dict_codes[row_idx];
  }

  [[nodiscard]] uint32_t CheckedDictCodeAt(size_t row_idx) const noexcept {
    const size_t rows =
        borrowed_dict_u8 != nullptr ? borrowed_count : dict_codes.size();
    if (row_idx >= rows || dict == nullptr) {
      return kNullDictCode;
    }
    const uint32_t code = DictCodeAt(row_idx);
    return code < DictEntryCount() ? code : kNullDictCode;
  }

  [[nodiscard]] int64_t ForIntAt(size_t row_idx) const noexcept {
    const auto add_base = [this](uint64_t delta) {
      return static_cast<int64_t>(static_cast<uint64_t>(for_base) + delta);
    };
    switch (for_width) {
      case 0:
        return for_base;
      case 1:
        return add_base(for_bytes[row_idx]);
      case 2: {
        uint16_t v = 0;
        std::memcpy(&v, for_bytes + (row_idx * sizeof(v)), sizeof(v));
        return add_base(v);
      }
      case 4: {
        uint32_t v = 0;
        std::memcpy(&v, for_bytes + (row_idx * sizeof(v)), sizeof(v));
        return add_base(v);
      }
      case 8: {
        int64_t v = 0;
        std::memcpy(&v, for_bytes + (row_idx * sizeof(v)), sizeof(v));
        return v;
      }
      default:
        return 0;
    }
  }

  [[nodiscard]] [[gnu::always_inline]] bool NonGatheredIsNull(
      size_t row_idx) const noexcept {
    switch (encoding) {
      case Encoding::kFlat:
        if (!is_uniform) {
          return fallback[row_idx].IsNull();
        }
        return type == ValueType::kNull || (has_null && nulls[row_idx] != 0);
      case Encoding::kConstant:
        return const_is_null || type == ValueType::kNull;
      case Encoding::kDictionary:
        return CheckedDictCodeAt(row_idx) == kNullDictCode;
      case Encoding::kFrameOfReference:
        return has_null && borrowed_nulls != nullptr &&
               borrowed_nulls[row_idx] != 0;
      case Encoding::kGathered:
        return true;
    }
    return true;
  }

  [[nodiscard]] inline bool ResolveLeaf(size_t row_idx,
                                        const ColumnarColumn** out_col,
                                        size_t* out_row) const noexcept;

  [[nodiscard]] [[gnu::always_inline]] bool TryReadNonNullInt(
      size_t row_idx, int64_t* out) const noexcept {
    return TryReadNonNull<&ColumnarColumn::IntAt>(row_idx, out);
  }
  [[nodiscard]] [[gnu::always_inline]] bool TryReadNonNullDouble(
      size_t row_idx, double* out) const noexcept {
    return TryReadNonNull<&ColumnarColumn::DoubleAt>(row_idx, out);
  }
  [[nodiscard]] [[gnu::always_inline]] bool TryReadNonNullString(
      size_t row_idx, std::string_view* out) const noexcept {
    return TryReadNonNull<&ColumnarColumn::StringAt>(row_idx, out);
  }

  [[nodiscard]] bool IsNull(size_t row_idx) const noexcept {
    if (encoding == Encoding::kGathered) [[unlikely]] {
      const ColumnarColumn* leaf = nullptr;
      size_t lr = 0;
      return !ResolveLeaf(row_idx, &leaf, &lr);
    }
    return NonGatheredIsNull(row_idx);
  }

  [[nodiscard]] bool AnyNonNull(size_t row_count) const noexcept;

  [[nodiscard]] int64_t IntAt(size_t row_idx) const noexcept {
    const ColumnarColumn* cur = this;
    size_t r = row_idx;
    if (cur->encoding == Encoding::kGathered &&
        !ResolveLeaf(row_idx, &cur, &r)) {
      return 0;
    }
    switch (cur->encoding) {
      case Encoding::kFlat:
        return cur->is_uniform ? cur->ints[r]
                               : cur->fallback[r].value.int_value;
      case Encoding::kConstant:
        return cur->const_int;
      case Encoding::kDictionary: {
        const uint32_t code = cur->CheckedDictCodeAt(r);
        return code == kNullDictCode ? 0 : cur->dict->IntEntryAt(code);
      }
      case Encoding::kFrameOfReference:
        return cur->ForIntAt(r);
      case Encoding::kGathered:
        return 0;
    }
    return 0;
  }

  [[nodiscard]] double DoubleAt(size_t row_idx) const noexcept {
    const ColumnarColumn* cur = this;
    size_t r = row_idx;
    if (cur->encoding == Encoding::kGathered &&
        !ResolveLeaf(row_idx, &cur, &r)) {
      return 0.0;
    }
    switch (cur->encoding) {
      case Encoding::kFlat:
        return cur->is_uniform ? cur->doubles[r]
                               : cur->fallback[r].value.double_value;
      case Encoding::kConstant:
        return cur->const_double;
      case Encoding::kDictionary: {
        const uint32_t code = cur->CheckedDictCodeAt(r);
        return code == kNullDictCode ? 0.0 : cur->dict->DoubleEntries()[code];
      }
      case Encoding::kFrameOfReference:
        return static_cast<double>(cur->ForIntAt(r));
      case Encoding::kGathered:
        return 0.0;
    }
    return 0.0;
  }

  [[nodiscard]] std::string_view StringAt(size_t row_idx) const noexcept {
    const ColumnarColumn* cur = this;
    size_t r = row_idx;
    if (cur->encoding == Encoding::kGathered &&
        !ResolveLeaf(row_idx, &cur, &r)) {
      return {};
    }
    switch (cur->encoding) {
      case Encoding::kFlat:
        return cur->is_uniform ? cur->strings[r]
                               : cur->fallback[r].AsStringView();
      case Encoding::kConstant:
        return cur->const_string;
      case Encoding::kDictionary: {
        if (cur->dict == nullptr) {
          return {};
        }
        const uint32_t code = cur->CheckedDictCodeAt(r);
        return code == kNullDictCode ? std::string_view{}
                                     : cur->dict->StringEntryAt(code);
      }
      case Encoding::kFrameOfReference:
      case Encoding::kGathered:
        return {};
    }
    return {};
  }

  void MaterializeDictCodes(size_t prev_rows);
  void MaterializeFlatInto(size_t row_count, ColumnarColumn* dst,
                           ChunkStringArena* arena) const;
  void MaterializeToFlat(size_t row_count, ChunkStringArena* arena = nullptr);

  void SetConstantNull(ValueType vt, bool unsigned_flag, bool interval_flag,
                       size_t count) {
    Init(vt, unsigned_flag, interval_flag, 0);
    encoding = Encoding::kConstant;
    has_null = (vt != ValueType::kNull);
    const_is_null = true;
    const_rows = count;
  }
  void SetConstantInt(ValueType vt, bool unsigned_flag, int64_t val,
                      size_t count) {
    Init(vt, unsigned_flag, false, 0);
    encoding = Encoding::kConstant;
    has_null = false;
    const_is_null = false;
    const_int = val;
    const_rows = count;
  }
  void SetConstantDouble(double val, size_t count) {
    Init(ValueType::kDouble, false, false, 0);
    encoding = Encoding::kConstant;
    has_null = false;
    const_is_null = false;
    const_double = val;
    const_rows = count;
  }
  void SetConstantString(std::string_view val, bool interval_flag, size_t count,
                         std::shared_ptr<const void> owner = nullptr) {
    Init(ValueType::kVarChar, false, interval_flag, 0);
    encoding = Encoding::kConstant;
    encoding_owner = std::move(owner);
    has_null = false;
    const_is_null = false;
    const_string = val;
    const_rows = count;
  }

  void SetBorrowedNarrowDict(const LSTableColumnDictionary* src_dict,
                             std::shared_ptr<const void> owner, ValueType vt,
                             bool unsigned_flag, bool interval_flag,
                             bool slice_has_null, const uint8_t* codes_u8,
                             const uint8_t* nulls_u8, size_t count) {
    Init(vt, unsigned_flag, interval_flag, 0);
    encoding = Encoding::kDictionary;
    encoding_owner = std::move(owner);
    dict = src_dict;
    has_null = slice_has_null;
    borrowed_dict_u8 = codes_u8;
    borrowed_nulls = nulls_u8;
    borrowed_count = count;
  }

  void SetBorrowedFrameOfReference(std::shared_ptr<const void> owner,
                                   ValueType vt, bool unsigned_flag,
                                   uint8_t width, int64_t base,
                                   const uint8_t* bytes, bool slice_has_null,
                                   const uint8_t* nulls_u8, size_t count) {
    Init(vt, unsigned_flag, false, 0);
    encoding = Encoding::kFrameOfReference;
    encoding_owner = std::move(owner);
    for_width = width;
    for_base = base;
    for_bytes = bytes;
    has_null = slice_has_null;
    borrowed_nulls = nulls_u8;
    borrowed_count = count;
  }

  static void EnsureFallbackValueOwned(Value& v) {
    if (v.type == ValueType::kVarChar && v.owned_data.empty() &&
        !v.value.varchar_value.empty()) {
      v.owned_data.assign(v.value.varchar_value);
      v.value.varchar_value = v.owned_data;
    }
  }

  ChunkStringArena* EnsureLocalArena() {
    if (local_arena == nullptr) {
      local_arena = std::make_shared<ChunkStringArena>();
    }
    return local_arena.get();
  }

  void RetainOwner(std::shared_ptr<const void> owner);
  void RetainOwnersFrom(const ColumnarColumn& src);

  void SetGathered(std::shared_ptr<const ChunkGatherIndex> idx, size_t col_idx,
                   ValueType vt, bool unsigned_flag, bool interval_flag,
                   bool uniform_flag, bool may_have_null) {
    Init(vt, unsigned_flag, interval_flag, 0);
    is_uniform = uniform_flag;
    has_null = may_have_null || (idx != nullptr && idx->has_null);
    encoding = Encoding::kGathered;
    gather_index = std::move(idx);
    gather_col = col_idx;
  }

  void EnsureNullBitmap(size_t prev_rows) {
    if (!has_null && is_uniform && type != ValueType::kNull) {
      has_null = true;
      nulls.assign(prev_rows, 0);
    }
  }

  bool UpgradeNullTo(ValueType value_type, bool unsigned_flag,
                     bool interval_flag, size_t prev_rows);
  void AppendNull(size_t prev_rows);

  void AppendInt(int64_t v) {
    if (has_null) {
      nulls.push_back(0);
    }
    ints.push_back(v);
  }
  void AppendDouble(double v) {
    if (has_null) {
      nulls.push_back(0);
    }
    doubles.push_back(v);
  }
  void AppendString(std::string_view sv) {
    if (has_null) {
      nulls.push_back(0);
    }
    strings.push_back(sv);
  }

  void InitFallback(ValueType logical_type, size_t reserve_rows) {
    Init(logical_type);
    DemoteToFallback(0);
    fallback.reserve(reserve_rows);
  }

  void DemoteToFallback(size_t prev_rows);
  void AppendValue(const Value& v, ChunkStringArena* arena, size_t prev_rows);

  [[gnu::always_inline]] void NonGatheredWriteValueInto(size_t r,
                                                        Value* dst) const {
    if (encoding == Encoding::kConstant) {
      if (type == ValueType::kNull || const_is_null) {
        dst->SetNull();
        return;
      }
      AssignTypedScalar(const_int, const_double, const_string, dst);
      return;
    }
    if (encoding == Encoding::kDictionary) {
      const uint32_t code = CheckedDictCodeAt(r);
      if (code == kNullDictCode) {
        dst->SetNull();
        return;
      }
      switch (type) {
        case ValueType::kVarChar:
          AssignTypedScalar(0, 0.0, dict->StringEntryAt(code), dst);
          return;
        case ValueType::kInt64:
        case ValueType::kDate:
          AssignTypedScalar(dict->IntEntryAt(code), 0.0, {}, dst);
          return;
        case ValueType::kDouble:
          AssignTypedScalar(0, dict->DoubleEntries()[code], {}, dst);
          return;
        default:
          dst->SetNull();
          return;
      }
    }
    if (encoding == Encoding::kFrameOfReference) {
      if (has_null && borrowed_nulls != nullptr && borrowed_nulls[r] != 0) {
        dst->SetNull();
        return;
      }
      dst->SetInt64(ForIntAt(r));
      if (type == ValueType::kDate) {
        dst->type = ValueType::kDate;
      } else if (is_unsigned) {
        dst->SetUnsigned();
      }
      return;
    }
    if (!is_uniform) {
      *dst = fallback[r];
      EnsureFallbackValueOwned(*dst);
      return;
    }
    if (NonGatheredIsNull(r)) {
      dst->SetNull();
      return;
    }
    switch (type) {
      case ValueType::kInt64:
      case ValueType::kDate:
        AssignTypedScalar(ints[r], 0.0, {}, dst);
        return;
      case ValueType::kDouble:
        AssignTypedScalar(0, doubles[r], {}, dst);
        return;
      case ValueType::kVarChar:
        AssignTypedScalar(0, 0.0, strings[r], dst);
        return;
      default:
        dst->SetNull();
        return;
    }
  }

  void WriteValueInto(size_t r, Value* dst) const {
    if (encoding == Encoding::kGathered) [[unlikely]] {
      const ColumnarColumn* leaf = nullptr;
      size_t lr = 0;
      if (!ResolveLeaf(r, &leaf, &lr)) {
        dst->SetNull();
        return;
      }
      leaf->NonGatheredWriteValueInto(lr, dst);
      return;
    }
    NonGatheredWriteValueInto(r, dst);
  }

  [[nodiscard]] BytecodeColumnView AsBytecodeView() const noexcept {
    return BytecodeColumnView{
        .type = type,
        .is_unsigned = is_unsigned,
        .is_interval = is_interval,
        .is_uniform = is_uniform,
        .has_null = has_null,
        .nulls = nulls.empty() ? nullptr : nulls.data(),
        .ints = ints.empty() ? nullptr : ints.data(),
        .doubles = doubles.empty() ? nullptr : doubles.data(),
        .raw_double_bits = nullptr,
        .strings = strings.empty() ? nullptr : strings.data(),
        .fallback = fallback.empty() ? nullptr : fallback.data(),
    };
  }

  [[nodiscard]] BytecodeColumnView ToBytecodeView(
      size_t row_count, ColumnarColumn* flat_scratch,
      ChunkStringArena* scratch_arena) const;

  [[nodiscard]] BytecodeColumnView ToBytecodeViewSlice(
      size_t row_off, size_t row_cnt, ColumnarColumn* flat_scratch,
      ChunkStringArena* scratch_arena) const;

  BytecodeColumnSink AsBytecodeSink(size_t prev_rows) noexcept {
    if (encoding != Encoding::kFlat) {
      MaterializeToFlat(prev_rows);
    }
    return BytecodeColumnSink{
        .initial_rows = prev_rows,
        .type = type,
        .is_uniform = is_uniform,
        .is_unsigned = is_unsigned,
        .is_interval = is_interval,
        .has_null = has_null,
        .may_borrow_constant_strings = false,
        .nulls = &nulls,
        .ints = &ints,
        .doubles = &doubles,
        .strings = &strings,
        .fallback = &fallback,
    };
  }

  void SyncFromBytecodeSink(const BytecodeColumnSink& sink,
                            ChunkStringArena* arena, size_t added_rows);

  [[nodiscard]] Value ValueAt(size_t r) const {
    Value v;
    WriteValueInto(r, &v);
    return v;
  }

  void AppendConstant(const Value& v, size_t count, ChunkStringArena* arena,
                      size_t prev_rows);
  void AppendSliceFrom(const ColumnarColumn& src, const uint32_t* sel,
                       size_t count, ChunkStringArena* arena, size_t prev_rows);
  [[nodiscard]] bool AppendSubstringFrom(const ColumnarColumn& src,
                                         size_t src_offset, const uint32_t* sel,
                                         size_t count, int64_t start,
                                         int64_t length, bool has_length,
                                         size_t prev_rows);

  [[nodiscard]] size_t EstimatedBytes() const noexcept {
    return (nulls.size() * sizeof(uint8_t)) + (ints.size() * sizeof(int64_t)) +
           (doubles.size() * sizeof(double)) +
           (strings.size() * sizeof(std::string_view)) +
           (fallback.size() * sizeof(Value)) +
           (dict_codes.size() * sizeof(uint32_t)) +
           (local_arena != nullptr ? local_arena->allocated_bytes : 0);
  }

 private:
  template <auto Reader, typename T>
  [[nodiscard]] [[gnu::always_inline]] bool TryReadNonNull(
      size_t row_idx, T* out) const noexcept {
    const ColumnarColumn* cur = this;
    size_t r = row_idx;
    if (cur->encoding == Encoding::kGathered) [[unlikely]] {
      if (!ResolveLeaf(row_idx, &cur, &r)) {
        return false;
      }
    }
    if (cur->NonGatheredIsNull(r)) {
      return false;
    }
    *out = (cur->*Reader)(r);
    return true;
  }

  [[gnu::always_inline]] void AssignTypedScalar(int64_t i_val, double d_val,
                                                std::string_view s_val,
                                                Value* dst) const {
    switch (type) {
      case ValueType::kInt64:
        dst->SetInt64(i_val);
        if (is_unsigned) {
          dst->SetUnsigned();
        }
        break;
      case ValueType::kDate:
        dst->SetInt64(i_val);
        dst->type = ValueType::kDate;
        break;
      case ValueType::kDouble:
        dst->SetDouble(d_val);
        break;
      case ValueType::kVarChar:
        dst->CopyFromStringView(s_val);
        if (is_interval) {
          dst->SetInterval();
        }
        break;
      default:
        dst->SetNull();
        break;
    }
  }
};

struct ColumnarChunk {
  size_t rows{0};
  std::vector<ColumnarColumn> columns;
  std::shared_ptr<ChunkStringArena> string_arena;
  std::vector<std::shared_ptr<const void>> keepalives;

  ChunkStringArena* EnsureArena() {
    if (string_arena == nullptr) {
      string_arena = std::make_shared<ChunkStringArena>();
    }
    return string_arena.get();
  }

  void AppendKeepaliveUnique(std::shared_ptr<const void> owner);
  void RetainColumnOwners(const ColumnarColumn& sc);
  void InitFromSchema(const Schema& schema, size_t reserve_rows = 0);
  void AppendRow(const Row& row);

  void MaterializeRowInto(size_t r, Row* dst) const {
    const size_t cols = columns.size();
    dst->values_.resize(cols);
    for (size_t c = 0; c < cols; ++c) {
      columns[c].WriteValueInto(r, &dst->values_[c]);
    }
  }

  [[nodiscard]] Row MaterializeRow(size_t r) const {
    Row dst;
    MaterializeRowInto(r, &dst);
    return dst;
  }

  [[nodiscard]] size_t EstimatedBytes() const;
};

struct ColumnarTable {
  size_t total_rows{0};
  std::vector<ColumnarChunk> chunks;
  std::vector<std::shared_ptr<const void>> keepalives;
  std::shared_ptr<QueryMemoryCharge> memory_charge;

  [[nodiscard]] bool TryAppendChunk(ColumnarChunk&& chunk);
  [[nodiscard]] Status TryAppendChunkStatus(
      ColumnarChunk&& chunk,
      const char* oom_msg = "columnar table exceeds memory budget") {
    return TryAppendChunk(std::move(chunk))
               ? Status::kSuccess
               : StatusError(StatusCode::kMemoryLimitExceeded, oom_msg);
  }
  void AppendChunk(ColumnarChunk&& chunk) {
    if (!TryAppendChunk(std::move(chunk))) {
      throw std::bad_alloc();
    }
  }

  [[nodiscard]] bool TryAppendTable(ColumnarTable&& other);
  [[nodiscard]] Status TryAppendTableStatus(
      ColumnarTable&& other,
      const char* oom_msg = "columnar table exceeds memory budget") {
    return TryAppendTable(std::move(other))
               ? Status::kSuccess
               : StatusError(StatusCode::kMemoryLimitExceeded, oom_msg);
  }
  void AppendTable(ColumnarTable&& other) {
    if (!TryAppendTable(std::move(other))) {
      throw std::bad_alloc();
    }
  }

  void AppendKeepalive(std::shared_ptr<const void> owner) {
    if (owner != nullptr) {
      keepalives.push_back(std::move(owner));
    }
  }
  [[nodiscard]] size_t EstimatedBytes() const;
};

inline bool ColumnarColumn::ResolveLeaf(size_t row_idx,
                                        const ColumnarColumn** out_col,
                                        size_t* out_row) const noexcept {
  const ColumnarColumn* cur = this;
  size_t r = row_idx;
  while (cur->encoding == Encoding::kGathered) {
    const ChunkGatherIndex* gi = cur->gather_index.get();
    if (gi == nullptr || r >= gi->src_rows.size() ||
        r >= gi->src_chunks.size() || gi->source_table == nullptr)
        [[unlikely]] {
      return false;
    }
    const uint32_t sr = gi->src_rows[r];
    if (sr == ChunkGatherIndex::kNullRow) {
      return false;
    }
    const uint32_t sc = gi->src_chunks[r];
    if (sc >= gi->source_table->chunks.size() ||
        sr >= gi->source_table->chunks[sc].rows ||
        cur->gather_col >= gi->source_table->chunks[sc].columns.size())
        [[unlikely]] {
      return false;
    }
    cur = &gi->source_table->chunks[sc].columns[cur->gather_col];
    r = sr;
  }
  *out_col = cur;
  *out_row = r;
  return !cur->NonGatheredIsNull(r);
}

[[nodiscard]] std::optional<size_t> LocalColumnOffset(const Schema& schema,
                                                      const ColumnName& name);

[[nodiscard]] std::optional<size_t> ResolveScalarColumnOffset(
    const Schema& schema, const ColumnName& name);

struct PushedScanProjection {
  std::vector<Expression> expressions;
  Schema output_schema;
};

[[nodiscard]] std::string_view SliceUtf8SubstringView(std::string_view s,
                                                      int64_t start,
                                                      int64_t length,
                                                      bool has_length) noexcept;

struct CompiledColumnarProjection {
  enum class Kind : uint8_t {
    kPassThrough,
    kConstant,
    kNullCoalesce,
    kSubCoalesceConst,
    kBytecode,
    kSubstring,
    kFallback
  };
  struct Item {
    Kind kind{Kind::kFallback};
    slot_t src_col{0};
    slot_t alt_col{0};
    Value constant;
    std::optional<BytecodeProgram> bytecode;
    int64_t substr_start{1};
    int64_t substr_length{0};
    bool substr_has_length{false};
  };
  std::vector<Item> items;
  Schema output_schema;
  bool all_fast{false};

  [[nodiscard]] static CompiledColumnarProjection Compile(
      const std::vector<Expression>& expressions, const Schema& input_schema,
      Schema out_schema);
};

[[nodiscard]] StatusOr<std::optional<std::shared_ptr<ColumnarTable>>>
TryProjectColumnarTable(
    const CompiledColumnarProjection& plan, const ColumnarTable& input,
    std::shared_ptr<const ColumnarTable>* mutable_input = nullptr);

[[nodiscard]] StatusOr<std::shared_ptr<ColumnarTable>> TrySliceColumnarTable(
    const ColumnarTable& input, size_t begin, size_t count);

[[nodiscard]] std::shared_ptr<ColumnarTable> SliceColumnarTable(
    const ColumnarTable& input, size_t begin, size_t count);

[[nodiscard]] Status MaterializeColumnarTableToRows(const ColumnarTable& table,
                                                    const Schema& schema,
                                                    std::vector<Row>* out_rows,
                                                    bool* uniform_ok);

[[nodiscard]] StatusOr<std::shared_ptr<ColumnarTable>>
TryProjectColumnarTableBySlots(const ColumnarTable& input,
                               std::span<const slot_t> slots,
                               bool* all_uniform_out = nullptr);

std::shared_ptr<ColumnarTable> ProjectColumnarTableBySlots(
    const ColumnarTable& input, std::span<const slot_t> slots,
    bool* all_uniform_out = nullptr);

[[nodiscard]] StatusOr<std::shared_ptr<ColumnarTable>>
BuildColumnarTableFromRows(const Schema& schema, std::span<const Row> rows);

}  // namespace tinylamb::relational_detail

#endif  // TINYLAMB_EXECUTOR_DETAIL_COLUMNAR_TABLE_HPP
