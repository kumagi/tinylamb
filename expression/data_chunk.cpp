/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "expression/data_chunk.hpp"

#include <algorithm>
#include <array>
#include <bit>
#include <cassert>
#include <cctype>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <limits>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "common/container_util.hpp"
#include "common/log_message.hpp"
#include "common/memory_budget.hpp"
#include "common/value_type.hpp"
#include "expression/selection_vector.hpp"
#include "expression/zone_map.hpp"
#include "page/row_position.hpp"
#include "type/collation.hpp"
#include "type/row.hpp"
#include "type/schema.hpp"
#include "type/value.hpp"

namespace tinylamb {

namespace {

using VT = ValueType;

enum class BitAggKind : uint8_t { kAnd, kOr, kXor };

bool EqualIgnoreCase(std::string_view a, std::string_view b) {
  if (a.size() != b.size()) {
    return false;
  }
  for (size_t i = 0; i < a.size(); ++i) {
    if (std::tolower(static_cast<unsigned char>(a[i])) !=
        std::tolower(static_cast<unsigned char>(b[i]))) {
      return false;
    }
  }
  return true;
}

void UpdateZoneMapFrom(const ColumnVector& column, size_t index,
                       ZoneMap* zone_map) {
  if (column.IsNull(index)) {
    zone_map->AddNull();
    return;
  }
  if (column.IsHeterogeneous()) {
    zone_map->Add(column.ValueAt(index));
    return;
  }
  switch (column.Type()) {
    case VT::kInt64:
      if (column.IsUnsigned()) {
        zone_map->Add(Value(column.IntegerData()[index]).WithUnsigned());
      } else {
        zone_map->AddInt(column.IntegerData()[index]);
      }
      break;
    case VT::kDate:
      zone_map->AddDate(column.IntegerData()[index]);
      break;
    case VT::kDouble:
      zone_map->AddDouble(column.DoubleData()[index]);
      break;
    case VT::kVarChar:
      if (column.ColumnCollation() != Collation::kNone) {
        zone_map->Add(column.ValueAt(index));
      } else {
        zone_map->AddString(column.StringViewAt(index));
      }
      break;
    case VT::kBytes:
    case VT::kNumeric:
    case VT::kTimestamp:
    case VT::kDatetime:
    case VT::kTime:
    case VT::kInterval:
      zone_map->Add(column.ValueAt(index));
      break;
    case VT::kArray:
    case VT::kStruct:
      // Non-NULL values with no scalar envelope: record so the zone stays
      // eligible (matching ZoneMap::Add on the row path).
      zone_map->AddOpaque();
      break;
    case VT::kNull:
      break;
  }
}

template <typename IdxFn>
void UpdateZoneMapIndexed(const ColumnVector& column, size_t count,
                          ZoneMap* zone_map, IdxFn&& index_at) {
  if (count == 0) {
    return;
  }
  if (column.IsConstant()) {
    const Value v = column.ValueAt(0);
    for (size_t i = 0; i < count; ++i) {
      if (index_at(i) == kNullRowIndex) {
        zone_map->AddNulls(1);
      } else {
        zone_map->Add(v);
      }
    }
    return;
  }
  const VT t = column.Type();
  if (column.IsHeterogeneous() || (t == VT::kInt64 && column.IsUnsigned()) ||
      (t == VT::kVarChar && column.ColumnCollation() != Collation::kNone) ||
      t == VT::kBytes || t == VT::kArray || t == VT::kStruct ||
      t == VT::kNumeric || t == VT::kTimestamp || t == VT::kDatetime ||
      t == VT::kTime || t == VT::kInterval) {
    for (size_t i = 0; i < count; ++i) {
      const size_t row = index_at(i);
      if (row == kNullRowIndex) {
        zone_map->AddNulls(1);
      } else {
        UpdateZoneMapFrom(column, row, zone_map);
      }
    }
    return;
  }
  if (t == VT::kNull) {
    zone_map->AddNulls(count);
    return;
  }
  bool any_null_word = false;
  for (uint64_t w : column.NullBitmap()) {
    if (w != 0) {
      any_null_word = true;
      break;
    }
  }
  size_t null_cnt = 0;
  size_t non_null = 0;
  auto scan_col = [&](auto&& on_non_null) {
    for (size_t i = 0; i < count; ++i) {
      const size_t row = index_at(i);
      if (row == kNullRowIndex || (any_null_word && column.IsNull(row))) {
        ++null_cnt;
        continue;
      }
      on_non_null(row);
      ++non_null;
    }
  };
  auto scan_range = [&](const auto* data, auto& mn, auto& mx) {
    scan_col([&](size_t r) {
      const std::remove_reference_t<decltype(mn)> v(data[r]);
      mn = non_null == 0 ? v : std::min(mn, v);
      mx = non_null == 0 ? v : std::max(mx, v);
    });
  };
  if (t == VT::kInt64 || t == VT::kDate) {
    int64_t mn = 0, mx = 0;
    scan_range(column.IntegerData().data(), mn, mx);
    if (non_null > 0) {
      t == VT::kDate ? zone_map->AddDateRange(mn, mx, non_null)
                     : zone_map->AddIntRange(mn, mx, non_null);
    }
  } else if (t == VT::kDouble) {
    const double* data = column.DoubleData().data();
    double mn = 0.0, mx = 0.0;
    bool has_bounds = false, saw_nan = false;
    scan_col([&](size_t r) {
      const double v = data[r];
      if (std::isnan(v)) {
        saw_nan = true;
      } else {
        mn = has_bounds ? std::min(mn, v) : v;
        mx = has_bounds ? std::max(mx, v) : v;
        has_bounds = true;
      }
    });
    zone_map->AddDoubleRange(mn, mx, has_bounds, saw_nan, non_null);
  } else {
    std::string_view mn, mx;
    scan_col([&](size_t r) {
      const std::string_view sv = column.StringViewAt(r);
      mn = non_null == 0 ? sv : std::min(mn, sv);
      mx = non_null == 0 ? sv : std::max(mx, sv);
    });
    zone_map->AddStringRange(mn, mx, non_null);
  }
  zone_map->AddNulls(null_cnt);
}

void UpdateZoneMapRange(const ColumnVector& column, size_t offset, size_t count,
                        ZoneMap* zone_map) {
  UpdateZoneMapIndexed(column, count, zone_map,
                       [offset](size_t i) { return offset + i; });
}

void UpdateZoneMapGather(const ColumnVector& column, const uint32_t* selection,
                         size_t count, ZoneMap* zone_map) {
  UpdateZoneMapIndexed(column, count, zone_map,
                       [selection](size_t i) { return selection[i]; });
}

inline void AccumulateBitOp(BitAggKind op, uint64_t* acc, uint64_t bits) {
  if (op == BitAggKind::kAnd) {
    *acc &= bits;
  } else if (op == BitAggKind::kOr) {
    *acc |= bits;
  } else {
    *acc ^= bits;
  }
}

template <typename Fn>
void ForEachSelected(size_t size, const SelectionVector* sel, Fn&& step) {
  const RowMapping rows = sel ? sel->Rows() : RowMapping{};
  const size_t count = sel ? sel->Size() : size;
  for (size_t i = 0; i < count; ++i) step(rows[i]);
}

Value AggregateBitHeterogeneous(const ColumnVector& col,
                                const SelectionVector* sel, BitAggKind op,
                                uint64_t init) {
  uint64_t acc = init;
  bool has_non_null = false;
  bool any_unsigned = false;
  ForEachSelected(col.Size(), sel, [&](size_t idx) {
    if (idx >= col.Size() || col.IsNull(idx)) {
      return;
    }
    const Value v = col.ValueAt(idx);
    if (v.IsNull()) {
      return;
    }
    CHECK_MSG(v.type == ValueType::kInt64, "BIT_* requires int64 column");
    AccumulateBitOp(op, &acc, static_cast<uint64_t>(v.value.int_value));
    any_unsigned |= v.IsUnsigned();
    has_non_null = true;
  });
  if (!has_non_null) {
    return {};
  }
  Value res(static_cast<int64_t>(acc));
  return any_unsigned ? res.WithUnsigned() : res;
}

template <typename Fn>
void WithPhysicalSelection(const DataChunk& source, const uint32_t* selection,
                           size_t count, Fn&& fn) {
  for (size_t i = 0; i < count; ++i) {
    if (selection[i] != kNullRowIndex && selection[i] >= source.Size()) {
      CHECK_MSG(false, "data chunk append row out of range");
    }
  }
  if (!source.HasSelection()) {
    fn(selection);
    return;
  }
  const RowMapping inner{0, source.Selection().data()};
  const std::span<const uint32_t> outer(selection, count);
  if (count <= kDefaultVectorSize) {
    std::array<uint32_t, kDefaultVectorSize> phys;
    ComposeRowMapping(inner, outer, std::span(phys).first(count));
    fn(phys.data());
    return;
  }
  std::vector<uint32_t> phys;
  ComposeRowMapping(inner, outer, &phys);
  fn(phys.data());
}

SelectionVector ComposeSelectionForAgg(const std::vector<uint32_t>& chunk_sel,
                                       const SelectionVector* sel) {
  SelectionVector out(sel == nullptr ? chunk_sel.size() : sel->Size());
  if (sel == nullptr) {
    for (uint32_t idx : chunk_sel) {
      out.PushBack(idx);
    }
    return out;
  }
  for (size_t i = 0; i < sel->Size(); ++i) {
    const uint32_t logical = (*sel)[i];
    if (logical < chunk_sel.size()) {
      out.PushBack(chunk_sel[logical]);
    }
  }
  return out;
}

}  // namespace

ColumnVector::ColumnVector(ValueType type, size_t capacity) : type_(type) {
  Reserve(capacity);
}

void ColumnVector::ObserveSourceCollation(const ColumnVector& source) {
  if (source.Empty() || type_ != ValueType::kVarChar || mixed_collation_) {
    return;
  }
  if (source.HasMixedCollation()) {
    mixed_collation_ = true;
    collation_ = Collation::kNone;
    return;
  }
  const Collation observed = source.ColumnCollation();
  if (observed == Collation::kNone) {
    bool any_non_null = false;
    for (size_t i = 0; i < source.Size(); ++i) {
      if (!source.IsNull(i)) {
        any_non_null = true;
        break;
      }
    }
    if (!any_non_null) {
      return;
    }
  }
  ObserveCollationValue(observed);
}

void ColumnVector::ObserveCollationValue(Collation observed) {
  if (!observed_collation_) {
    collation_ = observed;
    observed_collation_ = true;
  } else if (observed != collation_) {
    mixed_collation_ = true;
    collation_ = Collation::kNone;
  }
}

void ColumnVector::ObserveCollation(const Value& value) {
  if (value.IsNull() || type_ != ValueType::kVarChar || mixed_collation_) {
    return;
  }
  ObserveCollationValue(CollationOf(value));
}

void ColumnVector::PushRecycledString(std::string_view sv) {
  strings_materialized_ = false;
  if (sv.size() <= StringSlice::kInlineLimit) {
    string_slices_.push_back(StringSlice::MakeInline(sv));
    return;
  }
  if (!string_arena_) {
    string_arena_ = std::make_shared<StringArena>();
  }
  const char* ptr = string_arena_->Store(sv);
  string_slices_.push_back(
      StringSlice::MakePointer(ptr, static_cast<uint32_t>(sv.size())));
}

void ColumnVector::PushRecycledEmptyString() {
  strings_materialized_ = false;
  string_slices_.emplace_back();
}

void ColumnVector::RetainArenasFrom(const ColumnVector& source) {
  auto add_unique = [&](const std::shared_ptr<const StringArena>& arena) {
    if (!arena || arena.get() == string_arena_.get()) {
      return;
    }
    for (const auto& existing : retained_arenas_) {
      if (existing.get() == arena.get()) {
        return;
      }
    }
    retained_arenas_.push_back(arena);
  };
  if (source.string_arena_) {
    add_unique(source.string_arena_);
  }
  for (const auto& a : source.retained_arenas_) {
    add_unique(a);
  }
}

void ColumnVector::PromoteToHeterogeneous() {
  if (is_constant_) {
    MaterializeConstant();
  }
  if (!dict_materialized_) {
    MaterializeDictStrings();
  }
  if (heterogeneous_) {
    return;
  }
  std::vector<Value> boxed;
  boxed.reserve(size_);
  for (size_t i = 0; i < size_; ++i) {
    boxed.push_back(ValueAt(i));
  }
  integers_.clear();
  doubles_.clear();
  decimals128_.clear();
  timestamps_.clear();
  decimal_layout_ = DecimalLayout::kNone;
  decimal_scale_ = kUnspecifiedDecimalScale;
  decimal_fallback_ = false;
  decimal_has_value_ = false;
  string_slices_.clear();
  string_arena_.reset();
  retained_arenas_.clear();
  strings_.clear();
  strings_materialized_ = true;
  nested_ = std::move(boxed);
  heterogeneous_ = true;
  type_ = ValueType::kNull;
}

bool ColumnVector::PrepareAppendScalar(ValueType in_type, bool in_unsigned,
                                       std::string_view mismatch_msg) {
  if (type_ == ValueType::kNull) {
    type_ = in_type;
    unsigned_ = in_unsigned;
    MaterializeInferredStorage();
    return true;
  }
  if (type_ == ValueType::kInt64 && in_type == ValueType::kInt64 &&
      in_unsigned != unsigned_ && size_ == 0) {
    unsigned_ = in_unsigned;
    return true;
  }
  if (type_ != in_type ||
      (type_ == ValueType::kInt64 && in_unsigned != unsigned_)) {
    if (allow_heterogeneous_ ||
        (type_ == ValueType::kInt64 && in_type == ValueType::kInt64)) {
      PromoteToHeterogeneous();
      EnsureNullBit(size_, false);
      return false;
    }
    CHECK_MSG(false, mismatch_msg.empty()
                         ? ("column vector type mismatch: column=" +
                            std::string(ValueTypeToString(type_)) +
                            " value=" + std::string(ValueTypeToString(in_type)))
                         : std::string(mismatch_msg));
  }
  return true;
}

template <typename ValRef>
void ColumnVector::AppendImpl(ValRef&& value) {
  assert(!direct_write_active_ &&
         "ColumnVector::Append during active direct write");
  if (is_constant_) {
    MaterializeConstant();
  }
  if (!dict_materialized_) {
    MaterializeDictStrings();
  }
  const bool is_null = value.IsNull();
  const bool mixed_text = !is_null && value.type == ValueType::kVarChar &&
                          type_ == ValueType::kVarChar && observed_collation_ &&
                          CollationOf(value) != collation_;
  if ((value.IsVector() || value.IsJson() || mixed_text) && !heterogeneous_) {
    PromoteToHeterogeneous();
    mixed_collation_ = mixed_text;
  }
  if (heterogeneous_) {
    EnsureNullBit(size_, is_null);
    nested_.push_back(is_null ? Value() : std::forward<ValRef>(value));
    ++size_;
    return;
  }
  if (!is_null && !PrepareAppendScalar(value.type, value.IsUnsigned(), {})) {
    nested_.push_back(std::forward<ValRef>(value));
    ++size_;
    return;
  }
  EnsureNullBit(size_, is_null);
  if (is_null) {
    AppendDefault();
  } else {
    ObserveCollation(value);
    switch (type_) {
      case ValueType::kInt64:
      case ValueType::kDate:
      case ValueType::kTime:
        integers_.push_back(value.value.int_value);
        break;
      case ValueType::kTimestamp:
      case ValueType::kDatetime:
        timestamps_.push_back(value.value.timestamp_value);
        break;
      case ValueType::kDouble:
        doubles_.push_back(value.value.double_value);
        break;
      case ValueType::kVarChar:
      case ValueType::kBytes:
        PushRecycledString(value.value.varchar_value);
        break;
      case ValueType::kArray:
      case ValueType::kStruct:
      case ValueType::kInterval:
        nested_.push_back(std::forward<ValRef>(value));
        break;
      case ValueType::kNumeric:
        AppendNumeric(value.AsNumeric());
        break;
      case ValueType::kNull:
        break;
    }
  }
  ++size_;
}

void ColumnVector::Append(const Value& value) { AppendImpl(value); }

void ColumnVector::Append(Value&& value) { AppendImpl(std::move(value)); }

void ColumnVector::AppendFrom(const ColumnVector& source, size_t index) {
  assert(!direct_write_active_ &&
         "ColumnVector::AppendFrom during active direct write");
  assert(index < source.Size() && "ColumnVector::AppendFrom out of range");
  if (is_constant_) {
    MaterializeConstant();
  }
  if (source.is_constant_) {
    Append(source.ValueAt(0));
    return;
  }
  if (!dict_materialized_) {
    MaterializeDictStrings();
  }
  if (!source.dict_materialized_) {
    source.MaterializeDictStrings();
  }
  if (source.IsHeterogeneous() || heterogeneous_) {
    Append(source.ValueAt(index));
    return;
  }
  const bool is_null = source.IsNull(index);
  if (is_null) {
    if (type_ == ValueType::kVarChar && !mixed_collation_ &&
        !source.HasMixedCollation() &&
        source.ColumnCollation() != Collation::kNone) {
      if (observed_collation_ && source.ColumnCollation() != collation_) {
        PromoteToHeterogeneous();
        mixed_collation_ = true;
        EnsureNullBit(size_, true);
        nested_.emplace_back();
        ++size_;
        return;
      }
      if (!observed_collation_) {
        collation_ = source.ColumnCollation();
        observed_collation_ = true;
      }
    }
    EnsureNullBit(size_, true);
    AppendDefault();
    ++size_;
    return;
  }
  if (source.Type() == ValueType::kVarChar && type_ == ValueType::kVarChar &&
      observed_collation_ && source.ColumnCollation() != collation_) {
    PromoteToHeterogeneous();
    mixed_collation_ = true;
    EnsureNullBit(size_, false);
    nested_.push_back(source.ValueAt(index));
    ++size_;
    return;
  }
  if (!PrepareAppendScalar(source.type_, source.unsigned_,
                           "column vector type mismatch")) {
    nested_.push_back(source.ValueAt(index));
    ++size_;
    return;
  }
  EnsureNullBit(size_, false);
  if (type_ == ValueType::kVarChar && !mixed_collation_) {
    ObserveCollationValue(source.ColumnCollation());
  }
  switch (type_) {
    case ValueType::kInt64:
    case ValueType::kDate:
    case ValueType::kTime:
      integers_.push_back(source.integers_[index]);
      break;
    case ValueType::kTimestamp:
    case ValueType::kDatetime:
      timestamps_.push_back(source.timestamps_[index]);
      break;
    case ValueType::kDouble:
      doubles_.push_back(source.doubles_[index]);
      break;
    case ValueType::kVarChar:
    case ValueType::kBytes:
      PushRecycledString(source.StringViewAt(index));
      break;
    case ValueType::kArray:
    case ValueType::kStruct:
    case ValueType::kInterval:
      nested_.push_back(source.nested_[index]);
      break;
    case ValueType::kNumeric:
      AppendNumeric(source.NumericAt(index));
      break;
    case ValueType::kNull:
      break;
  }
  ++size_;
}

bool ColumnVector::PrepareBatchAppend(const ColumnVector& source) {
  const bool collation_compatible =
      type_ != ValueType::kVarChar || !observed_collation_ ||
      (!source.HasMixedCollation() && source.ColumnCollation() == collation_);
  const bool unsigned_compatible =
      type_ != ValueType::kInt64 || size_ == 0 || unsigned_ == source.unsigned_;
  const bool type_compatible =
      type_ == ValueType::kNull || type_ == source.type_;
  const bool numeric_compatible =
      type_ != ValueType::kNumeric || source.type_ != ValueType::kNumeric ||
      (source.decimal_layout_ == DecimalLayout::kNone &&
       !source.decimal_fallback_) ||
      (decimal_layout_ == DecimalLayout::kNone && !decimal_fallback_) ||
      (decimal_fallback_ && source.decimal_fallback_) ||
      (!decimal_fallback_ && !source.decimal_fallback_ &&
       decimal_layout_ == source.decimal_layout_ &&
       decimal_scale_ == source.decimal_scale_);
  if (!type_compatible || !unsigned_compatible || !collation_compatible ||
      !numeric_compatible) {
    return false;
  }
  if (type_ == ValueType::kNull) {
    type_ = source.type_;
    unsigned_ = source.unsigned_;
    MaterializeInferredStorage();
  } else if (type_ == ValueType::kInt64 && size_ == 0) {
    unsigned_ = source.unsigned_;
  }
  return true;
}

void ColumnVector::ResizeBitmapForAppend(size_t count) {
  size_ += count;
  null_bitmap_.resize((size_ + 63) / 64, 0);
}

template <typename IdxFn>
void ColumnVector::AppendIndexedFrom(const ColumnVector& source, size_t offset,
                                     size_t count, const uint32_t* selection,
                                     IdxFn&& index_at) {
  assert(!direct_write_active_ &&
         "ColumnVector::AppendIndexedFrom during active direct write");
  if (count == 0) {
    return;
  }
  bool has_null_sentinel = false;
  if (selection != nullptr) {
    for (size_t i = 0; i < count; ++i) {
      if (selection[i] == kNullRowIndex) {
        has_null_sentinel = true;
        break;
      }
    }
  }
  if (source.is_constant_) {
    if (!has_null_sentinel && size_ == 0 && !heterogeneous_ &&
        (type_ == ValueType::kNull || type_ == source.type_)) {
      SetConstant(source.ValueAt(0), count);
      return;
    }
    if (is_constant_) {
      MaterializeConstant();
    }
    const Value cv = source.ValueAt(0);
    for (size_t i = 0; i < count; ++i) {
      if (has_null_sentinel && selection[i] == kNullRowIndex) {
        Append(Value{});
      } else {
        Append(cv);
      }
    }
    return;
  }
  if (is_constant_) {
    MaterializeConstant();
  }
  // One codebook can span multiple runs, including a permuted selection.
  // A different dictionary or a flat append ends the encoded run.
  const bool keep_codes =
      &source != this && source.HasDictCodes() && !heterogeneous_ &&
      (type_ == ValueType::kVarChar || type_ == ValueType::kNull) &&
      (size_ == 0 || (HasDictCodes() && dict_entries_ == source.dict_entries_));
  if (!keep_codes && !dict_materialized_) MaterializeDictStrings();
  if (!keep_codes && !source.dict_materialized_)
    source.MaterializeDictStrings();
  if (&source == this || source.IsHeterogeneous() || heterogeneous_) {
    for (size_t i = 0; i < count; ++i) {
      const size_t idx = index_at(i);
      Append(idx == kNullRowIndex ? Value{} : source.ValueAt(idx));
    }
    return;
  }
  if (source.type_ == ValueType::kNull) {
    AppendNullBatch(count);
    return;
  }
  if (!PrepareBatchAppend(source)) {
    for (size_t i = 0; i < count; ++i) {
      const size_t idx = index_at(i);
      if (idx == kNullRowIndex) {
        Append(Value{});
      } else {
        AppendFrom(source, idx);
      }
    }
    return;
  }
  const size_t old_size = size_;
  ResizeBitmapForAppend(count);
  if (has_null_sentinel) {
    const bool src_has_nulls = !source.null_bitmap_.empty();
    for (size_t i = 0; i < count; ++i) {
      const uint32_t idx = selection[i];
      if (idx == kNullRowIndex || (src_has_nulls && source.IsNull(idx))) {
        EnsureNullBit(old_size + i, true);
      }
    }
  } else if (!source.null_bitmap_.empty()) {
    if (selection == nullptr && (old_size % 64) == 0 && (offset % 64) == 0) {
      const size_t dst_word = old_size / 64;
      const size_t src_word_base = offset / 64;
      const size_t words_to_copy = (count + 63) / 64;
      for (size_t w = 0;
           w < words_to_copy && src_word_base + w < source.null_bitmap_.size();
           ++w) {
        null_bitmap_[dst_word + w] = source.null_bitmap_[src_word_base + w];
      }
      if ((count % 64) != 0 &&
          dst_word + words_to_copy - 1 < null_bitmap_.size()) {
        null_bitmap_[dst_word + words_to_copy - 1] &=
            (uint64_t{1} << (count % 64)) - 1ULL;
      }
    } else {
      const auto first_w =
          static_cast<ptrdiff_t>(selection == nullptr ? offset / 64 : 0);
      const auto last_w = static_cast<ptrdiff_t>(
          selection == nullptr
              ? std::min(source.null_bitmap_.size(), (offset + count + 63) / 64)
              : source.null_bitmap_.size());
      const bool has_null = std::any_of(source.null_bitmap_.begin() + first_w,
                                        source.null_bitmap_.begin() + last_w,
                                        [](uint64_t w) { return w != 0; });
      if (has_null) {
        for (size_t i = 0; i < count; ++i) {
          if (source.IsNull(index_at(i))) {
            EnsureNullBit(old_size + i, true);
          }
        }
      }
    }
  }
  if (keep_codes) {
    const bool same_dict =
        old_size > 0 && dict_entries_.get() == source.dict_entries_.get();
    dict_entries_ = source.dict_entries_;
    dict_id_ = source.dict_id_;
    dict_gen_ = source.dict_gen_;
    dict_ordered_ = same_dict ? (dict_ordered_ && source.dict_ordered_)
                              : source.dict_ordered_;
    dict_materialized_ = false;
    strings_materialized_ = false;
    dict_codes_.resize(size_);
    if (has_null_sentinel) {
      for (size_t i = 0; i < count; ++i) {
        const uint32_t idx = selection[i];
        dict_codes_[old_size + i] =
            idx == kNullRowIndex ? uint8_t{0} : source.dict_codes_[idx];
      }
    } else {
      for (size_t i = 0; i < count; ++i)
        dict_codes_[old_size + i] = source.dict_codes_[index_at(i)];
    }
    ObserveSourceCollation(source);
    return;
  }
  const auto begin_off = static_cast<ptrdiff_t>(offset);
  const auto end_off = static_cast<ptrdiff_t>(offset + count);
  auto append_pod = [&](auto& dst_vec, const auto& src_vec) {
    if (selection == nullptr) {
      dst_vec.insert(dst_vec.end(), src_vec.begin() + begin_off,
                     src_vec.begin() + end_off);
      return;
    }
    dst_vec.resize(old_size + count);
    auto* dst = dst_vec.data() + old_size;
    const auto* src = src_vec.data();
    if (has_null_sentinel) {
      using Elem = std::decay_t<decltype(dst[0])>;
      for (size_t i = 0; i < count; ++i) {
        const uint32_t idx = selection[i];
        dst[i] = idx == kNullRowIndex ? Elem{} : src[idx];
      }
      return;
    }
    for (size_t i = 0; i < count; ++i) {
      dst[i] = src[selection[i]];
    }
  };
  switch (type_) {
    case ValueType::kInt64:
    case ValueType::kDate:
    case ValueType::kTime:
      append_pod(integers_, source.integers_);
      break;
    case ValueType::kTimestamp:
    case ValueType::kDatetime:
      append_pod(timestamps_, source.timestamps_);
      break;
    case ValueType::kDouble:
      append_pod(doubles_, source.doubles_);
      break;
    case ValueType::kVarChar:
    case ValueType::kBytes:
      strings_materialized_ = false;
      RetainArenasFrom(source);
      if (selection == nullptr) {
        string_slices_.insert(string_slices_.end(),
                              source.string_slices_.begin() + begin_off,
                              source.string_slices_.begin() + end_off);
      } else if (has_null_sentinel) {
        ReserveGeometric(string_slices_, count);
        for (size_t i = 0; i < count; ++i) {
          const uint32_t idx = selection[i];
          string_slices_.push_back(idx == kNullRowIndex
                                       ? StringSlice{}
                                       : source.string_slices_[idx]);
        }
      } else {
        ReserveGeometric(string_slices_, count);
        for (size_t i = 0; i < count; ++i) {
          string_slices_.push_back(source.string_slices_[index_at(i)]);
        }
      }
      ObserveSourceCollation(source);
      break;
    case ValueType::kArray:
    case ValueType::kStruct:
    case ValueType::kInterval:
      append_pod(nested_, source.nested_);
      break;
    case ValueType::kNumeric:
      if (source.decimal_layout_ == DecimalLayout::kNone &&
          !source.decimal_fallback_) {
        MaterializeInferredStorage();
      } else {
        if (decimal_layout_ == DecimalLayout::kNone && !decimal_fallback_) {
          decimal_layout_ = source.decimal_layout_;
          decimal_scale_ = source.decimal_scale_;
          decimal_fallback_ = source.decimal_fallback_;
          if (decimal_fallback_) {
            nested_.assign(old_size, Value{});
          } else if (decimal_layout_ == DecimalLayout::kDec64) {
            integers_.assign(old_size, 0);
          } else {
            decimals128_.assign(old_size, Decimal128Bits{});
          }
        }
        if (decimal_fallback_) {
          append_pod(nested_, source.nested_);
        } else if (decimal_layout_ == DecimalLayout::kDec64) {
          append_pod(integers_, source.integers_);
        } else {
          append_pod(decimals128_, source.decimals128_);
        }
        decimal_has_value_ = decimal_has_value_ || source.decimal_has_value_;
      }
      break;
    case ValueType::kNull:
      break;
  }
}

void ColumnVector::AppendRange(const ColumnVector& source) {
  AppendSlice(source, 0, source.Size());
}

void ColumnVector::AppendSlice(const ColumnVector& source, size_t offset,
                               size_t count) {
  assert(offset + count <= source.size_ &&
         "ColumnVector::AppendSlice out of range");
  AppendIndexedFrom(source, offset, count, nullptr,
                    [offset](size_t i) { return offset + i; });
}

void ColumnVector::AppendGatherFrom(const ColumnVector& source,
                                    const uint32_t* selection, size_t count) {
  if (count == 0 || selection == nullptr) {
    return;
  }
  AppendIndexedFrom(source, 0, count, selection,
                    [selection](size_t i) { return selection[i]; });
}

void ColumnVector::AppendNullBatch(size_t count, ZoneMap* zone_map) {
  assert(!direct_write_active_ &&
         "ColumnVector::AppendNullBatch during active direct write");
  if (count == 0) {
    return;
  }
  if (is_constant_) {
    MaterializeConstant();
  }
  if (!dict_materialized_) {
    MaterializeDictStrings();
  }
  const size_t old_size = size_;
  ResizeBitmapForAppend(count);
  for (size_t i = 0; i < count; ++i) {
    const size_t idx = old_size + i;
    null_bitmap_[idx / 64] |= uint64_t{1} << (idx % 64);
  }
  if (!heterogeneous_ &&
      (type_ == ValueType::kVarChar || type_ == ValueType::kBytes)) {
    strings_materialized_ = false;
    string_slices_.resize(size_);
  } else {
    MaterializeInferredStorage();
  }
  if (zone_map != nullptr) {
    zone_map->AddNulls(count);
  }
}

namespace {
template <typename ValAtFn>
void AppendBoxedBatch(ColumnVector* dst, size_t count, ZoneMap* zone_map,
                      ValAtFn&& val_at) {
  for (size_t i = 0; i < count; ++i) {
    Value v = val_at(i);
    if (zone_map != nullptr) {
      zone_map->Add(v);
    }
    dst->Append(std::move(v));
  }
}

template <typename T, typename ObserveFn>
void AppendTypedBatchValues(size_t old_size, std::vector<uint64_t>& null_bitmap,
                            std::vector<T>& dst, const T* values,
                            const uint8_t* nulls, size_t count, T zero_val,
                            size_t* null_cnt, ObserveFn&& observe) {
  if (nulls == nullptr) {
    dst.insert(dst.end(), values, values + count);
    observe(values, count);
    return;
  }
  for (size_t i = 0; i < count; ++i) {
    if (nulls[i] != 0) {
      null_bitmap[(old_size + i) / 64] |= uint64_t{1} << ((old_size + i) % 64);
      dst.push_back(zero_val);
      ++(*null_cnt);
    } else {
      dst.push_back(values[i]);
      observe(&values[i], 1);
    }
  }
}

template <typename Fn>
void VisitColStorage(ValueType type, bool hetero, DecimalLayout dec_layout,
                     bool dec_fallback, std::vector<int64_t>& ints,
                     std::vector<double>& doubles,
                     std::vector<Decimal128Bits>& dec128,
                     std::vector<TimestampValue>& timestamps,
                     std::vector<StringSlice>& strs, std::vector<Value>& nested,
                     Fn&& fn) {
  if (hetero) {
    fn(nested);
    return;
  }
  switch (type) {
    case VT::kInt64:
    case VT::kDate:
    case VT::kTime:
      fn(ints);
      break;
    case VT::kTimestamp:
    case VT::kDatetime:
      fn(timestamps);
      break;
    case VT::kDouble:
      fn(doubles);
      break;
    case VT::kVarChar:
    case VT::kBytes:
      fn(strs);
      break;
    case VT::kArray:
    case VT::kStruct:
    case VT::kInterval:
      fn(nested);
      break;
    case VT::kNumeric:
      if (dec_layout == DecimalLayout::kDec64) {
        fn(ints);
      } else if (dec_layout == DecimalLayout::kDec128) {
        fn(dec128);
      } else if (dec_fallback) {
        fn(nested);
      }
      break;
    case VT::kNull:
      break;
  }
}
}  // namespace

bool ColumnVector::PrepareTypedBatch(ValueType vt, bool want_unsigned,
                                     bool check_plain_text) {
  assert(!direct_write_active_ &&
         "ColumnVector batch append during active direct write");
  if (is_constant_) {
    MaterializeConstant();
  }
  if (!heterogeneous_ && type_ == ValueType::kNull) {
    type_ = vt;
    unsigned_ = want_unsigned;
    MaterializeInferredStorage();
  } else if (!heterogeneous_ && vt == ValueType::kInt64 &&
             type_ == ValueType::kInt64 && size_ == 0) {
    unsigned_ = want_unsigned;
  }
  return !heterogeneous_ && type_ == vt &&
         (vt != ValueType::kInt64 || unsigned_ == want_unsigned) &&
         (!check_plain_text || !observed_collation_ ||
          collation_ == Collation::kNone);
}

void ColumnVector::AppendIntBatch(ValueType type, bool is_unsigned,
                                  const int64_t* values, const uint8_t* nulls,
                                  size_t count, ZoneMap* zone_map) {
  if (count == 0 || values == nullptr) {
    return;
  }
  if (type != ValueType::kInt64) {
    CHECK_MSG(type == ValueType::kDate || type == ValueType::kTime,
              "AppendIntBatch requires INT64, DATE, or TIME");
  }
  const bool want_unsigned = (type == ValueType::kInt64) && is_unsigned;
  if (!PrepareTypedBatch(type, want_unsigned)) {
    AppendBoxedBatch(this, count, zone_map, [&](size_t i) {
      if (nulls != nullptr && nulls[i] != 0) {
        return Value();
      }
      if (type == ValueType::kDate) {
        return Value::DateFromDays(values[i]);
      }
      if (type == ValueType::kTime) {
        return Value::TimeFromNanos(values[i]);
      }
      Value v(values[i]);
      return want_unsigned ? v.WithUnsigned() : v;
    });
    return;
  }
  const size_t old_size = size_;
  ResizeBitmapForAppend(count);
  ReserveGeometric(integers_, count);
  size_t null_cnt = 0, non_null = 0;
  int64_t mn = std::numeric_limits<int64_t>::max();
  int64_t mx = std::numeric_limits<int64_t>::min();
  AppendTypedBatchValues(old_size, null_bitmap_, integers_, values, nulls,
                         count, int64_t{0}, &null_cnt,
                         [&](const int64_t* p, size_t n) {
                           if (type == ValueType::kTime) {
                             for (size_t i = 0; i < n; ++i) {
                               assert(IsValidTimeNanos(p[i]));
                               if (zone_map != nullptr) {
                                 zone_map->Add(Value::TimeFromNanos(p[i]));
                               }
                             }
                             return;
                           }
                           if (!zone_map) return;
                           if (want_unsigned) {
                             for (size_t i = 0; i < n; ++i)
                               zone_map->Add(Value(p[i]).WithUnsigned());
                             return;
                           }
                           // Reduce each contiguous run in registers. Publish
                           // its bounds once.
                           auto lo = mn, hi = mx;
                           for (size_t i = 0; i < n; ++i) {
                             lo = std::min(lo, p[i]);
                             hi = std::max(hi, p[i]);
                           }
                           mn = lo;
                           mx = hi;
                           non_null += n;
                         });
  if (zone_map != nullptr) {
    zone_map->AddNulls(null_cnt);
    if (!want_unsigned && non_null > 0) {
      type == ValueType::kDate ? zone_map->AddDateRange(mn, mx, non_null)
                               : zone_map->AddIntRange(mn, mx, non_null);
    }
  }
}

void ColumnVector::AppendDoubleBatch(const double* values, const uint8_t* nulls,
                                     size_t count, ZoneMap* zone_map) {
  if (count == 0 || values == nullptr) {
    return;
  }
  if (!PrepareTypedBatch(ValueType::kDouble, false)) {
    AppendBoxedBatch(this, count, zone_map, [&](size_t i) {
      return (nulls != nullptr && nulls[i] != 0) ? Value() : Value(values[i]);
    });
    return;
  }
  const size_t old_size = size_;
  ResizeBitmapForAppend(count);
  ReserveGeometric(doubles_, count);
  size_t null_cnt = 0, non_null = 0;
  bool has_bounds = false, saw_nan = false;
  double mn = 0.0, mx = 0.0;
  AppendTypedBatchValues(old_size, null_bitmap_, doubles_, values, nulls, count,
                         0.0, &null_cnt, [&](const double* p, size_t n) {
                           if (zone_map == nullptr) {
                             return;
                           }
                           for (size_t i = 0; i < n; ++i) {
                             if (std::isnan(p[i])) {
                               saw_nan = true;
                             } else {
                               mn = has_bounds ? std::min(mn, p[i]) : p[i];
                               mx = has_bounds ? std::max(mx, p[i]) : p[i];
                               has_bounds = true;
                             }
                             ++non_null;
                           }
                         });
  if (zone_map != nullptr) {
    zone_map->AddNulls(null_cnt);
    zone_map->AddDoubleRange(mn, mx, has_bounds, saw_nan, non_null);
  }
}

void ColumnVector::WidenDecimal64To128() {
  assert(type_ == ValueType::kNumeric && !heterogeneous_ && !is_constant_);
  assert(decimal_layout_ == DecimalLayout::kDec64);
  assert(integers_.size() == size_);
  decimals128_.resize(size_);
  for (size_t i = 0; i < size_; ++i) {
    decimals128_[i] = Decimal128Bits::FromInt64(integers_[i]);
  }
  std::vector<int64_t>().swap(integers_);
  decimal_layout_ = DecimalLayout::kDec128;
}

void ColumnVector::DemoteDecimalToNested() {
  assert(type_ == ValueType::kNumeric && !heterogeneous_ && !is_constant_);
  if (decimal_fallback_) {
    return;
  }
  std::vector<Value> boxed;
  boxed.reserve(size_ + 1);
  for (size_t i = 0; i < size_; ++i) {
    if (IsNull(i)) {
      boxed.emplace_back();
    } else if (decimal_layout_ == DecimalLayout::kDec64) {
      boxed.push_back(
          Value::Numeric(Decimal64ToNumeric(integers_[i], decimal_scale_)));
    } else if (decimal_layout_ == DecimalLayout::kDec128) {
      boxed.push_back(
          Value::Numeric(decimals128_[i].ToNumeric(decimal_scale_)));
    } else {
      boxed.emplace_back();
    }
  }
  std::vector<int64_t>().swap(integers_);
  std::vector<Decimal128Bits>().swap(decimals128_);
  nested_ = std::move(boxed);
  decimal_layout_ = DecimalLayout::kNone;
  decimal_scale_ = kUnspecifiedDecimalScale;
  decimal_fallback_ = true;
}

void ColumnVector::AppendNumeric(const Numeric128& n) {
  assert(type_ == ValueType::kNumeric && !heterogeneous_ && !is_constant_);
  if (decimal_fallback_) {
    nested_.push_back(Value::Numeric(n));
    decimal_has_value_ = true;
    return;
  }
  const uint8_t s = n.Scale();
  if (s > Numeric128::kMaxNumericScale) {
    DemoteDecimalToNested();
    nested_.push_back(Value::Numeric(n));
    decimal_has_value_ = true;
    return;
  }
  if (decimal_layout_ == DecimalLayout::kNone) {
    int64_t v64 = 0;
    decimal_scale_ = s;
    if (FitsDecimal64(n, &v64)) {
      decimal_layout_ = DecimalLayout::kDec64;
      integers_.assign(size_, 0);
      integers_.push_back(v64);
    } else {
      decimal_layout_ = DecimalLayout::kDec128;
      decimals128_.assign(size_, Decimal128Bits{});
      decimals128_.push_back(Decimal128Bits::FromNumeric(n));
    }
    decimal_has_value_ = true;
    return;
  }
  if (s != decimal_scale_) {
    if (decimal_has_value_) {
      DemoteDecimalToNested();
      nested_.push_back(Value::Numeric(n));
      return;
    }
    decimal_scale_ = s;
  }
  if (decimal_layout_ == DecimalLayout::kDec64) {
    int64_t v64 = 0;
    if (FitsDecimal64(n, &v64)) {
      integers_.push_back(v64);
    } else {
      WidenDecimal64To128();
      decimals128_.push_back(Decimal128Bits::FromNumeric(n));
    }
  } else {
    decimals128_.push_back(Decimal128Bits::FromNumeric(n));
  }
  decimal_has_value_ = true;
}

void ColumnVector::AppendDecimal64Batch(uint8_t scale, const int64_t* values,
                                        const uint8_t* nulls, size_t count,
                                        ZoneMap* zone_map) {
  if (count == 0 || values == nullptr) {
    return;
  }
  CHECK_MSG(scale <= Numeric128::kMaxScale,
            "AppendDecimal64Batch scale out of range");
  const bool can_pack = scale <= Numeric128::kMaxNumericScale &&
                        PrepareTypedBatch(ValueType::kNumeric, false) &&
                        !decimal_fallback_ &&
                        (decimal_layout_ == DecimalLayout::kNone ||
                         (decimal_layout_ == DecimalLayout::kDec64 &&
                          (decimal_scale_ == scale || !decimal_has_value_)));
  if (!can_pack) {
    AppendBoxedBatch(this, count, zone_map, [&](size_t i) {
      if (nulls != nullptr && nulls[i] != 0) {
        return Value();
      }
      assert(IsValidDecimal64Unscaled(values[i]));
      return Value::Numeric(Decimal64ToNumeric(values[i], scale));
    });
    return;
  }
  if (decimal_layout_ == DecimalLayout::kNone) {
    decimal_layout_ = DecimalLayout::kDec64;
    integers_.assign(size_, 0);
  }
  decimal_scale_ = scale;
  const size_t old_size = size_;
  ResizeBitmapForAppend(count);
  ReserveGeometric(integers_, count);
  size_t null_cnt = 0;
  AppendTypedBatchValues(
      old_size, null_bitmap_, integers_, values, nulls, count, int64_t{0},
      &null_cnt, [&](const int64_t* p, size_t n) {
        for (size_t i = 0; i < n; ++i) {
          assert(IsValidDecimal64Unscaled(p[i]));
          if (zone_map != nullptr) {
            zone_map->Add(Value::Numeric(Decimal64ToNumeric(p[i], scale)));
          }
        }
      });
  if (null_cnt < count) {
    decimal_has_value_ = true;
  }
  if (zone_map != nullptr) {
    zone_map->AddNulls(null_cnt);
  }
}

void ColumnVector::AppendDecimal128Batch(uint8_t scale,
                                         const Decimal128Bits* values,
                                         const uint8_t* nulls, size_t count,
                                         ZoneMap* zone_map) {
  if (count == 0 || values == nullptr) {
    return;
  }
  CHECK_MSG(scale <= Numeric128::kMaxScale,
            "AppendDecimal128Batch scale out of range");
  const bool can_pack = scale <= Numeric128::kMaxNumericScale &&
                        PrepareTypedBatch(ValueType::kNumeric, false) &&
                        !decimal_fallback_ &&
                        (decimal_layout_ == DecimalLayout::kNone ||
                         decimal_scale_ == scale || !decimal_has_value_);
  if (!can_pack) {
    AppendBoxedBatch(this, count, zone_map, [&](size_t i) {
      if (nulls != nullptr && nulls[i] != 0) {
        return Value();
      }
      assert(IsValidDecimal128Bits(values[i]));
      return Value::Numeric(values[i].ToNumeric(scale));
    });
    return;
  }
  if (decimal_layout_ == DecimalLayout::kNone) {
    decimal_layout_ = DecimalLayout::kDec128;
    decimals128_.assign(size_, Decimal128Bits{});
  } else if (decimal_layout_ == DecimalLayout::kDec64) {
    WidenDecimal64To128();
  }
  decimal_scale_ = scale;
  const size_t old_size = size_;
  ResizeBitmapForAppend(count);
  ReserveGeometric(decimals128_, count);
  size_t null_cnt = 0;
  AppendTypedBatchValues(
      old_size, null_bitmap_, decimals128_, values, nulls, count,
      Decimal128Bits{}, &null_cnt, [&](const Decimal128Bits* p, size_t n) {
        for (size_t i = 0; i < n; ++i) {
          assert(IsValidDecimal128Bits(p[i]));
          if (zone_map != nullptr) {
            zone_map->Add(Value::Numeric(p[i].ToNumeric(scale)));
          }
        }
      });
  if (null_cnt < count) {
    decimal_has_value_ = true;
  }
  if (zone_map != nullptr) {
    zone_map->AddNulls(null_cnt);
  }
}

void ColumnVector::AppendTimestampBatch(ValueType type,
                                        const TimestampValue* values,
                                        const uint8_t* nulls, size_t count,
                                        ZoneMap* zone_map) {
  if (count == 0 || values == nullptr) {
    return;
  }
  CHECK_MSG(type == ValueType::kTimestamp || type == ValueType::kDatetime,
            "AppendTimestampBatch requires TIMESTAMP or DATETIME");
  const auto box = [type](TimestampValue v) {
    return type == ValueType::kTimestamp ? Value::Timestamp(v)
                                         : Value::Datetime(v);
  };
  if (!PrepareTypedBatch(type, false)) {
    AppendBoxedBatch(this, count, zone_map, [&](size_t i) {
      return (nulls != nullptr && nulls[i] != 0) ? Value() : box(values[i]);
    });
    return;
  }
  const size_t old_size = size_;
  ResizeBitmapForAppend(count);
  ReserveGeometric(timestamps_, count);
  size_t null_cnt = 0;
  AppendTypedBatchValues(old_size, null_bitmap_, timestamps_, values, nulls,
                         count, TimestampValue{}, &null_cnt,
                         [&](const TimestampValue* p, size_t n) {
                           for (size_t i = 0; i < n; ++i) {
                             assert(p[i].IsValid());
                             if (zone_map != nullptr) {
                               zone_map->Add(box(p[i]));
                             }
                           }
                         });
  if (zone_map != nullptr) {
    zone_map->AddNulls(null_cnt);
  }
}

void ColumnVector::AppendStringViewBatch(const std::string_view* values,
                                         const uint8_t* nulls, size_t count,
                                         ZoneMap* zone_map) {
  if (count == 0 || values == nullptr) {
    return;
  }
  if (!dict_materialized_) {
    MaterializeDictStrings();
  }
  if (!PrepareTypedBatch(ValueType::kVarChar, false, true)) {
    AppendBoxedBatch(this, count, zone_map, [&](size_t i) {
      return (nulls != nullptr && nulls[i] != 0)
                 ? Value()
                 : Value(std::string(values[i]));
    });
    return;
  }
  const size_t old_size = size_;
  ResizeBitmapForAppend(count);
  ReserveGeometric(string_slices_, count);
  size_t null_cnt = 0, non_null = 0;
  std::string_view mn, mx;
  if (nulls == nullptr) {
    if (zone_map == nullptr) {
      for (size_t i = 0; i < count; ++i) {
        PushRecycledString(values[i]);
      }
      non_null = count;
    } else {
      mn = values[0];
      mx = values[0];
      PushRecycledString(values[0]);
      for (size_t i = 1; i < count; ++i) {
        const std::string_view sv = values[i];
        PushRecycledString(sv);
        if (sv < mn) {
          mn = sv;
        }
        if (sv > mx) {
          mx = sv;
        }
      }
      non_null = count;
    }
  } else {
    for (size_t i = 0; i < count; ++i) {
      if (nulls[i] != 0) {
        null_bitmap_[(old_size + i) / 64] |= uint64_t{1}
                                             << ((old_size + i) % 64);
        PushRecycledEmptyString();
        ++null_cnt;
      } else {
        PushRecycledString(values[i]);
        if (zone_map != nullptr) {
          mn = (non_null == 0) ? values[i] : std::min(mn, values[i]);
          mx = (non_null == 0) ? values[i] : std::max(mx, values[i]);
        }
        ++non_null;
      }
    }
  }
  if (non_null > 0 && !observed_collation_) {
    observed_collation_ = true;
    collation_ = Collation::kNone;
  }
  if (zone_map != nullptr) {
    zone_map->AddNulls(null_cnt);
    zone_map->AddStringRange(mn, mx, non_null);
  }
}

void ColumnVector::MaterializeDictStrings() const {
  if (dict_materialized_) {
    return;
  }
  string_slices_.clear();
  string_slices_.reserve(size_);
  strings_materialized_ = false;
  if (dict_entries_ != nullptr) {
    const auto& entries = *dict_entries_;
    const size_t n = size_;
    const bool has_nulls = !null_bitmap_.empty();
    for (size_t i = 0; i < n; ++i) {
      if (has_nulls && IsNull(i)) {
        string_slices_.emplace_back();
      } else {
        const uint8_t c = dict_codes_[i];
        const std::string_view sv = c < entries.size()
                                        ? std::string_view(entries[c])
                                        : std::string_view{};
        if (sv.size() <= StringSlice::kInlineLimit) {
          string_slices_.push_back(StringSlice::MakeInline(sv));
        } else {
          if (!string_arena_) {
            string_arena_ = std::make_shared<StringArena>();
          }
          const char* ptr = string_arena_->Store(sv);
          string_slices_.push_back(
              StringSlice::MakePointer(ptr, static_cast<uint32_t>(sv.size())));
        }
      }
    }
  } else {
    string_slices_.resize(size_);
  }
  dict_materialized_ = true;
}

void ColumnVector::MaterializeStdStrings() const {
  if (strings_materialized_) {
    return;
  }
  strings_.clear();
  strings_.reserve(size_);
  for (size_t i = 0; i < size_; ++i) {
    const std::string_view sv = string_slices_[i].View();
    strings_.emplace_back(sv.data(), sv.size());
  }
  strings_materialized_ = true;
}

void ColumnVector::AppendDictCodeBatch(
    const std::shared_ptr<const std::vector<std::string>>& dict,
    const uint8_t* codes, const uint8_t* nulls, size_t count, ZoneMap* zone_map,
    uint64_t dict_id, uint64_t dict_gen, bool dict_ordered) {
  assert(!direct_write_active_ &&
         "ColumnVector::AppendDictCodeBatch during active direct write");
  if (count == 0 || codes == nullptr || dict == nullptr || dict->empty()) {
    return;
  }
  if (is_constant_) {
    MaterializeConstant();
  }
  if (size_ == 0 && !heterogeneous_ &&
      (type_ == ValueType::kVarChar || type_ == ValueType::kNull) &&
      collation_ == Collation::kNone && !mixed_collation_) {
    type_ = ValueType::kVarChar;
    unsigned_ = false;
    if (dict_entries_.get() != dict.get()) {
      dict_entries_ = dict;
    }
    dict_id_ = dict_id;
    dict_gen_ = dict_gen;
    dict_ordered_ = dict_ordered;
    dict_codes_.assign(codes, codes + count);
    strings_.clear();
    dict_materialized_ = false;
    ResizeBitmapForAppend(count);
    size_t null_cnt = 0;
    const auto& entries = *dict_entries_;
    const size_t dsz = entries.size();
    if (nulls == nullptr) {
      if (zone_map != nullptr) {
        std::array<uint64_t, 4> seen{};
        for (size_t i = 0; i < count; ++i) {
          const uint8_t c = codes[i];
          seen[c >> 6U] |= uint64_t{1} << (c & 63U);
        }
        bool first = true;
        std::string_view mn;
        std::string_view mx;
        for (size_t w = 0; w < 4; ++w) {
          uint64_t bits = seen[w];
          while (bits != 0) {
            const auto bit = static_cast<size_t>(std::countr_zero(bits));
            bits &= bits - 1;
            const size_t code = (w << 6U) | bit;
            const std::string_view sv = code < dsz
                                            ? std::string_view(entries[code])
                                            : std::string_view{};
            if (first) {
              mn = mx = sv;
              first = false;
            } else {
              if (sv < mn) {
                mn = sv;
              }
              if (sv > mx) {
                mx = sv;
              }
            }
          }
        }
        if (!first) {
          zone_map->AddStringRange(mn, mx, count);
        }
      }
    } else {
      std::string_view mn;
      std::string_view mx;
      size_t non_null = 0;
      for (size_t i = 0; i < count; ++i) {
        if (nulls[i] != 0) {
          null_bitmap_[i / 64] |= uint64_t{1} << (i % 64);
          ++null_cnt;
        } else {
          if (zone_map != nullptr) {
            const uint8_t c = codes[i];
            const std::string_view sv =
                c < dsz ? std::string_view(entries[c]) : std::string_view{};
            mn = (non_null == 0) ? sv : std::min(mn, sv);
            mx = (non_null == 0) ? sv : std::max(mx, sv);
          }
          ++non_null;
        }
      }
      if (zone_map != nullptr) {
        zone_map->AddNulls(null_cnt);
        zone_map->AddStringRange(mn, mx, non_null);
      }
    }
    if (count > null_cnt && !observed_collation_) {
      observed_collation_ = true;
      collation_ = Collation::kNone;
    }
    return;
  }
  std::vector<std::string_view> views(count);
  const auto& entries = *dict;
  const size_t dsz = entries.size();
  for (size_t i = 0; i < count; ++i) {
    if (nulls != nullptr && nulls[i] != 0) {
      continue;
    }
    const uint8_t c = codes[i];
    views[i] = c < dsz ? std::string_view(entries[c]) : std::string_view{};
  }
  AppendStringViewBatch(views.data(), nulls, count, zone_map);
}

void ColumnVector::SetConstant(const Value& value, size_t count) {
  assert(!direct_write_active_ &&
         "ColumnVector::SetConstant during active direct write");
  Reset();
  if (count == 0) {
    type_ = value.type;
    unsigned_ = value.IsUnsigned();
    return;
  }
  if (value.IsVector() || value.IsJson()) {
    Reserve(count);
    for (size_t i = 0; i < count; ++i) {
      Append(value);
    }
    return;
  }
  size_ = count;
  is_constant_ = true;
  if (value.IsNull()) {
    type_ = ValueType::kNull;
    const_is_null_ = true;
    return;
  }
  type_ = value.type;
  unsigned_ = value.IsUnsigned();
  const_is_null_ = false;
  switch (type_) {
    case ValueType::kInt64:
      integers_.push_back(value.value.int_value);
      break;
    case ValueType::kDate:
      integers_.push_back(value.DateDays());
      break;
    case ValueType::kTime:
      integers_.push_back(value.AsTimeNanos());
      break;
    case ValueType::kTimestamp:
    case ValueType::kDatetime:
      timestamps_.push_back(value.value.timestamp_value);
      break;
    case ValueType::kDouble:
      doubles_.push_back(value.value.double_value);
      break;
    case ValueType::kVarChar:
      ObserveCollation(value);
      PushRecycledString(value.value.varchar_value);
      break;
    case ValueType::kBytes:
      PushRecycledString(value.value.varchar_value);
      break;
    case ValueType::kArray:
    case ValueType::kStruct:
    case ValueType::kInterval:
      nested_.push_back(value);
      break;
    case ValueType::kNumeric: {
      const Numeric128 n = value.AsNumeric();
      int64_t v64 = 0;
      if (n.Scale() > Numeric128::kMaxNumericScale) {
        decimal_fallback_ = true;
        nested_.push_back(value);
      } else if (FitsDecimal64(n, &v64)) {
        decimal_layout_ = DecimalLayout::kDec64;
        decimal_scale_ = n.Scale();
        integers_.push_back(v64);
      } else {
        decimal_layout_ = DecimalLayout::kDec128;
        decimal_scale_ = n.Scale();
        decimals128_.push_back(Decimal128Bits::FromNumeric(n));
      }
      decimal_has_value_ = true;
      break;
    }
    case ValueType::kNull:
      const_is_null_ = true;
      break;
  }
}

void ColumnVector::MaterializeConstant() const {
  if (!is_constant_) {
    return;
  }
  is_constant_ = false;
  if (size_ == 0) {
    return;
  }
  if (const_is_null_) {
    const size_t words = (size_ + 63) / 64;
    null_bitmap_.assign(words, ~uint64_t{0});
    if ((size_ & 63U) != 0) {
      null_bitmap_.back() = (uint64_t{1} << (size_ & 63U)) - 1;
    }
    if (type_ == ValueType::kInt64 || type_ == ValueType::kDate ||
        type_ == ValueType::kTime) {
      integers_.assign(size_, 0);
    } else if (type_ == ValueType::kTimestamp ||
               type_ == ValueType::kDatetime) {
      timestamps_.assign(size_, TimestampValue{});
    } else if (type_ == ValueType::kDouble) {
      doubles_.assign(size_, 0.0);
    } else if (type_ == ValueType::kVarChar || type_ == ValueType::kBytes) {
      string_slices_.assign(size_, StringSlice{});
      strings_materialized_ = false;
    } else if (type_ == ValueType::kArray || type_ == ValueType::kStruct ||
               type_ == ValueType::kInterval) {
      nested_.assign(size_, Value{});
    } else if (type_ == ValueType::kNumeric) {
      if (decimal_layout_ == DecimalLayout::kDec64) {
        integers_.assign(size_, 0);
      } else if (decimal_layout_ == DecimalLayout::kDec128) {
        decimals128_.assign(size_, Decimal128Bits{});
      } else if (decimal_fallback_) {
        nested_.assign(size_, Value{});
      }
    }
    return;
  }
  null_bitmap_.clear();
  switch (type_) {
    case ValueType::kInt64:
    case ValueType::kDate:
    case ValueType::kTime: {
      const int64_t v = integers_.empty() ? 0 : integers_[0];
      integers_.assign(size_, v);
      break;
    }
    case ValueType::kTimestamp:
    case ValueType::kDatetime: {
      const TimestampValue v =
          timestamps_.empty() ? TimestampValue{} : timestamps_[0];
      timestamps_.assign(size_, v);
      break;
    }
    case ValueType::kDouble: {
      const double v = doubles_.empty() ? 0.0 : doubles_[0];
      doubles_.assign(size_, v);
      break;
    }
    case ValueType::kVarChar:
    case ValueType::kBytes: {
      const StringSlice v =
          string_slices_.empty() ? StringSlice{} : string_slices_[0];
      string_slices_.assign(size_, v);
      strings_materialized_ = false;
      break;
    }
    case ValueType::kArray:
    case ValueType::kStruct:
    case ValueType::kInterval: {
      const Value v = nested_.empty() ? Value{} : nested_[0];
      nested_.assign(size_, v);
      break;
    }
    case ValueType::kNumeric: {
      if (decimal_layout_ == DecimalLayout::kDec64) {
        const int64_t v = integers_.empty() ? 0 : integers_[0];
        integers_.assign(size_, v);
      } else if (decimal_layout_ == DecimalLayout::kDec128) {
        const Decimal128Bits v =
            decimals128_.empty() ? Decimal128Bits{} : decimals128_[0];
        decimals128_.assign(size_, v);
      } else {
        const Value v = nested_.empty() ? Value{} : nested_[0];
        nested_.assign(size_, v);
      }
      break;
    }
    case ValueType::kNull:
      break;
  }
}

UnifiedVectorFormat ColumnVector::ToUnifiedFormat(
    const DataChunk* chunk) const noexcept {
  UnifiedVectorFormat uvf;
  uvf.type = type_;
  uvf.is_unsigned = unsigned_;
  uvf.decimal_layout = decimal_layout_;
  uvf.decimal_scale = decimal_scale_;
  uvf.source = this;
  uvf.generation = generation_;
  if (chunk != nullptr && chunk->HasSelection()) {
    uvf.rows = chunk->Rows();
  }
  if (is_constant_) {
    uvf.format = VectorFormat::kConstant;
    uvf.const_is_null = const_is_null_;
    uvf.ints = integers_.data();
    uvf.doubles = doubles_.data();
    uvf.decimals128 = decimals128_.data();
    uvf.timestamps = timestamps_.data();
    uvf.strings = string_slices_.data();
    return uvf;
  }
  if (!null_bitmap_.empty()) {
    uvf.null_bitmap = null_bitmap_.data();
    uvf.null_words = null_bitmap_.size();
  }
  if (HasDictCodes()) {
    uvf.format = VectorFormat::kDict8;
    uvf.dict_codes = dict_codes_.data();
    uvf.dict_entries = dict_entries_.get();
    uvf.dict_id = dict_id_;
    uvf.dict_gen = dict_gen_;
    uvf.dict_ordered = dict_ordered_;
    return uvf;
  }
  uvf.format = VectorFormat::kFlat;
  uvf.ints = integers_.data();
  uvf.doubles = doubles_.data();
  uvf.decimals128 = decimals128_.data();
  uvf.timestamps = timestamps_.data();
  uvf.strings = string_slices_.data();
  return uvf;
}

void ColumnVector::RewindDirectWriteArena() noexcept {
  if (!string_arena_) {
    return;
  }
  if (!direct_write_had_arena_ || string_arena_.use_count() != 1) {
    string_arena_.reset();
  } else {
    string_arena_->Rewind(direct_write_arena_mark_);
  }
}

ColumnVector::DirectWrite ColumnVector::BeginDirectWrite(
    ValueType type, size_t max_rows, const DirectWriteOptions& options) {
  CHECK_MSG(!direct_write_active_,
            "ColumnVector::BeginDirectWrite already active");
  CHECK_MSG(size_ == 0,
            "ColumnVector::BeginDirectWrite requires an empty column");
  if (type != ValueType::kInt64) {
    CHECK_MSG(!options.is_unsigned,
              "ColumnVector::BeginDirectWrite is_unsigned requires INT64");
  }
  if (type != ValueType::kVarChar) {
    CHECK_MSG(options.collation == Collation::kNone,
              "ColumnVector::BeginDirectWrite collation requires VARCHAR");
  }
  if (type == ValueType::kNumeric) {
    CHECK_MSG((options.decimal_layout == DecimalLayout::kDec64 ||
               options.decimal_layout == DecimalLayout::kDec128) &&
                  options.decimal_scale <= Numeric128::kMaxNumericScale,
              "ColumnVector::BeginDirectWrite NUMERIC requires kDec64/kDec128 "
              "with scale <= 9");
  } else {
    CHECK_MSG(options.decimal_layout == DecimalLayout::kNone &&
                  options.decimal_scale == kUnspecifiedDecimalScale,
              "ColumnVector::BeginDirectWrite decimal options require NUMERIC");
  }

  const bool uses_ints = type == ValueType::kInt64 ||
                         type == ValueType::kDate || type == ValueType::kTime ||
                         (type == ValueType::kNumeric &&
                          options.decimal_layout == DecimalLayout::kDec64);
  const bool uses_doubles = type == ValueType::kDouble;
  const bool uses_dec128 = type == ValueType::kNumeric &&
                           options.decimal_layout == DecimalLayout::kDec128;
  const bool uses_ts =
      type == ValueType::kTimestamp || type == ValueType::kDatetime;
  const bool uses_strings =
      type == ValueType::kVarChar || type == ValueType::kBytes;
  CHECK_MSG(uses_ints || uses_doubles || uses_dec128 || uses_ts || uses_strings,
            "ColumnVector::BeginDirectWrite unsupported ValueType");

  // Drop capacity belonging to a different physical representation while
  // preserving capacity of the target buffer for zero-realloc batch reuse.
  if (!uses_ints && integers_.capacity() > 0) {
    std::vector<int64_t>().swap(integers_);
  }
  if (!uses_doubles && doubles_.capacity() > 0) {
    std::vector<double>().swap(doubles_);
  }
  if (!uses_dec128 && decimals128_.capacity() > 0) {
    std::vector<Decimal128Bits>().swap(decimals128_);
  }
  if (!uses_ts && timestamps_.capacity() > 0) {
    std::vector<TimestampValue>().swap(timestamps_);
  }
  if (!uses_strings) {
    if (string_slices_.capacity() > 0) {
      std::vector<StringSlice>().swap(string_slices_);
    }
    string_arena_.reset();
    if (retained_arenas_.capacity() > 0) {
      std::vector<std::shared_ptr<const StringArena>>().swap(retained_arenas_);
    }
    if (strings_.capacity() > 0) {
      std::vector<std::string>().swap(strings_);
    }
    if (dict_codes_.capacity() > 0) {
      std::vector<uint8_t>().swap(dict_codes_);
    }
  } else {
    if (string_arena_ && string_arena_.use_count() != 1) {
      string_arena_.reset();
    }
    retained_arenas_.clear();
    strings_.clear();
    dict_codes_.clear();
  }
  strings_materialized_ = true;
  dict_entries_.reset();
  dict_id_ = 0;
  dict_gen_ = 0;
  dict_ordered_ = false;
  dict_materialized_ = true;
  if (nested_.capacity() > 0) {
    std::vector<Value>().swap(nested_);
  }

  type_ = type;
  unsigned_ = (type == ValueType::kInt64) && options.is_unsigned;
  heterogeneous_ = false;
  is_constant_ = false;
  const_is_null_ = false;
  collation_ =
      type == ValueType::kVarChar ? options.collation : Collation::kNone;
  observed_collation_ = collation_ != Collation::kNone;
  mixed_collation_ = false;
  decimal_layout_ = options.decimal_layout;
  decimal_scale_ = options.decimal_scale;
  decimal_fallback_ = false;
  decimal_has_value_ = false;
  ++generation_;

  const bool had_arena = string_arena_ != nullptr;
  const StringArena::Watermark arena_mark =
      had_arena ? string_arena_->Mark() : StringArena::Watermark{};
  const size_t null_words = max_rows == 0 ? 0 : ((max_rows - 1) / 64) + 1;

  DirectWrite handle;
  handle.capacity = max_rows;
  handle.null_words = null_words;
  try {
    null_bitmap_.assign(null_words, 0);
    if (uses_ints) {
      integers_.assign(max_rows, 0);
      handle.data = max_rows > 0 ? integers_.data() : nullptr;
    } else if (uses_doubles) {
      doubles_.assign(max_rows, 0.0);
      handle.data = max_rows > 0 ? doubles_.data() : nullptr;
    } else if (uses_dec128) {
      decimals128_.assign(max_rows, Decimal128Bits{});
      handle.data = max_rows > 0 ? decimals128_.data() : nullptr;
    } else if (uses_ts) {
      timestamps_.assign(max_rows, TimestampValue{});
      handle.data = max_rows > 0 ? timestamps_.data() : nullptr;
    } else {
      string_slices_.assign(max_rows, StringSlice{});
      if (max_rows > 0) {
        if (!string_arena_) {
          string_arena_ = std::make_shared<StringArena>();
        }
        handle.data = string_slices_.data();
        handle.string_arena = string_arena_.get();
      }
    }
  } catch (...) {
    null_bitmap_.clear();
    integers_.clear();
    doubles_.clear();
    decimals128_.clear();
    timestamps_.clear();
    string_slices_.clear();
    if (!had_arena) {
      string_arena_.reset();
    }
    throw;
  }
  handle.null_bitmap = null_words > 0 ? null_bitmap_.data() : nullptr;
  direct_write_active_ = true;
  direct_write_had_arena_ = had_arena;
  direct_write_capacity_ = max_rows;
  direct_write_arena_mark_ = arena_mark;
  return handle;
}

void ColumnVector::CommitDirectWrite(size_t actual_rows, bool has_nulls,
                                     ZoneMap* zone_map) {
  CHECK_MSG(direct_write_active_,
            "ColumnVector::CommitDirectWrite without active direct write");
  CHECK_MSG(actual_rows <= direct_write_capacity_,
            "ColumnVector::CommitDirectWrite exceeds reserved capacity");

  const bool uses_strings =
      type_ == ValueType::kVarChar || type_ == ValueType::kBytes;
  if (type_ == ValueType::kInt64 || type_ == ValueType::kDate ||
      type_ == ValueType::kTime ||
      (type_ == ValueType::kNumeric &&
       decimal_layout_ == DecimalLayout::kDec64)) {
    integers_.resize(actual_rows);
  } else if (type_ == ValueType::kDouble) {
    doubles_.resize(actual_rows);
  } else if (type_ == ValueType::kNumeric) {
    decimals128_.resize(actual_rows);
  } else if (type_ == ValueType::kTimestamp || type_ == ValueType::kDatetime) {
    timestamps_.resize(actual_rows);
  } else {
    string_slices_.resize(actual_rows);
  }

  size_t null_count = 0;
  if (actual_rows == 0 || !has_nulls) {
#ifndef NDEBUG
    if (actual_rows > 0) {
      const size_t words = ((actual_rows - 1) / 64) + 1;
      const size_t rem = actual_rows & 63U;
      for (size_t wi = 0; wi < words; ++wi) {
        uint64_t w = null_bitmap_[wi];
        if (wi + 1 == words && rem != 0) {
          w &= (uint64_t{1} << rem) - 1ULL;
        }
        assert(w == 0 &&
               "CommitDirectWrite(has_nulls=false) saw a set null bit");
      }
    }
#endif
    null_bitmap_.clear();
  } else {
    const size_t words = ((actual_rows - 1) / 64) + 1;
    null_bitmap_.resize(words);
    const size_t rem = actual_rows & 63U;
    if (rem != 0) {
      null_bitmap_.back() &= (uint64_t{1} << rem) - 1ULL;
    }
    for (const uint64_t w : null_bitmap_) {
      null_count += static_cast<size_t>(std::popcount(w));
    }
    if (null_count == 0) {
      null_bitmap_.clear();
    }
  }

  if (uses_strings) {
    if (actual_rows == 0 || null_count == actual_rows) {
      if (actual_rows > 0) {
        std::fill(string_slices_.begin(), string_slices_.end(), StringSlice{});
      }
      RewindDirectWriteArena();
      strings_materialized_ = (actual_rows == 0);
    } else {
      // MaterializeStdStrings and EstimateChunkMemoryBytes inspect every slice
      // without checking IsNull(), so clear any stale/unwritten NULL lane.
      for (size_t wi = 0; wi < null_bitmap_.size(); ++wi) {
        uint64_t w = null_bitmap_[wi];
        while (w != 0) {
          const size_t bit = static_cast<size_t>(std::countr_zero(w));
          string_slices_[(wi << 6) + bit] = StringSlice{};
          w &= w - 1;
        }
      }
      strings_materialized_ = false;
      if (type_ == ValueType::kVarChar && !observed_collation_) {
        observed_collation_ = true;
        collation_ = Collation::kNone;
      }
    }
  } else if (type_ == ValueType::kNumeric) {
    decimal_has_value_ = null_count < actual_rows;
  }

#ifndef NDEBUG
  const auto is_null_at = [&](size_t i) noexcept {
    return !null_bitmap_.empty() &&
           ((null_bitmap_[i >> 6] >> (i & 63U)) & 1U) != 0U;
  };
  if (uses_strings) {
    for (size_t i = 0; i < actual_rows; ++i) {
      if (!is_null_at(i)) {
        assert(string_slices_[i].IsZeroPadded() &&
               "CommitDirectWrite StringSlice must be zero-padded");
        assert((string_slices_[i].IsInlined() ||
                string_slices_[i].tail.ptr != nullptr) &&
               "CommitDirectWrite out-of-line StringSlice has null ptr");
        assert((string_slices_[i].IsInlined() ||
                std::memcmp(string_slices_[i].prefix,
                            string_slices_[i].tail.ptr, 4) == 0) &&
               "CommitDirectWrite out-of-line StringSlice prefix mismatch");
      }
    }
  } else if (type_ == ValueType::kTime) {
    for (size_t i = 0; i < actual_rows; ++i) {
      assert(is_null_at(i) || IsValidTimeNanos(integers_[i]));
    }
  } else if (type_ == ValueType::kTimestamp || type_ == ValueType::kDatetime) {
    for (size_t i = 0; i < actual_rows; ++i) {
      assert(is_null_at(i) || timestamps_[i].IsValid());
    }
  } else if (type_ == ValueType::kNumeric) {
    for (size_t i = 0; i < actual_rows; ++i) {
      if (!is_null_at(i)) {
        if (decimal_layout_ == DecimalLayout::kDec64) {
          assert(IsValidDecimal64Unscaled(integers_[i]));
        } else {
          assert(IsValidDecimal128Bits(decimals128_[i]));
        }
      }
    }
  }
#endif

  size_ = actual_rows;
  direct_write_active_ = false;
  direct_write_had_arena_ = false;
  direct_write_capacity_ = 0;
  direct_write_arena_mark_ = {};
  ++generation_;

  if (zone_map != nullptr) {
    zone_map->Reset();
    if (actual_rows > 0) {
      UpdateZoneMapRange(*this, 0, actual_rows, zone_map);
    }
  }
}

void ColumnVector::AbortDirectWrite() noexcept {
  if (!direct_write_active_) {
    return;
  }
  size_ = 0;
  null_bitmap_.clear();
  integers_.clear();
  doubles_.clear();
  decimals128_.clear();
  timestamps_.clear();
  string_slices_.clear();
  strings_.clear();
  strings_materialized_ = true;
  decimal_has_value_ = false;
  observed_collation_ = collation_ != Collation::kNone;
  RewindDirectWriteArena();
  direct_write_active_ = false;
  direct_write_had_arena_ = false;
  direct_write_capacity_ = 0;
  direct_write_arena_mark_ = {};
  ++generation_;
}

void ColumnVector::Reset() {
  if (direct_write_active_) {
    // Rewind before Reset() so oversized slabs added by an aborted write are
    // dropped even when total slab count is <= 4.
    RewindDirectWriteArena();
    direct_write_active_ = false;
    direct_write_had_arena_ = false;
    direct_write_capacity_ = 0;
    direct_write_arena_mark_ = {};
  }
  ++generation_;
  size_ = 0;
  is_constant_ = false;
  const_is_null_ = false;
  unsigned_ = false;
  heterogeneous_ = false;
  collation_ = Collation::kNone;
  observed_collation_ = false;
  mixed_collation_ = false;
  decimal_layout_ = DecimalLayout::kNone;
  decimal_scale_ = kUnspecifiedDecimalScale;
  decimal_fallback_ = false;
  decimal_has_value_ = false;
  null_bitmap_.clear();
  integers_.clear();
  doubles_.clear();
  decimals128_.clear();
  timestamps_.clear();
  string_slices_.clear();
  if (string_arena_) {
    if (string_arena_.use_count() == 1) {
      string_arena_->Reset();
    } else {
      string_arena_.reset();
    }
  }
  retained_arenas_.clear();
  strings_.clear();
  strings_materialized_ = true;
  dict_codes_.clear();
  dict_entries_.reset();
  dict_id_ = 0;
  dict_gen_ = 0;
  dict_ordered_ = false;
  dict_materialized_ = true;
  nested_.clear();
}

void ColumnVector::Reserve(size_t capacity) {
  assert(!direct_write_active_ &&
         "ColumnVector::Reserve during active direct write");
  null_bitmap_.reserve((capacity + 63) / 64);
  VisitColStorage(type_, heterogeneous_, decimal_layout_, decimal_fallback_,
                  integers_, doubles_, decimals128_, timestamps_,
                  string_slices_, nested_,
                  [capacity](auto& vec) { vec.reserve(capacity); });
}

void ColumnVector::ReserveAdditional(size_t extra) {
  assert(!direct_write_active_ &&
         "ColumnVector::ReserveAdditional during active direct write");
  if (extra == 0) {
    return;
  }
  const size_t total = (extra > std::numeric_limits<size_t>::max() - size_)
                           ? std::numeric_limits<size_t>::max()
                           : size_ + extra;
  const size_t need_words = (total > std::numeric_limits<size_t>::max() - 63)
                                ? (std::numeric_limits<size_t>::max() / 64)
                                : (total + 63) / 64;
  if (need_words > null_bitmap_.size()) {
    ReserveGeometric(null_bitmap_, need_words - null_bitmap_.size());
  }
  VisitColStorage(type_, heterogeneous_, decimal_layout_, decimal_fallback_,
                  integers_, doubles_, decimals128_, timestamps_,
                  string_slices_, nested_,
                  [extra](auto& vec) { ReserveGeometric(vec, extra); });
}

void ColumnVector::EnsureNullBit(size_t index, bool is_null) {
  const size_t word = index / 64;
  if (null_bitmap_.size() <= word) {
    null_bitmap_.resize(word + 1, 0);
  }
  const uint64_t mask = uint64_t{1} << (index % 64);
  if (is_null) {
    null_bitmap_[word] |= mask;
  } else {
    null_bitmap_[word] &= ~mask;
  }
}

bool ColumnVector::IsNull(size_t index) const {
  assert(index < size_ && "ColumnVector::IsNull out of range");
  if (is_constant_) {
    return const_is_null_;
  }
  if (index / 64 >= null_bitmap_.size()) {
    return false;
  }
  return (null_bitmap_[index / 64] & (uint64_t{1} << (index % 64))) != 0;
}

void ColumnVector::AppendDefault() {
  if (!heterogeneous_ &&
      (type_ == ValueType::kVarChar || type_ == ValueType::kBytes)) {
    PushRecycledEmptyString();
    return;
  }
  VisitColStorage(type_, heterogeneous_, decimal_layout_, decimal_fallback_,
                  integers_, doubles_, decimals128_, timestamps_,
                  string_slices_, nested_,
                  [](auto& vec) { vec.emplace_back(); });
}

void ColumnVector::MaterializeInferredStorage() {
  if (!heterogeneous_ &&
      (type_ == ValueType::kVarChar || type_ == ValueType::kBytes)) {
    strings_materialized_ = false;
  }
  VisitColStorage(type_, heterogeneous_, decimal_layout_, decimal_fallback_,
                  integers_, doubles_, decimals128_, timestamps_,
                  string_slices_, nested_,
                  [this](auto& vec) { vec.resize(size_); });
}

Value ColumnVector::ValueAt(size_t index) const {
  assert(index < size_ && "ColumnVector::ValueAt out of range");
  if (IsNull(index)) {
    return {};
  }
  const size_t idx = is_constant_ ? 0 : index;
  if (heterogeneous_) {
    return nested_[idx];
  }
  switch (type_) {
    case ValueType::kInt64:
      return unsigned_ ? Value(integers_[idx]).WithUnsigned()
                       : Value(integers_[idx]);
    case ValueType::kDate:
      return Value::DateFromDays(integers_[idx]);
    case ValueType::kTime:
      return Value::TimeFromNanos(integers_[idx]);
    case ValueType::kTimestamp:
      return Value::Timestamp(timestamps_[idx]);
    case ValueType::kDatetime:
      return Value::Datetime(timestamps_[idx]);
    case ValueType::kDouble:
      return Value(doubles_[idx]);
    case ValueType::kVarChar: {
      const std::string_view sv = StringViewAt(idx);
      Value v{std::string(sv.data(), sv.size())};
      if (!mixed_collation_ && collation_ != Collation::kNone) {
        return v.WithCollation(static_cast<uint8_t>(collation_));
      }
      return v;
    }
    case ValueType::kBytes: {
      const std::string_view sv = StringViewAt(idx);
      return Value::Bytes(std::string(sv.data(), sv.size()));
    }
    case ValueType::kArray:
    case ValueType::kStruct:
    case ValueType::kInterval:
      return nested_[idx];
    case ValueType::kNumeric:
      return Value::Numeric(NumericAt(index));
    case ValueType::kNull:
      return {};
  }
  return {};
}

DataChunk::DataChunk(const Schema& schema, size_t capacity) {
  Initialize(schema, capacity);
}

DataChunk::DataChunk(const std::vector<ValueType>& types, size_t capacity) {
  Initialize(types, capacity);
}

template <typename TypeFn, typename UnsignedFn, typename NameFn>
void DataChunk::InitializeImpl(size_t n, TypeFn&& type_at,
                               UnsignedFn&& unsigned_at, NameFn&& name_at,
                               size_t capacity, bool schema_fixed,
                               bool rebind_on_first) {
  bool can_reuse = columns_.size() == n;
  for (size_t i = 0; can_reuse && i < n; ++i) {
    if (columns_[i].Type() != type_at(i)) {
      can_reuse = false;
    }
  }
  if (can_reuse) {
    zone_maps_.resize(n);
    column_names_.resize(n);
    for (size_t i = 0; i < n; ++i) {
      columns_[i].Reset();
      if (capacity > 0) {
        columns_[i].Reserve(capacity);
      }
      zone_maps_[i].Reset();
    }
  } else {
    std::vector<ColumnVector> pool;
    pool.reserve(columns_.size() + spare_columns_.size());
    for (ColumnVector& c : columns_) {
      pool.push_back(std::move(c));
    }
    for (ColumnVector& c : spare_columns_) {
      pool.push_back(std::move(c));
    }
    columns_.clear();
    spare_columns_.clear();
    column_names_.assign(n, {});
    columns_.reserve(n);
    for (size_t i = 0; i < n; ++i) {
      const ValueType want = type_at(i);
      bool reused = false;
      for (size_t p = 0; p < pool.size(); ++p) {
        if (pool[p].Type() == want) {
          ColumnVector cv = std::move(pool[p]);
          pool[p] = std::move(pool.back());
          pool.pop_back();
          cv.Reset();
          if (capacity > 0) {
            cv.Reserve(capacity);
          }
          columns_.push_back(std::move(cv));
          reused = true;
          break;
        }
      }
      if (!reused) {
        columns_.emplace_back(want, capacity);
      }
    }
    for (ColumnVector& c : pool) {
      if (spare_columns_.size() < 16) {
        c.Reset();
        spare_columns_.push_back(std::move(c));
      }
    }
    zone_maps_.assign(n, {});
  }
  for (size_t i = 0; i < n; ++i) {
    columns_[i].SetUnsigned(unsigned_at(i));
    columns_[i].SetAllowHeterogeneous(type_at(i) == ValueType::kNull);
    name_at(i, column_names_[i]);
  }
  positions_.clear();
  if (positions_.capacity() < capacity) {
    positions_.reserve(capacity);
  }
  selection_.clear();
  has_selection_ = false;
  size_ = 0;
  schema_fixed_ = schema_fixed;
  rebind_on_first_row_ = rebind_on_first;
}

void DataChunk::Initialize(const Schema& schema, size_t capacity) {
  InitializeImpl(
      schema.ColumnCount(),
      [&](size_t i) { return schema.GetColumn(i).Type(); },
      [&](size_t i) { return schema.GetColumn(i).IsUnsigned(); },
      [&](size_t i, std::string& dst) {
        if (dst != schema.GetColumn(i).Name().name) {
          dst = schema.GetColumn(i).Name().name;
        }
      },
      capacity, /*schema_fixed=*/true, /*rebind_on_first=*/false);
  for (size_t i = 0; i < schema.ColumnCount(); ++i) {
    uint8_t scale = kUnspecifiedDecimalScale;
    const DecimalLayout dl = DeclaredDecimalLayout(schema.GetColumn(i), &scale);
    if (dl != DecimalLayout::kNone) {
      columns_[i].SetDecimalHint(dl, scale);
      if (capacity > 0) {
        columns_[i].Reserve(capacity);
      }
    }
  }
}

void DataChunk::Initialize(const std::vector<ValueType>& types,
                           size_t capacity) {
  InitializeImpl(
      types.size(), [&](size_t i) { return types[i]; },
      [](size_t) { return false; },
      [](size_t, std::string& dst) {
        if (!dst.empty()) {
          dst.clear();
        }
      },
      capacity, /*schema_fixed=*/!types.empty(),
      /*rebind_on_first=*/types.empty());
}

void DataChunk::Reset() {
  for (ColumnVector& column : columns_) {
    column.Reset();
  }
  for (ZoneMap& zone_map : zone_maps_) {
    zone_map.Reset();
  }
  positions_.clear();
  selection_.clear();
  has_selection_ = false;
  size_ = 0;
  schema_fixed_ = false;
  rebind_on_first_row_ = true;
}

void DataChunk::Reset(const Schema& schema, size_t capacity) {
  Initialize(schema, capacity);
}

bool DataChunk::HasLayout(const Schema& schema) const {
  if (ColumnCount() != schema.ColumnCount()) {
    return false;
  }
  for (size_t i = 0; i < ColumnCount(); ++i) {
    if (columns_[i].IsHeterogeneous()) {
      return false;
    }
    const ValueType have = columns_[i].Type();
    if (have != ValueType::kNull && have != schema.GetColumn(i).Type()) {
      return false;
    }
  }
  return true;
}

bool DataChunk::HasNamedLayout(const Schema& schema) const {
  if (!HasLayout(schema) || column_names_.size() != schema.ColumnCount()) {
    return false;
  }
  const bool any_named =
      std::any_of(column_names_.begin(), column_names_.end(),
                  [](const std::string& name) { return !name.empty(); });
  if (!any_named) {
    return true;
  }
  for (size_t i = 0; i < schema.ColumnCount(); ++i) {
    if (!EqualIgnoreCase(column_names_[i], schema.GetColumn(i).Name().name)) {
      return false;
    }
  }
  return true;
}

void DataChunk::Reserve(size_t capacity) {
  for (ColumnVector& column : columns_) {
    column.Reserve(capacity);
  }
  positions_.reserve(capacity);
}

void DataChunk::SetSelection(std::span<const uint32_t> physical_indices) {
  for (uint32_t idx : physical_indices) {
    CHECK_MSG(idx < size_, "DataChunk::SetSelection out of range");
  }
  selection_.assign(physical_indices.begin(), physical_indices.end());
  has_selection_ = true;
}

void DataChunk::SliceInPlace(size_t offset, size_t count) {
  const size_t cur = Size();
  CHECK_MSG(offset <= cur, "DataChunk::SliceInPlace out of range");
  CHECK_MSG(count <= cur - offset, "DataChunk::SliceInPlace out of range");
  if (offset == 0 && count == cur) {
    return;
  }
  if (count == 0) {
    selection_.clear();
    has_selection_ = true;
    return;
  }
  if (!has_selection_) {
    selection_.resize(count);
    for (size_t i = 0; i < count; ++i) {
      selection_[i] = static_cast<uint32_t>(offset + i);
    }
    has_selection_ = true;
    return;
  }
  if (offset > 0) {
    std::memmove(selection_.data(), selection_.data() + offset,
                 count * sizeof(uint32_t));
  }
  selection_.resize(count);
}

void DataChunk::MaterializeSelection(DataChunk* scratch) {
  if (!has_selection_) {
    return;
  }
  const size_t sel_count = selection_.size();
  const auto clear_sel = [&]() {
    has_selection_ = false;
    selection_.clear();
  };
  if (sel_count == size_) {
    bool is_identity = true;
    for (size_t i = 0; i < sel_count && is_identity; ++i) {
      is_identity = (selection_[i] == i);
    }
    if (is_identity) {
      clear_sel();
      return;
    }
  }
  if (columns_.empty()) {
    if (!positions_.empty()) {
      std::vector<RowPosition> remapped;
      remapped.reserve(sel_count);
      for (uint32_t idx : selection_) {
        remapped.push_back(PositionAtPhysical(idx));
      }
      positions_.swap(remapped);
      if (sel_count) {
        OocQueryScope::RecordCopy(positions_.size() * sizeof(RowPosition),
                                  true);
        OocQueryScope::RecordCompaction(
            sel_count, positions_.size() * sizeof(RowPosition));
      }
    }
    size_ = sel_count;
    clear_sel();
    return;
  }
  if (sel_count == 0) {
    for (size_t c = 0; c < columns_.size(); ++c) {
      const bool was_u = columns_[c].IsUnsigned();
      columns_[c].Reset();
      if (was_u) {
        columns_[c].SetUnsigned(true);
      }
      zone_maps_[c].Reset();
    }
    positions_.clear();
    size_ = 0;
    clear_sel();
    return;
  }
  DataChunk local_scratch;
  DataChunk* dst =
      (scratch != nullptr && scratch != this) ? scratch : &local_scratch;
  const size_t n_cols = columns_.size();
  bool can_reuse = (dst->columns_.size() == n_cols);
  for (size_t c = 0; can_reuse && c < n_cols; ++c) {
    can_reuse = !columns_[c].IsHeterogeneous() &&
                !dst->columns_[c].IsHeterogeneous() &&
                dst->columns_[c].Type() == columns_[c].Type();
  }
  if (!can_reuse) {
    dst->columns_.clear();
    dst->columns_.reserve(n_cols);
    for (size_t c = 0; c < n_cols; ++c) {
      dst->columns_.emplace_back(
          columns_[c].IsHeterogeneous() ? ValueType::kNull : columns_[c].Type(),
          sel_count);
    }
    dst->zone_maps_.assign(n_cols, {});
  } else {
    dst->zone_maps_.resize(n_cols);
  }
  for (size_t c = 0; c < n_cols; ++c) {
    if (can_reuse) {
      dst->columns_[c].Reset();
      dst->zone_maps_[c].Reset();
    }
    dst->columns_[c].SetUnsigned(columns_[c].IsUnsigned());
    dst->columns_[c].SetAllowHeterogeneous(columns_[c].AllowHeterogeneous() ||
                                           columns_[c].IsHeterogeneous());
  }
  dst->column_names_ = column_names_;
  dst->positions_.clear();
  dst->selection_.clear();
  dst->has_selection_ = false;
  dst->size_ = 0;
  dst->schema_fixed_ = schema_fixed_;
  dst->rebind_on_first_row_ = false;

  dst->AppendGatherPhysical(*this, selection_.data(), sel_count);
  if (OocQueryScope::CurrentScope()) {
    size_t bytes = dst->positions_.size() * sizeof(RowPosition);
    for (const auto& col : dst->columns_) bytes += col.BufferBytes();
    OocQueryScope::RecordCompaction(sel_count, bytes);
  }
  dst->schema_fixed_ = schema_fixed_;
  dst->rebind_on_first_row_ = rebind_on_first_row_;
  std::swap(*this, *dst);
  if (scratch != nullptr && scratch != this) {
    dst->Reset();
  }
}

void DataChunk::CommitBatchAppend(size_t appended_rows) {
  for (const ColumnVector& col : columns_) {
    CHECK_MSG(!col.HasActiveDirectWrite(),
              "DataChunk::CommitBatchAppend with uncommitted direct write");
  }
  if (has_selection_) {
    MaterializeSelection();
  }
  if (appended_rows == 0) {
    return;
  }
  if (columns_.empty()) {
    size_ += appended_rows;
    return;
  }
  size_t min_col_size = columns_.front().Size();
  for (size_t i = 1; i < columns_.size(); ++i) {
    min_col_size = std::min(min_col_size, columns_[i].Size());
  }
  if (min_col_size <= size_) {
    return;
  }
  const size_t target = std::min(size_ + appended_rows, min_col_size);
  if (positions_.size() < target) {
    positions_.resize(target);
  }
  size_ = target;
}

template <typename TypeFn, typename UnsignedFn>
void DataChunk::RebindEmptyLayout(size_t n, TypeFn&& type_at,
                                  UnsignedFn&& is_unsigned_at) {
  bool same_types = columns_.size() == n;
  for (size_t i = 0; same_types && i < n; ++i) {
    if (columns_[i].Type() != type_at(i)) {
      same_types = false;
    }
  }
  if (!same_types) {
    std::vector<ValueType> types(n);
    for (size_t i = 0; i < n; ++i) {
      types[i] = type_at(i);
    }
    Initialize(types);
  } else {
    zone_maps_.resize(n);
    column_names_.resize(n);
    for (size_t i = 0; i < n; ++i) {
      columns_[i].Reset();
      zone_maps_[i].Reset();
      column_names_[i].clear();
    }
    positions_.clear();
  }
  for (size_t i = 0; i < n; ++i) {
    columns_[i].SetAllowHeterogeneous(true);
    if (is_unsigned_at(i)) {
      columns_[i].SetUnsigned(true);
    }
  }
  schema_fixed_ = false;
  rebind_on_first_row_ = false;
}

template <typename TypeFn, typename UnsignedFn>
void DataChunk::EnsureColumnsLayout(size_t n, TypeFn&& type_at,
                                    UnsignedFn&& is_unsigned_at,
                                    const char* mismatch_msg) {
  if (size_ == 0 && (columns_.empty() || rebind_on_first_row_)) {
    RebindEmptyLayout(n, std::forward<TypeFn>(type_at),
                      std::forward<UnsignedFn>(is_unsigned_at));
  }
  CHECK_MSG(ColumnCount() == n, mismatch_msg);
}

void DataChunk::AppendPositionsSlice(const DataChunk& source, size_t start,
                                     size_t count) {
  if (start + count <= source.positions_.size()) {
    positions_.insert(
        positions_.end(),
        source.positions_.begin() + static_cast<ptrdiff_t>(start),
        source.positions_.begin() + static_cast<ptrdiff_t>(start + count));
    return;
  }
  ReserveGeometric(positions_, count);
  for (size_t i = 0; i < count; ++i) {
    positions_.push_back(source.PositionAtPhysical(start + i));
  }
}

void DataChunk::AppendPositionsGather(const DataChunk& source,
                                      const uint32_t* selection, size_t count) {
  ReserveGeometric(positions_, count);
  for (size_t i = 0; i < count; ++i) {
    const uint32_t idx = selection[i];
    positions_.push_back(idx == kNullRowIndex ? RowPosition{}
                                              : source.PositionAtPhysical(idx));
  }
}

void DataChunk::EnsureLayout(const Row& row) {
  EnsureColumnsLayout(
      row.values_.size(),
      [&](size_t i) {
        return row.values_[i].IsNull() ? ValueType::kNull : row.values_[i].type;
      },
      [&](size_t i) { return row.values_[i].IsUnsigned(); },
      "data chunk row width mismatch");
}

template <typename RowRef>
void DataChunk::AppendRowImpl(RowRef&& row, RowPosition position) {
  if (has_selection_) {
    MaterializeSelection();
  }
  EnsureLayout(row);
  for (size_t i = 0; i < columns_.size(); ++i) {
    if constexpr (std::is_rvalue_reference_v<RowRef&&>) {
      Value value = std::move(row[i]);
      columns_[i].Append(value);
      zone_maps_[i].Add(value);
    } else {
      columns_[i].Append(row[i]);
      zone_maps_[i].Add(row[i]);
    }
  }
  positions_.push_back(position);
  ++size_;
}

void DataChunk::Append(const Row& row, RowPosition position) {
  AppendRowImpl(row, position);
}

void DataChunk::Append(Row&& row, RowPosition position) {
  AppendRowImpl(std::move(row), position);
}

void DataChunk::AppendFrom(const DataChunk& source, size_t row_index) {
  if (has_selection_) {
    MaterializeSelection();
  }
  CHECK_MSG(row_index < source.Size(), "data chunk append row out of range");
  const size_t src_phys = source.MapRowIndex(row_index);
  EnsureColumnsLayout(
      source.ColumnCount(), [&](size_t i) { return source.ColumnAt(i).Type(); },
      [&](size_t i) { return source.ColumnAt(i).IsUnsigned(); },
      "data chunk width mismatch");
  for (size_t i = 0; i < columns_.size(); ++i) {
    const ColumnVector& column = source.ColumnAt(i);
    columns_[i].AppendFrom(column, src_phys);
    UpdateZoneMapFrom(column, src_phys, &zone_maps_[i]);
  }
  positions_.push_back(source.PositionAtPhysical(src_phys));
  ++size_;
}

void DataChunk::AppendRowFromColumns(
    const std::vector<const ColumnVector*>& sources, size_t row_index,
    RowPosition position) {
  if (has_selection_) {
    MaterializeSelection();
  }
  for (const ColumnVector* source : sources) {
    CHECK_MSG(row_index < source->Size(), "data chunk append row out of range");
  }
  EnsureColumnsLayout(
      sources.size(), [&](size_t i) { return sources[i]->Type(); },
      [&](size_t i) { return sources[i]->IsUnsigned(); },
      "data chunk row width mismatch");
  for (size_t i = 0; i < columns_.size(); ++i) {
    const ColumnVector* source = sources[i];
    columns_[i].AppendFrom(*source, row_index);
    UpdateZoneMapFrom(*source, row_index, &zone_maps_[i]);
  }
  positions_.push_back(position);
  ++size_;
}

void DataChunk::AppendGather(const DataChunk& source, const uint32_t* selection,
                             size_t count) {
  if (has_selection_) {
    MaterializeSelection();
  }
  WithPhysicalSelection(source, selection, count, [&](const uint32_t* phys) {
    AppendGatherPhysical(source, phys, count);
  });
}

size_t DataChunk::PayloadBytes() const noexcept {
  size_t bytes = positions_.size() * sizeof(RowPosition);
  for (const auto& col : columns_) bytes += col.BufferBytes();
  return bytes;
}

void DataChunk::RecordGrowth(size_t before, bool materialized) const noexcept {
  if (!OocQueryScope::CurrentScope()) return;
  const size_t after = PayloadBytes();
  if (after > before) OocQueryScope::RecordCopy(after - before, materialized);
}

template <typename ColIdxFn>
void DataChunk::AppendGatherColsPhysical(const DataChunk& source,
                                         const uint32_t* selection,
                                         size_t count, size_t dst_cols,
                                         ColIdxFn&& src_col_at) {
  if (count == 0) {
    return;
  }
  const auto before = OocQueryScope::CurrentScope() ? PayloadBytes() : 0;
  bool single_contiguous =
      (selection[count - 1] >= selection[0]) &&
      (static_cast<size_t>(selection[count - 1] - selection[0]) == count - 1);
  for (size_t i = 1; single_contiguous && i < count; ++i) {
    single_contiguous = (selection[i] == selection[i - 1] + 1);
  }
  if (single_contiguous) {
    const size_t start = selection[0];
    const bool full_chunk = (start == 0 && count == source.PhysicalSize());
    for (size_t dst_c = 0; dst_c < dst_cols; ++dst_c) {
      const size_t src_c = src_col_at(dst_c);
      const ColumnVector& column = source.ColumnAt(src_c);
      columns_[dst_c].AppendSlice(column, start, count);
      if (full_chunk && source.ZoneMapAt(src_c).Initialized()) {
        zone_maps_[dst_c].Merge(source.ZoneMapAt(src_c));
      } else {
        UpdateZoneMapRange(column, start, count, &zone_maps_[dst_c]);
      }
    }
    AppendPositionsSlice(source, start, count);
    RecordGrowth(before, true);
    size_ += count;
    return;
  }
  std::vector<std::pair<uint32_t, uint32_t>> runs;
  if (count >= 8) {
    runs.reserve(count / 4);
    for (size_t i = 0; i < count;) {
      const uint32_t start = selection[i];
      uint32_t len = 1;
      while (i + len < count && selection[i + len] == start + len) {
        ++len;
      }
      runs.emplace_back(start, len);
      i += len;
    }
  }
  if (!runs.empty() && runs.size() * 4 <= count) {
    for (size_t dst_c = 0; dst_c < dst_cols; ++dst_c) {
      const ColumnVector& column = source.ColumnAt(src_col_at(dst_c));
      if (column.IsConstant()) {
        columns_[dst_c].AppendGatherFrom(column, selection, count);
        UpdateZoneMapGather(column, selection, count, &zone_maps_[dst_c]);
        continue;
      }
      columns_[dst_c].ReserveAdditional(count);
      for (const auto [start, len] : runs) {
        columns_[dst_c].AppendSlice(column, start, len);
        UpdateZoneMapRange(column, start, len, &zone_maps_[dst_c]);
      }
    }
  } else {
    for (size_t dst_c = 0; dst_c < dst_cols; ++dst_c) {
      const ColumnVector& column = source.ColumnAt(src_col_at(dst_c));
      columns_[dst_c].AppendGatherFrom(column, selection, count);
      UpdateZoneMapGather(column, selection, count, &zone_maps_[dst_c]);
    }
  }
  AppendPositionsGather(source, selection, count);
  RecordGrowth(before, true);
  size_ += count;
}

void DataChunk::AppendGatherPhysical(const DataChunk& source,
                                     const uint32_t* selection, size_t count) {
  for (size_t i = 0; i < count; ++i) {
    CHECK_MSG(selection[i] < source.PhysicalSize(),
              "data chunk append row out of range");
  }
  const size_t dst_cols = source.ColumnCount();
  EnsureColumnsLayout(
      dst_cols, [&](size_t i) { return source.ColumnAt(i).Type(); },
      [&](size_t i) { return source.ColumnAt(i).IsUnsigned(); },
      "data chunk width mismatch");
  AppendGatherColsPhysical(source, selection, count, dst_cols,
                           [](size_t i) { return i; });
}

void DataChunk::AppendJoinedGather(const DataChunk& left,
                                   const DataChunk& right, JoinMatches matches,
                                   bool position_from_left,
                                   bool update_zone_maps,
                                   std::span<const size_t> output_columns) {
  const size_t count = matches.left.size();
  CHECK_MSG(count == matches.right.size(), "unpaired join matches");
  if (has_selection_) {
    MaterializeSelection();
  }
  if (count == 0) {
    return;
  }
  const size_t ln = left.ColumnCount();
  const size_t rn = right.ColumnCount();
  const size_t total_cols =
      output_columns.empty() ? ln + rn : output_columns.size();
  auto source_slot = [&](size_t i) {
    return output_columns.empty() ? i : output_columns[i];
  };
  const bool rebound =
      (size_ == 0 && (columns_.empty() || rebind_on_first_row_));
  auto col_at = [&](size_t i) -> const ColumnVector& {
    const size_t src = source_slot(i);
    CHECK_MSG(src < ln + rn, "joined gather slot out of range");
    return src < ln ? left.ColumnAt(src) : right.ColumnAt(src - ln);
  };
  EnsureColumnsLayout(
      total_cols, [&](size_t i) { return col_at(i).Type(); },
      [&](size_t i) { return col_at(i).IsUnsigned(); },
      "joined data chunk width mismatch");
  if (rebound) {
    Reserve(std::max(count, kDefaultVectorSize));
  }
  auto should_update_zm = [&](const ColumnVector& col) noexcept {
    if (!update_zone_maps) {
      return false;
    }
    const ValueType t = col.Type();
    return t == ValueType::kInt64 || t == ValueType::kDate;
  };
  const auto before = OocQueryScope::CurrentScope() ? PayloadBytes() : 0;
  WithPhysicalSelection(
      left, matches.left.data(), count, [&](const uint32_t* left_sel) {
        WithPhysicalSelection(
            right, matches.right.data(), count, [&](const uint32_t* right_sel) {
              for (size_t i = 0; i < total_cols; ++i) {
                const ColumnVector& col = col_at(i);
                const auto* selection =
                    source_slot(i) < ln ? left_sel : right_sel;
                columns_[i].AppendGatherFrom(col, selection, count);
                if (should_update_zm(col))
                  UpdateZoneMapGather(col, selection, count, &zone_maps_[i]);
              }
              AppendPositionsGather(position_from_left ? left : right,
                                    position_from_left ? left_sel : right_sel,
                                    count);
            });
      });
  RecordGrowth(before, true);
  size_ += count;
}

void DataChunk::AppendChunk(const DataChunk& source) {
  AppendSlice(source, 0, source.Size());
}

void DataChunk::AppendSlice(const DataChunk& source, size_t offset,
                            size_t count) {
  CHECK_MSG(offset <= source.Size() && count <= source.Size() - offset,
            "DataChunk slice outside source");
  if (has_selection_) MaterializeSelection();
  if (count == 0) {
    return;
  }
  if (source.has_selection_) {
    const bool will_rebind =
        (size_ == 0 && (columns_.empty() || rebind_on_first_row_));
    AppendGatherPhysical(source, source.selection_.data() + offset, count);
    if (will_rebind && column_names_ != source.column_names_) {
      column_names_ = source.column_names_;
    }
    return;
  }
  const bool will_rebind =
      (size_ == 0 && (columns_.empty() || rebind_on_first_row_));
  EnsureColumnsLayout(
      source.ColumnCount(), [&](size_t i) { return source.ColumnAt(i).Type(); },
      [&](size_t i) { return source.ColumnAt(i).IsUnsigned(); },
      "data chunk width mismatch");
  if (will_rebind && column_names_ != source.column_names_) {
    column_names_ = source.column_names_;
  }
  const auto before = OocQueryScope::CurrentScope() ? PayloadBytes() : 0;
  for (size_t c = 0; c < columns_.size(); ++c) {
    const ColumnVector& column = source.ColumnAt(c);
    columns_[c].AppendSlice(column, offset, count);
    if (count == source.Size() && source.ZoneMapAt(c).Initialized()) {
      zone_maps_[c].Merge(source.ZoneMapAt(c));
    } else {
      UpdateZoneMapRange(column, offset, count, &zone_maps_[c]);
    }
  }
  AppendPositionsSlice(source, offset, count);
  RecordGrowth(before, false);
  size_ += count;
}

void DataChunk::AppendGatherProjected(const DataChunk& source,
                                      const uint32_t* selection, size_t count,
                                      std::span<const size_t> projected_cols) {
  if (has_selection_) {
    MaterializeSelection();
  }
  WithPhysicalSelection(source, selection, count, [&](const uint32_t* phys) {
    AppendGatherProjectedPhysical(source, phys, count, projected_cols);
  });
}

void DataChunk::AppendGatherProjectedPhysical(
    const DataChunk& source, const uint32_t* selection, size_t count,
    std::span<const size_t> projected_cols) {
  for (size_t i = 0; i < count; ++i) {
    CHECK_MSG(selection[i] < source.PhysicalSize(),
              "data chunk append row out of range");
  }
  for (size_t src_col : projected_cols) {
    CHECK_MSG(src_col < source.ColumnCount(),
              "data chunk projected column out of range");
  }
  const size_t dst_cols = projected_cols.size();
  const auto src_col = [&](size_t i) { return projected_cols[i]; };
  EnsureColumnsLayout(
      dst_cols, [&](size_t i) { return source.ColumnAt(src_col(i)).Type(); },
      [&](size_t i) { return source.ColumnAt(src_col(i)).IsUnsigned(); },
      "data chunk width mismatch");
  AppendGatherColsPhysical(source, selection, count, dst_cols, src_col);
}

void DataChunk::AdoptColumns(std::vector<ColumnVector> cols, size_t row_count,
                             const DataChunk* pos_source,
                             bool populate_zone_maps) {
  for (const ColumnVector& col : cols) {
    CHECK_MSG(!col.HasActiveDirectWrite(),
              "DataChunk::AdoptColumns with uncommitted direct write");
    CHECK_MSG(col.Size() == row_count,
              "DataChunk::AdoptColumns column size mismatch");
  }
  const bool keep_names = schema_fixed_ && !rebind_on_first_row_ &&
                          column_names_.size() == cols.size();
  columns_ = std::move(cols);
  if (!keep_names) {
    column_names_.resize(columns_.size());
    for (std::string& name : column_names_) {
      name.clear();
    }
  }
  zone_maps_.assign(columns_.size(), ZoneMap());
  positions_.clear();
  selection_.clear();
  has_selection_ = false;
  size_ = row_count;
  schema_fixed_ = false;
  rebind_on_first_row_ = false;
  if (populate_zone_maps && row_count > 0) {
    for (size_t c = 0; c < columns_.size(); ++c) {
      UpdateZoneMapRange(columns_[c], 0, row_count, &zone_maps_[c]);
    }
  }
  if (pos_source != nullptr && !pos_source->positions_.empty() &&
      row_count > 0) {
    if (pos_source->HasSelection()) {
      AppendPositionsGather(*pos_source, pos_source->Selection().data(),
                            std::min(row_count, pos_source->Size()));
    } else {
      AppendPositionsSlice(*pos_source, 0,
                           std::min(row_count, pos_source->Size()));
    }
  }
}

void DataChunk::ProjectColumnsInPlace(std::span<const size_t> projected_cols) {
  const size_t src_count = columns_.size();
  const size_t dst_count = projected_cols.size();
  bool is_identity = (dst_count == src_count);
  for (size_t i = 0; i < dst_count; ++i) {
    CHECK_MSG(projected_cols[i] < src_count,
              "data chunk projected column out of range");
    if (projected_cols[i] != i) {
      is_identity = false;
    }
  }
  if (is_identity) {
    column_names_.clear();
    schema_fixed_ = false;
    rebind_on_first_row_ = false;
    return;
  }
  std::vector<ColumnVector> next_cols;
  std::vector<ZoneMap> next_zms;
  next_cols.reserve(dst_count);
  next_zms.reserve(dst_count);
  std::vector<size_t> moved_to(src_count, std::numeric_limits<size_t>::max());
  for (size_t i = 0; i < dst_count; ++i) {
    const size_t src = projected_cols[i];
    if (moved_to[src] == std::numeric_limits<size_t>::max()) {
      moved_to[src] = i;
      next_cols.push_back(std::move(columns_[src]));
      next_zms.push_back(src < zone_maps_.size() ? std::move(zone_maps_[src])
                                                 : ZoneMap{});
    } else {
      const size_t first = moved_to[src];
      next_cols.push_back(next_cols[first]);
      next_zms.push_back(next_zms[first]);
    }
  }
  for (size_t s = 0; s < src_count; ++s) {
    if (moved_to[s] == std::numeric_limits<size_t>::max() &&
        spare_columns_.size() < 16) {
      columns_[s].Reset();
      spare_columns_.push_back(std::move(columns_[s]));
    }
  }
  columns_.swap(next_cols);
  zone_maps_.swap(next_zms);
  column_names_.clear();
  schema_fixed_ = false;
  rebind_on_first_row_ = false;
}

Row DataChunk::RowAt(size_t row_index) const {
  assert(row_index < Size() && "DataChunk::RowAt out of range");
  OocQueryScope::RecordRowConversion(1);
  const size_t phys = MapRowIndex(row_index);
  std::vector<Value> values;
  values.reserve(columns_.size());
  for (const ColumnVector& column : columns_) {
    values.push_back(column.ValueAt(phys));
  }
  return Row(std::move(values));
}

Value ColumnVector::AggregateLogical(bool is_and,
                                     const SelectionVector* sel) const {
  if (size_ == 0 || (sel != nullptr && sel->Empty())) {
    return {};
  }
  bool has_non_null = false;
  const int64_t early_val = is_and ? 0 : 1;
  if (sel == nullptr && type_ == ValueType::kInt64) {
    const int64_t* data = integers_.data();
    const size_t words = (size_ + 63) / 64;
    for (size_t w = 0; w < words; ++w) {
      const size_t base = w * 64, lim = std::min(size_ - base, size_t{64});
      const uint64_t nw = w < null_bitmap_.size() ? null_bitmap_[w] : 0;
      for (size_t i = 0; i < lim; ++i) {
        if ((nw & (1ULL << i)) == 0) {
          has_non_null = true;
          if (is_and ? (data[base + i] == 0) : (data[base + i] != 0)) {
            return Value(early_val);
          }
        }
      }
    }
  } else {
    const size_t count = (sel == nullptr) ? size_ : sel->Size();
    const RowMapping rows = sel ? sel->Rows() : RowMapping{};
    for (size_t i = 0; i < count; ++i) {
      const size_t idx = rows[i];
      if (idx < size_ && !IsNull(idx)) {
        has_non_null = true;
        const bool truthy = ValueAt(idx).Truthy();
        if (is_and ? !truthy : truthy) {
          return Value(early_val);
        }
      }
    }
  }
  if (!has_non_null) {
    return {};
  }
  return Value(is_and ? int64_t{1} : int64_t{0});
}

Value ColumnVector::AggregateLogicalAnd(const SelectionVector* sel) const {
  return AggregateLogical(/*is_and=*/true, sel);
}

Value ColumnVector::AggregateLogicalOr(const SelectionVector* sel) const {
  return AggregateLogical(/*is_and=*/false, sel);
}

Value ColumnVector::AggregateBit(uint8_t kind, uint64_t init,
                                 const SelectionVector* sel) const {
  if (size_ == 0 || (sel != nullptr && sel->Empty())) {
    return {};
  }
  const auto op = static_cast<BitAggKind>(kind);
  if (heterogeneous_) {
    return AggregateBitHeterogeneous(*this, sel, op, init);
  }
  if (type_ == ValueType::kNull) {
    return {};
  }
  if (type_ != ValueType::kInt64) {
    CHECK_MSG(false,
              op == BitAggKind::kAnd
                  ? "BIT_AND requires int64 column"
                  : (op == BitAggKind::kOr ? "BIT_OR requires int64 column"
                                           : "BIT_XOR requires int64 column"));
  }
  const int64_t* data = integers_.data();
  uint64_t acc = init;
  bool has_non_null = false;
  ForEachSelected(size_, sel, [&](size_t idx) {
    if (idx < size_ && !IsNull(idx)) {
      AccumulateBitOp(op, &acc, static_cast<uint64_t>(data[idx]));
      has_non_null = true;
    }
  });
  if (!has_non_null) {
    return {};
  }
  Value res(static_cast<int64_t>(acc));
  return unsigned_ ? res.WithUnsigned() : res;
}

Value ColumnVector::AggregateBitAnd(const SelectionVector* sel) const {
  return AggregateBit(static_cast<uint8_t>(BitAggKind::kAnd), ~uint64_t{0},
                      sel);
}

Value ColumnVector::AggregateBitOr(const SelectionVector* sel) const {
  return AggregateBit(static_cast<uint8_t>(BitAggKind::kOr), 0, sel);
}

Value ColumnVector::AggregateBitXor(const SelectionVector* sel) const {
  return AggregateBit(static_cast<uint8_t>(BitAggKind::kXor), 0, sel);
}

template <typename Fn>
Value DataChunk::AggregateCol(size_t col_idx, const char* op_name,
                              const SelectionVector* sel, Fn&& fn) const {
  CHECK_MSG(col_idx < columns_.size(),
            std::string("DataChunk::") + op_name + " col_idx out of range");
  if (has_selection_) {
    const SelectionVector eff = ComposeSelectionForAgg(selection_, sel);
    return (columns_[col_idx].*fn)(&eff);
  }
  return (columns_[col_idx].*fn)(sel);
}

Value DataChunk::AggregateLogicalAnd(size_t col_idx,
                                     const SelectionVector* sel) const {
  return AggregateCol(col_idx, "AggregateLogicalAnd", sel,
                      &ColumnVector::AggregateLogicalAnd);
}

Value DataChunk::AggregateLogicalOr(size_t col_idx,
                                    const SelectionVector* sel) const {
  return AggregateCol(col_idx, "AggregateLogicalOr", sel,
                      &ColumnVector::AggregateLogicalOr);
}

Value DataChunk::AggregateBitAnd(size_t col_idx,
                                 const SelectionVector* sel) const {
  return AggregateCol(col_idx, "AggregateBitAnd", sel,
                      &ColumnVector::AggregateBitAnd);
}

Value DataChunk::AggregateBitOr(size_t col_idx,
                                const SelectionVector* sel) const {
  return AggregateCol(col_idx, "AggregateBitOr", sel,
                      &ColumnVector::AggregateBitOr);
}

Value DataChunk::AggregateBitXor(size_t col_idx,
                                 const SelectionVector* sel) const {
  return AggregateCol(col_idx, "AggregateBitXor", sel,
                      &ColumnVector::AggregateBitXor);
}

}  // namespace tinylamb
