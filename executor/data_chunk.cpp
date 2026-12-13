/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "executor/data_chunk.hpp"

#include <algorithm>
#include <array>
#include <cassert>
#include <cctype>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <limits>
#include <stdexcept>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "common/log_message.hpp"
#include "executor/selection_vector.hpp"
#include "executor/zone_map.hpp"
#include "page/row_position.hpp"
#include "type/collation.hpp"
#include "type/row.hpp"
#include "type/schema.hpp"
#include "type/value.hpp"
#include "type/value_type.hpp"

namespace tinylamb {

namespace {

enum class BitAggKind : uint8_t { kAnd, kOr, kXor };

template <typename Vec>
void ReserveGeometric(Vec& vec, size_t extra) {
  if (extra == 0) {
    return;
  }
  const size_t cur = vec.size();
  const size_t needed = (extra > std::numeric_limits<size_t>::max() - cur)
                            ? std::numeric_limits<size_t>::max()
                            : cur + extra;
  if (needed <= vec.capacity()) {
    return;
  }
  const size_t doubled = vec.capacity() > std::numeric_limits<size_t>::max() / 2
                             ? std::numeric_limits<size_t>::max()
                             : vec.capacity() * 2;
  vec.reserve(std::max(needed, doubled));
}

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

// Feeds one value of a column into its zone map straight from typed storage,
// skipping Value boxing for the common non-null case.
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
    case ValueType::kInt64:
      if (column.IsUnsigned()) {
        zone_map->Add(Value(column.IntegerData()[index]).WithUnsigned());
      } else {
        zone_map->AddInt(column.IntegerData()[index]);
      }
      break;
    case ValueType::kDate:
      zone_map->AddDate(column.IntegerData()[index]);
      break;
    case ValueType::kDouble:
      zone_map->AddDouble(column.DoubleData()[index]);
      break;
    case ValueType::kVarChar:
      if (column.ColumnCollation() != Collation::kNone) {
        zone_map->Add(column.ValueAt(index));
      } else {
        zone_map->AddString(column.StringData()[index]);
      }
      break;
    case ValueType::kBytes:
    case ValueType::kNumeric:
      zone_map->Add(column.ValueAt(index));
      break;
    case ValueType::kArray:
    case ValueType::kStruct:
      // Arrays and structs are non-NULL values with no scalar envelope; record
      // them so the zone stays eligible (matching ZoneMap::Add on the row
      // path).
      zone_map->AddOpaque();
      break;
    case ValueType::kNull:
      break;
  }
}

void UpdateZoneMapRange(const ColumnVector& column, size_t offset, size_t count,
                        ZoneMap* zone_map) {
  if (count == 0) {
    return;
  }
  if (column.IsHeterogeneous() ||
      (column.Type() == ValueType::kInt64 && column.IsUnsigned()) ||
      (column.Type() == ValueType::kVarChar &&
       column.ColumnCollation() != Collation::kNone) ||
      column.Type() == ValueType::kBytes ||
      column.Type() == ValueType::kArray ||
      column.Type() == ValueType::kStruct ||
      column.Type() == ValueType::kNumeric) {
    for (size_t i = 0; i < count; ++i) {
      UpdateZoneMapFrom(column, offset + i, zone_map);
    }
    return;
  }
  if (column.Type() == ValueType::kNull) {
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
  if (column.Type() == ValueType::kInt64 || column.Type() == ValueType::kDate) {
    const int64_t* data = column.IntegerData().data() + offset;
    size_t null_cnt = 0;
    size_t non_null = 0;
    int64_t mn = 0;
    int64_t mx = 0;
    if (!any_null_word) {
      mn = mx = data[0];
      for (size_t i = 1; i < count; ++i) {
        mn = std::min(mn, data[i]);
        mx = std::max(mx, data[i]);
      }
      non_null = count;
    } else {
      for (size_t i = 0; i < count; ++i) {
        if (column.IsNull(offset + i)) {
          ++null_cnt;
          continue;
        }
        const int64_t v = data[i];
        if (non_null == 0) {
          mn = mx = v;
        } else {
          mn = std::min(mn, v);
          mx = std::max(mx, v);
        }
        ++non_null;
      }
    }
    if (non_null > 0) {
      if (column.Type() == ValueType::kDate) {
        zone_map->AddDateRange(mn, mx, non_null);
      } else {
        zone_map->AddIntRange(mn, mx, non_null);
      }
    }
    if (null_cnt > 0) {
      zone_map->AddNulls(null_cnt);
    }
    return;
  }
  if (column.Type() == ValueType::kDouble) {
    const double* data = column.DoubleData().data() + offset;
    size_t null_cnt = 0;
    size_t non_null = 0;
    double mn = 0.0;
    double mx = 0.0;
    bool has_bounds = false;
    bool saw_nan = false;
    for (size_t i = 0; i < count; ++i) {
      if (any_null_word && column.IsNull(offset + i)) {
        ++null_cnt;
        continue;
      }
      const double v = data[i];
      if (std::isnan(v)) {
        saw_nan = true;
      } else if (!has_bounds) {
        mn = mx = v;
        has_bounds = true;
      } else {
        mn = std::min(mn, v);
        mx = std::max(mx, v);
      }
      ++non_null;
    }
    if (non_null > 0) {
      zone_map->AddDoubleRange(mn, mx, has_bounds, saw_nan, non_null);
    }
    if (null_cnt > 0) {
      zone_map->AddNulls(null_cnt);
    }
    return;
  }
  // kVarChar with binary collation.
  const std::string* data = column.StringData().data() + offset;
  size_t null_cnt = 0;
  size_t non_null = 0;
  std::string_view mn;
  std::string_view mx;
  for (size_t i = 0; i < count; ++i) {
    if (any_null_word && column.IsNull(offset + i)) {
      ++null_cnt;
      continue;
    }
    const std::string_view v = data[i];
    if (non_null == 0) {
      mn = mx = v;
    } else {
      if (v < mn) {
        mn = v;
      }
      if (v > mx) {
        mx = v;
      }
    }
    ++non_null;
  }
  if (non_null > 0) {
    zone_map->AddStringRange(mn, mx, non_null);
  }
  if (null_cnt > 0) {
    zone_map->AddNulls(null_cnt);
  }
}

void UpdateZoneMapGather(const ColumnVector& column, const uint32_t* selection,
                         size_t count, ZoneMap* zone_map) {
  if (count == 0) {
    return;
  }
  if (column.IsHeterogeneous() ||
      (column.Type() == ValueType::kInt64 && column.IsUnsigned()) ||
      (column.Type() == ValueType::kVarChar &&
       column.ColumnCollation() != Collation::kNone) ||
      column.Type() == ValueType::kBytes ||
      column.Type() == ValueType::kArray ||
      column.Type() == ValueType::kStruct ||
      column.Type() == ValueType::kNumeric) {
    for (size_t i = 0; i < count; ++i) {
      UpdateZoneMapFrom(column, selection[i], zone_map);
    }
    return;
  }
  if (column.Type() == ValueType::kNull) {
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
  if (column.Type() == ValueType::kInt64 || column.Type() == ValueType::kDate) {
    const int64_t* data = column.IntegerData().data();
    size_t null_cnt = 0;
    size_t non_null = 0;
    int64_t mn = 0;
    int64_t mx = 0;
    if (!any_null_word) {
      mn = mx = data[selection[0]];
      for (size_t i = 1; i < count; ++i) {
        const int64_t v = data[selection[i]];
        mn = std::min(mn, v);
        mx = std::max(mx, v);
      }
      non_null = count;
    } else {
      for (size_t i = 0; i < count; ++i) {
        const uint32_t row = selection[i];
        if (column.IsNull(row)) {
          ++null_cnt;
          continue;
        }
        const int64_t v = data[row];
        if (non_null == 0) {
          mn = mx = v;
        } else {
          mn = std::min(mn, v);
          mx = std::max(mx, v);
        }
        ++non_null;
      }
    }
    if (non_null > 0) {
      if (column.Type() == ValueType::kDate) {
        zone_map->AddDateRange(mn, mx, non_null);
      } else {
        zone_map->AddIntRange(mn, mx, non_null);
      }
    }
    if (null_cnt > 0) {
      zone_map->AddNulls(null_cnt);
    }
    return;
  }
  if (column.Type() == ValueType::kDouble) {
    const double* data = column.DoubleData().data();
    size_t null_cnt = 0;
    size_t non_null = 0;
    double mn = 0.0;
    double mx = 0.0;
    bool has_bounds = false;
    bool saw_nan = false;
    for (size_t i = 0; i < count; ++i) {
      const uint32_t row = selection[i];
      if (any_null_word && column.IsNull(row)) {
        ++null_cnt;
        continue;
      }
      const double v = data[row];
      if (std::isnan(v)) {
        saw_nan = true;
      } else if (!has_bounds) {
        mn = mx = v;
        has_bounds = true;
      } else {
        mn = std::min(mn, v);
        mx = std::max(mx, v);
      }
      ++non_null;
    }
    if (non_null > 0) {
      zone_map->AddDoubleRange(mn, mx, has_bounds, saw_nan, non_null);
    }
    if (null_cnt > 0) {
      zone_map->AddNulls(null_cnt);
    }
    return;
  }
  // kVarChar with binary collation.
  const std::string* data = column.StringData().data();
  size_t null_cnt = 0;
  size_t non_null = 0;
  std::string_view mn;
  std::string_view mx;
  for (size_t i = 0; i < count; ++i) {
    const uint32_t row = selection[i];
    if (any_null_word && column.IsNull(row)) {
      ++null_cnt;
      continue;
    }
    const std::string_view v = data[row];
    if (non_null == 0) {
      mn = mx = v;
    } else {
      if (v < mn) {
        mn = v;
      }
      if (v > mx) {
        mx = v;
      }
    }
    ++non_null;
  }
  if (non_null > 0) {
    zone_map->AddStringRange(mn, mx, non_null);
  }
  if (null_cnt > 0) {
    zone_map->AddNulls(null_cnt);
  }
}

Value AggregateBitHeterogeneous(const ColumnVector& col,
                                const SelectionVector* sel, BitAggKind op,
                                uint64_t init) {
  uint64_t acc = init;
  bool has_non_null = false;
  bool any_unsigned = false;
  auto step = [&](size_t idx) {
    if (idx >= col.Size() || col.IsNull(idx)) {
      return;
    }
    const Value v = col.ValueAt(idx);
    if (v.IsNull()) {
      return;
    }
    CHECK_MSG(v.type == ValueType::kInt64, "BIT_* requires int64 column");
    const auto bits = static_cast<uint64_t>(v.value.int_value);
    if (op == BitAggKind::kAnd) {
      acc &= bits;
    } else if (op == BitAggKind::kOr) {
      acc |= bits;
    } else {
      acc ^= bits;
    }
    any_unsigned |= v.IsUnsigned();
    has_non_null = true;
  };
  if (sel == nullptr) {
    for (size_t i = 0; i < col.Size(); ++i) {
      step(i);
    }
  } else {
    for (size_t i = 0; i < sel->Size(); ++i) {
      step((*sel)[i]);
    }
  }
  if (!has_non_null) {
    return {};
  }
  Value res(static_cast<int64_t>(acc));
  return any_unsigned ? res.WithUnsigned() : res;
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
    // An all-NULL source without an explicit non-kNone column collation
    // carries no collation to lock onto or conflict with.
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
  if (!observed_collation_) {
    collation_ = observed;
    observed_collation_ = true;
    return;
  }
  if (observed != collation_) {
    mixed_collation_ = true;
    collation_ = Collation::kNone;
  }
}

void ColumnVector::ObserveCollation(const Value& value) {
  // VARCHAR only: for every other type Value's tag is the unsigned marker,
  // which `unsigned_` already tracks, and overwriting it would flip the
  // integer signedness.
  if (value.IsNull() || type_ != ValueType::kVarChar || mixed_collation_) {
    return;
  }
  const Collation observed = CollationOf(value);
  if (!observed_collation_) {
    collation_ = observed;
    observed_collation_ = true;
    return;
  }
  if (observed != collation_) {
    // Mixed collators in one column: fall back to the engine default instead
    // of folding part of the batch.
    mixed_collation_ = true;
    collation_ = Collation::kNone;
  }
}

void ColumnVector::PushRecycledString(std::string_view sv) {
  if (!string_spare_.empty()) {
    std::string s = std::move(string_spare_.back());
    string_spare_.pop_back();
    s.assign(sv.data(), sv.size());
    strings_.push_back(std::move(s));
  } else {
    strings_.emplace_back(sv);
  }
}

void ColumnVector::PushRecycledEmptyString() {
  if (!string_spare_.empty()) {
    std::string s = std::move(string_spare_.back());
    string_spare_.pop_back();
    s.clear();
    strings_.push_back(std::move(s));
  } else {
    strings_.emplace_back();
  }
}

void ColumnVector::PromoteToHeterogeneous() {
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
  strings_.clear();
  std::vector<std::string>().swap(string_spare_);
  nested_ = std::move(boxed);
  heterogeneous_ = true;
  type_ = ValueType::kNull;
}

void ColumnVector::Append(const Value& value) {
  const bool is_null = value.IsNull();
  const bool mixed_text = !is_null && value.type == ValueType::kVarChar &&
                          type_ == ValueType::kVarChar && observed_collation_ &&
                          CollationOf(value) != collation_;
  if ((value.IsInterval() || value.IsVector() || value.IsJson() ||
       mixed_text) &&
      !heterogeneous_) {
    PromoteToHeterogeneous();
    mixed_collation_ = mixed_text;
  }
  if (heterogeneous_) {
    EnsureNullBit(size_, is_null);
    nested_.push_back(is_null ? Value() : value);
    ++size_;
    return;
  }
  if (!is_null && type_ == ValueType::kNull) {
    type_ = value.type;
    unsigned_ = value.IsUnsigned();
    MaterializeInferredStorage();
  } else if (!is_null && type_ == ValueType::kInt64 &&
             value.type == ValueType::kInt64 &&
             value.IsUnsigned() != unsigned_ && size_ == 0) {
    unsigned_ = value.IsUnsigned();
  } else if (!is_null &&
             (type_ != value.type || (type_ == ValueType::kInt64 &&
                                      value.IsUnsigned() != unsigned_))) {
    if (allow_heterogeneous_ ||
        (type_ == ValueType::kInt64 && value.type == ValueType::kInt64)) {
      PromoteToHeterogeneous();
      EnsureNullBit(size_, false);
      nested_.push_back(value);
      ++size_;
      return;
    }
    CHECK_MSG(false, "column vector type mismatch: column=" +
                         std::string(ValueTypeToString(type_)) + " value=" +
                         std::string(ValueTypeToString(value.type)));
  }
  EnsureNullBit(size_, is_null);
  if (is_null) {
    AppendDefault();
  } else {
    ObserveCollation(value);
    switch (type_) {
      case ValueType::kInt64:
      case ValueType::kDate:
        integers_.push_back(value.value.int_value);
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
      case ValueType::kNumeric:
        nested_.push_back(value);
        break;
      case ValueType::kNull:
        break;
    }
  }
  ++size_;
}

void ColumnVector::Append(Value&& value) {
  const bool is_null = value.IsNull();
  const bool mixed_text = !is_null && value.type == ValueType::kVarChar &&
                          type_ == ValueType::kVarChar && observed_collation_ &&
                          CollationOf(value) != collation_;
  if ((value.IsInterval() || value.IsVector() || value.IsJson() ||
       mixed_text) &&
      !heterogeneous_) {
    PromoteToHeterogeneous();
    mixed_collation_ = mixed_text;
  }
  if (heterogeneous_) {
    EnsureNullBit(size_, is_null);
    nested_.push_back(is_null ? Value() : std::move(value));
    ++size_;
    return;
  }
  if (!is_null && type_ == ValueType::kNull) {
    type_ = value.type;
    unsigned_ = value.IsUnsigned();
    MaterializeInferredStorage();
  } else if (!is_null && type_ == ValueType::kInt64 &&
             value.type == ValueType::kInt64 &&
             value.IsUnsigned() != unsigned_ && size_ == 0) {
    unsigned_ = value.IsUnsigned();
  } else if (!is_null &&
             (type_ != value.type || (type_ == ValueType::kInt64 &&
                                      value.IsUnsigned() != unsigned_))) {
    if (allow_heterogeneous_ ||
        (type_ == ValueType::kInt64 && value.type == ValueType::kInt64)) {
      PromoteToHeterogeneous();
      EnsureNullBit(size_, false);
      nested_.push_back(std::move(value));
      ++size_;
      return;
    }
    CHECK_MSG(false, "column vector type mismatch: column=" +
                         std::string(ValueTypeToString(type_)) + " value=" +
                         std::string(ValueTypeToString(value.type)));
  }
  EnsureNullBit(size_, is_null);
  if (is_null) {
    AppendDefault();
  } else {
    ObserveCollation(value);
    switch (type_) {
      case ValueType::kInt64:
      case ValueType::kDate:
        integers_.push_back(value.value.int_value);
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
      case ValueType::kNumeric:
        nested_.push_back(std::move(value));
        break;
      case ValueType::kNull:
        break;
    }
  }
  ++size_;
}

void ColumnVector::AppendFrom(const ColumnVector& source, size_t index) {
  assert(index < source.Size() && "ColumnVector::AppendFrom out of range");
  if (source.IsHeterogeneous() || heterogeneous_) {
    Append(source.ValueAt(index));
    return;
  }
  const bool is_null = source.IsNull(index);
  if (!is_null && source.Type() == ValueType::kVarChar &&
      type_ == ValueType::kVarChar && observed_collation_ &&
      source.ColumnCollation() != collation_) {
    PromoteToHeterogeneous();
    mixed_collation_ = true;
    EnsureNullBit(size_, false);
    nested_.push_back(source.ValueAt(index));
    ++size_;
    return;
  }
  if (!is_null && type_ == ValueType::kNull) {
    type_ = source.type_;
    unsigned_ = source.unsigned_;
    MaterializeInferredStorage();
  } else if (!is_null && type_ == ValueType::kInt64 &&
             source.type_ == ValueType::kInt64 &&
             source.unsigned_ != unsigned_ && size_ == 0) {
    unsigned_ = source.unsigned_;
  } else if (!is_null &&
             (source.type_ != type_ ||
              (type_ == ValueType::kInt64 && source.unsigned_ != unsigned_))) {
    if (allow_heterogeneous_ ||
        (type_ == ValueType::kInt64 && source.type_ == ValueType::kInt64)) {
      PromoteToHeterogeneous();
      EnsureNullBit(size_, false);
      nested_.push_back(source.ValueAt(index));
      ++size_;
      return;
    }
    CHECK_MSG(false, "column vector type mismatch");
  }
  if (is_null && type_ == ValueType::kVarChar && !mixed_collation_ &&
      !source.HasMixedCollation() &&
      source.ColumnCollation() != Collation::kNone && observed_collation_ &&
      source.ColumnCollation() != collation_) {
    PromoteToHeterogeneous();
    mixed_collation_ = true;
    EnsureNullBit(size_, true);
    nested_.emplace_back();
    ++size_;
    return;
  }
  EnsureNullBit(size_, is_null);
  if (is_null) {
    if (type_ == ValueType::kVarChar && !mixed_collation_ &&
        !source.HasMixedCollation() &&
        source.ColumnCollation() != Collation::kNone && !observed_collation_) {
      collation_ = source.ColumnCollation();
      observed_collation_ = true;
    }
    AppendDefault();
  } else {
    if (type_ == ValueType::kVarChar && !mixed_collation_) {
      const Collation observed = source.ColumnCollation();
      if (!observed_collation_) {
        collation_ = observed;
        observed_collation_ = true;
      } else if (observed != collation_) {
        mixed_collation_ = true;
        collation_ = Collation::kNone;
      }
    }
    switch (type_) {
      case ValueType::kInt64:
      case ValueType::kDate:
        integers_.push_back(source.integers_[index]);
        break;
      case ValueType::kDouble:
        doubles_.push_back(source.doubles_[index]);
        break;
      case ValueType::kVarChar:
      case ValueType::kBytes:
        PushRecycledString(source.strings_[index]);
        break;
      case ValueType::kArray:
      case ValueType::kStruct:
      case ValueType::kNumeric:
        nested_.push_back(source.nested_[index]);
        break;
      case ValueType::kNull:
        break;
    }
  }
  ++size_;
}

void ColumnVector::AppendRange(const ColumnVector& source) {
  const size_t n = source.Size();
  if (n == 0) {
    return;
  }
  if (source.IsHeterogeneous() || heterogeneous_) {
    for (size_t i = 0; i < n; ++i) {
      Append(source.ValueAt(i));
    }
    return;
  }
  if (source.type_ == ValueType::kNull) {
    AppendNullBatch(n);
    return;
  }
  const bool collation_compatible =
      type_ != ValueType::kVarChar || !observed_collation_ ||
      (!source.HasMixedCollation() && source.ColumnCollation() == collation_);
  const bool unsigned_compatible =
      type_ != ValueType::kInt64 || size_ == 0 || unsigned_ == source.unsigned_;
  const bool type_compatible =
      type_ == ValueType::kNull || type_ == source.type_;
  if (!type_compatible || !unsigned_compatible || !collation_compatible) {
    for (size_t i = 0; i < n; ++i) {
      AppendFrom(source, i);
    }
    return;
  }
  if (type_ == ValueType::kNull) {
    type_ = source.type_;
    unsigned_ = source.unsigned_;
    MaterializeInferredStorage();
  } else if (type_ == ValueType::kInt64 && size_ == 0) {
    unsigned_ = source.unsigned_;
  }
  const size_t old_size = size_;
  null_bitmap_.resize((old_size + n + 63) / 64, 0);
  if ((old_size % 64) == 0 && !source.null_bitmap_.empty()) {
    const size_t dst_word = old_size / 64;
    const size_t src_words = (n + 63) / 64;
    for (size_t w = 0; w < src_words && w < source.null_bitmap_.size(); ++w) {
      null_bitmap_[dst_word + w] = source.null_bitmap_[w];
    }
    if (n % 64 != 0 && dst_word + src_words - 1 < null_bitmap_.size()) {
      const uint64_t mask = (uint64_t{1} << (n % 64)) - 1;
      null_bitmap_[dst_word + src_words - 1] &= mask;
    }
  } else {
    for (size_t i = 0; i < n; ++i) {
      EnsureNullBit(old_size + i, source.IsNull(i));
    }
  }
  switch (type_) {
    case ValueType::kInt64:
    case ValueType::kDate:
      integers_.insert(integers_.end(), source.integers_.begin(),
                       source.integers_.begin() + static_cast<ptrdiff_t>(n));
      break;
    case ValueType::kDouble:
      doubles_.insert(doubles_.end(), source.doubles_.begin(),
                      source.doubles_.begin() + static_cast<ptrdiff_t>(n));
      break;
    case ValueType::kVarChar:
    case ValueType::kBytes:
      if (!string_spare_.empty()) {
        ReserveGeometric(strings_, n);
        for (size_t i = 0; i < n; ++i) {
          PushRecycledString(source.strings_[i]);
        }
      } else {
        strings_.insert(strings_.end(), source.strings_.begin(),
                        source.strings_.begin() + static_cast<ptrdiff_t>(n));
      }
      ObserveSourceCollation(source);
      break;
    case ValueType::kArray:
    case ValueType::kStruct:
    case ValueType::kNumeric:
      nested_.insert(nested_.end(), source.nested_.begin(),
                     source.nested_.begin() + static_cast<ptrdiff_t>(n));
      break;
    case ValueType::kNull:
      break;
  }
  size_ = old_size + n;
}

void ColumnVector::AppendSlice(const ColumnVector& source, size_t offset,
                               size_t count) {
  if (count == 0) {
    return;
  }
  assert(offset + count <= source.size_ &&
         "ColumnVector::AppendSlice out of range");
  if (&source == this || source.IsHeterogeneous() || heterogeneous_) {
    for (size_t i = 0; i < count; ++i) {
      Append(source.ValueAt(offset + i));
    }
    return;
  }
  if (source.type_ == ValueType::kNull) {
    AppendNullBatch(count);
    return;
  }
  const bool collation_compatible =
      type_ != ValueType::kVarChar || !observed_collation_ ||
      (!source.HasMixedCollation() && source.ColumnCollation() == collation_);
  const bool unsigned_compatible =
      type_ != ValueType::kInt64 || size_ == 0 || unsigned_ == source.unsigned_;
  const bool type_compatible =
      type_ == ValueType::kNull || type_ == source.type_;
  if (!type_compatible || !unsigned_compatible || !collation_compatible) {
    for (size_t i = 0; i < count; ++i) {
      AppendFrom(source, offset + i);
    }
    return;
  }
  if (type_ == ValueType::kNull) {
    type_ = source.type_;
    unsigned_ = source.unsigned_;
    MaterializeInferredStorage();
  } else if (type_ == ValueType::kInt64 && size_ == 0) {
    unsigned_ = source.unsigned_;
  }
  const size_t old_size = size_;
  null_bitmap_.resize((old_size + count + 63) / 64, 0);
  if (!source.null_bitmap_.empty()) {
    if ((old_size % 64) == 0 && (offset % 64) == 0) {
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
        const uint64_t mask = (uint64_t{1} << (count % 64)) - 1ULL;
        null_bitmap_[dst_word + words_to_copy - 1] &= mask;
      }
    } else {
      const size_t first_src_word = offset / 64;
      const size_t last_src_word = (offset + count - 1) / 64;
      bool has_null = false;
      for (size_t w = first_src_word;
           w <= last_src_word && w < source.null_bitmap_.size(); ++w) {
        if (source.null_bitmap_[w] != 0) {
          has_null = true;
          break;
        }
      }
      if (has_null) {
        for (size_t i = 0; i < count; ++i) {
          if (source.IsNull(offset + i)) {
            EnsureNullBit(old_size + i, true);
          }
        }
      }
    }
  }
  const auto begin_off = static_cast<ptrdiff_t>(offset);
  const auto end_off = static_cast<ptrdiff_t>(offset + count);
  switch (type_) {
    case ValueType::kInt64:
    case ValueType::kDate:
      integers_.insert(integers_.end(), source.integers_.begin() + begin_off,
                       source.integers_.begin() + end_off);
      break;
    case ValueType::kDouble:
      doubles_.insert(doubles_.end(), source.doubles_.begin() + begin_off,
                      source.doubles_.begin() + end_off);
      break;
    case ValueType::kVarChar:
    case ValueType::kBytes:
      if (!string_spare_.empty()) {
        ReserveGeometric(strings_, count);
        for (size_t i = 0; i < count; ++i) {
          PushRecycledString(source.strings_[offset + i]);
        }
      } else {
        strings_.insert(strings_.end(), source.strings_.begin() + begin_off,
                        source.strings_.begin() + end_off);
      }
      ObserveSourceCollation(source);
      break;
    case ValueType::kArray:
    case ValueType::kStruct:
    case ValueType::kNumeric:
      nested_.insert(nested_.end(), source.nested_.begin() + begin_off,
                     source.nested_.begin() + end_off);
      break;
    case ValueType::kNull:
      break;
  }
  size_ = old_size + count;
}

void ColumnVector::AppendGatherFrom(const ColumnVector& source,
                                    const uint32_t* selection, size_t count) {
  if (count == 0) {
    return;
  }
  if (&source == this || source.IsHeterogeneous() || heterogeneous_) {
    for (size_t i = 0; i < count; ++i) {
      Append(source.ValueAt(selection[i]));
    }
    return;
  }
  if (source.type_ == ValueType::kNull) {
    AppendNullBatch(count);
    return;
  }
  const bool collation_compatible =
      type_ != ValueType::kVarChar || !observed_collation_ ||
      (!source.HasMixedCollation() && source.ColumnCollation() == collation_);
  const bool unsigned_compatible =
      type_ != ValueType::kInt64 || size_ == 0 || unsigned_ == source.unsigned_;
  const bool type_compatible =
      type_ == ValueType::kNull || type_ == source.type_;
  if (!type_compatible || !unsigned_compatible || !collation_compatible) {
    for (size_t i = 0; i < count; ++i) {
      AppendFrom(source, selection[i]);
    }
    return;
  }
  if (type_ == ValueType::kNull) {
    type_ = source.type_;
    unsigned_ = source.unsigned_;
    MaterializeInferredStorage();
  } else if (type_ == ValueType::kInt64 && size_ == 0) {
    unsigned_ = source.unsigned_;
  }
  const size_t old_size = size_;
  null_bitmap_.resize((old_size + count + 63) / 64, 0);
  bool src_has_nulls = false;
  for (uint64_t w : source.null_bitmap_) {
    if (w != 0) {
      src_has_nulls = true;
      break;
    }
  }
  if (src_has_nulls) {
    for (size_t i = 0; i < count; ++i) {
      if (source.IsNull(selection[i])) {
        EnsureNullBit(old_size + i, true);
      }
    }
  }
  switch (type_) {
    case ValueType::kInt64:
    case ValueType::kDate: {
      integers_.resize(old_size + count);
      int64_t* dst = integers_.data() + old_size;
      const int64_t* src = source.integers_.data();
      for (size_t i = 0; i < count; ++i) {
        dst[i] = src[selection[i]];
      }
      break;
    }
    case ValueType::kDouble: {
      doubles_.resize(old_size + count);
      double* dst = doubles_.data() + old_size;
      const double* src = source.doubles_.data();
      for (size_t i = 0; i < count; ++i) {
        dst[i] = src[selection[i]];
      }
      break;
    }
    case ValueType::kVarChar:
    case ValueType::kBytes: {
      ReserveGeometric(strings_, count);
      for (size_t i = 0; i < count; ++i) {
        PushRecycledString(source.strings_[selection[i]]);
      }
      ObserveSourceCollation(source);
      break;
    }
    case ValueType::kArray:
    case ValueType::kStruct:
    case ValueType::kNumeric: {
      ReserveGeometric(nested_, count);
      for (size_t i = 0; i < count; ++i) {
        nested_.push_back(source.nested_[selection[i]]);
      }
      break;
    }
    case ValueType::kNull:
      break;
  }
  size_ = old_size + count;
}

void ColumnVector::AppendBoolBatch(const uint8_t* bits, size_t count) {
  if (count == 0 || bits == nullptr) {
    return;
  }
  if (heterogeneous_ ||
      (type_ != ValueType::kNull && type_ != ValueType::kInt64) ||
      (type_ == ValueType::kInt64 && unsigned_ && size_ > 0)) {
    for (size_t i = 0; i < count; ++i) {
      Append(Value(bits[i] != 0 ? int64_t{1} : int64_t{0}));
    }
    return;
  }
  if (type_ == ValueType::kNull) {
    type_ = ValueType::kInt64;
    unsigned_ = false;
    MaterializeInferredStorage();
  } else if (size_ == 0) {
    unsigned_ = false;
  }
  const size_t old_size = size_;
  size_ = old_size + count;
  null_bitmap_.resize((size_ + 63) / 64, 0);
  ReserveGeometric(integers_, count);
  for (size_t i = 0; i < count; ++i) {
    integers_.push_back(bits[i] != 0 ? int64_t{1} : int64_t{0});
  }
}

void ColumnVector::AppendNullBatch(size_t count, ZoneMap* zone_map) {
  if (count == 0) {
    return;
  }
  const size_t old_size = size_;
  size_ = old_size + count;
  null_bitmap_.resize((size_ + 63) / 64, 0);
  for (size_t i = 0; i < count; ++i) {
    const size_t idx = old_size + i;
    null_bitmap_[idx / 64] |= uint64_t{1} << (idx % 64);
  }
  if (heterogeneous_) {
    nested_.resize(size_);
  } else {
    switch (type_) {
      case ValueType::kInt64:
      case ValueType::kDate:
        integers_.resize(size_, 0);
        break;
      case ValueType::kDouble:
        doubles_.resize(size_, 0.0);
        break;
      case ValueType::kVarChar:
      case ValueType::kBytes:
        if (!string_spare_.empty()) {
          ReserveGeometric(strings_, count);
          for (size_t i = 0; i < count; ++i) {
            PushRecycledEmptyString();
          }
        } else {
          strings_.resize(size_);
        }
        break;
      case ValueType::kArray:
      case ValueType::kStruct:
      case ValueType::kNumeric:
        nested_.resize(size_);
        break;
      case ValueType::kNull:
        break;
    }
  }
  if (zone_map != nullptr) {
    zone_map->AddNulls(count);
  }
}

void ColumnVector::AppendIntBatch(ValueType type, bool is_unsigned,
                                  const int64_t* values, const uint8_t* nulls,
                                  size_t count, ZoneMap* zone_map) {
  if (count == 0 || values == nullptr) {
    return;
  }
  const bool is_int_or_date =
      (type == ValueType::kInt64 || type == ValueType::kDate);
  CHECK_MSG(is_int_or_date, "AppendIntBatch requires INT64 or DATE");
  const bool want_unsigned = (type == ValueType::kInt64) && is_unsigned;
  if (!heterogeneous_ && type_ == ValueType::kNull) {
    type_ = type;
    unsigned_ = want_unsigned;
    MaterializeInferredStorage();
  } else if (!heterogeneous_ && type_ == ValueType::kInt64 &&
             type == ValueType::kInt64 && size_ == 0) {
    unsigned_ = want_unsigned;
  }
  if (heterogeneous_ || type_ != type ||
      (type == ValueType::kInt64 && unsigned_ != want_unsigned)) {
    for (size_t i = 0; i < count; ++i) {
      Value v;
      if (nulls == nullptr || nulls[i] == 0) {
        if (type == ValueType::kDate) {
          v = Value::DateFromDays(values[i]);
        } else {
          v = Value(values[i]);
          if (want_unsigned) {
            v = v.WithUnsigned();
          }
        }
      }
      if (zone_map != nullptr) {
        zone_map->Add(v);
      }
      Append(std::move(v));
    }
    return;
  }
  const size_t old_size = size_;
  size_ = old_size + count;
  null_bitmap_.resize((size_ + 63) / 64, 0);
  ReserveGeometric(integers_, count);
  size_t null_cnt = 0;
  size_t non_null = 0;
  int64_t mn = 0;
  int64_t mx = 0;
  if (nulls == nullptr) {
    integers_.insert(integers_.end(), values, values + count);
    if (zone_map != nullptr && !want_unsigned) {
      mn = mx = values[0];
      for (size_t i = 1; i < count; ++i) {
        mn = std::min(mn, values[i]);
        mx = std::max(mx, values[i]);
      }
      non_null = count;
    } else if (zone_map != nullptr && want_unsigned) {
      for (size_t i = 0; i < count; ++i) {
        zone_map->Add(Value(values[i]).WithUnsigned());
      }
    }
  } else {
    for (size_t i = 0; i < count; ++i) {
      if (nulls[i] != 0) {
        null_bitmap_[(old_size + i) / 64] |= uint64_t{1}
                                             << ((old_size + i) % 64);
        integers_.push_back(0);
        ++null_cnt;
      } else {
        integers_.push_back(values[i]);
        if (zone_map != nullptr && !want_unsigned) {
          if (non_null == 0) {
            mn = mx = values[i];
          } else {
            mn = std::min(mn, values[i]);
            mx = std::max(mx, values[i]);
          }
        } else if (zone_map != nullptr && want_unsigned) {
          zone_map->Add(Value(values[i]).WithUnsigned());
        }
        ++non_null;
      }
    }
  }
  if (zone_map != nullptr) {
    if (null_cnt > 0) {
      zone_map->AddNulls(null_cnt);
    }
    if (!want_unsigned && non_null > 0) {
      if (type == ValueType::kDate) {
        zone_map->AddDateRange(mn, mx, non_null);
      } else {
        zone_map->AddIntRange(mn, mx, non_null);
      }
    }
  }
}

void ColumnVector::AppendDoubleBatch(const double* values, const uint8_t* nulls,
                                     size_t count, ZoneMap* zone_map) {
  if (count == 0 || values == nullptr) {
    return;
  }
  if (!heterogeneous_ && type_ == ValueType::kNull) {
    type_ = ValueType::kDouble;
    unsigned_ = false;
    MaterializeInferredStorage();
  }
  if (heterogeneous_ || type_ != ValueType::kDouble) {
    for (size_t i = 0; i < count; ++i) {
      Value v =
          (nulls != nullptr && nulls[i] != 0) ? Value() : Value(values[i]);
      if (zone_map != nullptr) {
        zone_map->Add(v);
      }
      Append(std::move(v));
    }
    return;
  }
  const size_t old_size = size_;
  size_ = old_size + count;
  null_bitmap_.resize((size_ + 63) / 64, 0);
  ReserveGeometric(doubles_, count);
  size_t null_cnt = 0;
  size_t non_null = 0;
  bool has_bounds = false;
  bool saw_nan = false;
  double mn = 0.0;
  double mx = 0.0;
  auto observe_double = [&](double d) {
    if (zone_map == nullptr) {
      return;
    }
    if (std::isnan(d)) {
      saw_nan = true;
    } else if (!has_bounds) {
      mn = mx = d;
      has_bounds = true;
    } else {
      mn = std::min(mn, d);
      mx = std::max(mx, d);
    }
    ++non_null;
  };
  if (nulls == nullptr) {
    doubles_.insert(doubles_.end(), values, values + count);
    for (size_t i = 0; i < count; ++i) {
      observe_double(values[i]);
    }
  } else {
    for (size_t i = 0; i < count; ++i) {
      if (nulls[i] != 0) {
        null_bitmap_[(old_size + i) / 64] |= uint64_t{1}
                                             << ((old_size + i) % 64);
        doubles_.push_back(0.0);
        ++null_cnt;
      } else {
        doubles_.push_back(values[i]);
        observe_double(values[i]);
      }
    }
  }
  if (zone_map != nullptr) {
    if (null_cnt > 0) {
      zone_map->AddNulls(null_cnt);
    }
    if (non_null > 0) {
      zone_map->AddDoubleRange(mn, mx, has_bounds, saw_nan, non_null);
    }
  }
}

void ColumnVector::AppendStringViewBatch(const std::string_view* values,
                                         const uint8_t* nulls, size_t count,
                                         ZoneMap* zone_map) {
  if (count == 0 || values == nullptr) {
    return;
  }
  if (!heterogeneous_ && type_ == ValueType::kNull) {
    type_ = ValueType::kVarChar;
    unsigned_ = false;
    MaterializeInferredStorage();
  }
  if (heterogeneous_ || type_ != ValueType::kVarChar ||
      (observed_collation_ && collation_ != Collation::kNone)) {
    for (size_t i = 0; i < count; ++i) {
      Value v = (nulls != nullptr && nulls[i] != 0)
                    ? Value()
                    : Value(std::string(values[i]));
      if (zone_map != nullptr) {
        zone_map->Add(v);
      }
      Append(std::move(v));
    }
    return;
  }
  const size_t old_size = size_;
  size_ = old_size + count;
  null_bitmap_.resize((size_ + 63) / 64, 0);
  ReserveGeometric(strings_, count);
  size_t null_cnt = 0;
  size_t non_null = 0;
  std::string_view mn;
  std::string_view mx;
  if (nulls == nullptr) {
    for (size_t i = 0; i < count; ++i) {
      PushRecycledString(values[i]);
      if (zone_map != nullptr) {
        if (i == 0) {
          mn = mx = values[0];
        } else {
          if (values[i] < mn) {
            mn = values[i];
          }
          if (mx < values[i]) {
            mx = values[i];
          }
        }
      }
    }
    non_null = count;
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
          if (non_null == 0) {
            mn = mx = values[i];
          } else {
            if (values[i] < mn) {
              mn = values[i];
            }
            if (mx < values[i]) {
              mx = values[i];
            }
          }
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
    if (null_cnt > 0) {
      zone_map->AddNulls(null_cnt);
    }
    if (non_null > 0) {
      zone_map->AddStringRange(mn, mx, non_null);
    }
  }
}

void ColumnVector::Reset() {
  size_ = 0;
  unsigned_ = false;
  heterogeneous_ = false;
  collation_ = Collation::kNone;
  observed_collation_ = false;
  mixed_collation_ = false;
  null_bitmap_.clear();
  integers_.clear();
  doubles_.clear();
  if (!strings_.empty()) {
    constexpr size_t kMaxRecycledStrings = kDefaultVectorSize;
    constexpr size_t kMaxRecycledStringCapacity = 512;
    const size_t sso_cap = std::string().capacity();
    for (std::string& s : strings_) {
      if (string_spare_.size() >= kMaxRecycledStrings) {
        break;
      }
      const size_t cap = s.capacity();
      if (cap > sso_cap && cap <= kMaxRecycledStringCapacity) {
        s.clear();
        string_spare_.push_back(std::move(s));
      }
    }
  }
  strings_.clear();
  nested_.clear();
}

void ColumnVector::Reserve(size_t capacity) {
  null_bitmap_.reserve((capacity + 63) / 64);
  if (heterogeneous_) {
    nested_.reserve(capacity);
    return;
  }
  switch (type_) {
    case ValueType::kInt64:
    case ValueType::kDate:
      integers_.reserve(capacity);
      break;
    case ValueType::kDouble:
      doubles_.reserve(capacity);
      break;
    case ValueType::kVarChar:
    case ValueType::kBytes:
      strings_.reserve(capacity);
      break;
    case ValueType::kArray:
    case ValueType::kStruct:
    case ValueType::kNumeric:
      nested_.reserve(capacity);
      break;
    case ValueType::kNull:
      break;
  }
}

void ColumnVector::ReserveAdditional(size_t extra) {
  if (extra == 0) {
    return;
  }
  const size_t total = (extra > std::numeric_limits<size_t>::max() - size_)
                           ? std::numeric_limits<size_t>::max()
                           : size_ + extra;
  const size_t needed_null_words =
      (total > std::numeric_limits<size_t>::max() - 63)
          ? (std::numeric_limits<size_t>::max() / 64)
          : (total + 63) / 64;
  if (needed_null_words > null_bitmap_.size()) {
    ReserveGeometric(null_bitmap_, needed_null_words - null_bitmap_.size());
  }
  if (heterogeneous_) {
    ReserveGeometric(nested_, extra);
    return;
  }
  switch (type_) {
    case ValueType::kInt64:
    case ValueType::kDate:
      ReserveGeometric(integers_, extra);
      break;
    case ValueType::kDouble:
      ReserveGeometric(doubles_, extra);
      break;
    case ValueType::kVarChar:
    case ValueType::kBytes:
      ReserveGeometric(strings_, extra);
      break;
    case ValueType::kArray:
    case ValueType::kStruct:
    case ValueType::kNumeric:
      ReserveGeometric(nested_, extra);
      break;
    case ValueType::kNull:
      break;
  }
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
  if (index / 64 >= null_bitmap_.size()) {
    return false;
  }
  return (null_bitmap_[index / 64] & (uint64_t{1} << (index % 64))) != 0;
}

void ColumnVector::AppendDefault() {
  switch (type_) {
    case ValueType::kInt64:
    case ValueType::kDate:
      integers_.push_back(0);
      break;
    case ValueType::kDouble:
      doubles_.push_back(0.0);
      break;
    case ValueType::kVarChar:
    case ValueType::kBytes:
      PushRecycledEmptyString();
      break;
    case ValueType::kArray:
    case ValueType::kStruct:
    case ValueType::kNumeric:
      nested_.emplace_back();
      break;
    case ValueType::kNull:
      break;
  }
}

void ColumnVector::MaterializeInferredStorage() {
  switch (type_) {
    case ValueType::kInt64:
    case ValueType::kDate:
      integers_.resize(size_);
      break;
    case ValueType::kDouble:
      doubles_.resize(size_);
      break;
    case ValueType::kVarChar:
    case ValueType::kBytes:
      strings_.resize(size_);
      break;
    case ValueType::kArray:
    case ValueType::kStruct:
    case ValueType::kNumeric:
      nested_.resize(size_);
      break;
    case ValueType::kNull:
      break;
  }
}

Value ColumnVector::ValueAt(size_t index) const {
  assert(index < size_ && "ColumnVector::ValueAt out of range");
  if (IsNull(index)) {
    return {};
  }
  if (heterogeneous_) {
    return nested_[index];
  }
  switch (type_) {
    case ValueType::kInt64:
      return unsigned_ ? Value(integers_[index]).WithUnsigned()
                       : Value(integers_[index]);
    case ValueType::kDate:
      return Value::DateFromDays(integers_[index]);
    case ValueType::kDouble:
      return Value(doubles_[index]);
    case ValueType::kVarChar: {
      Value v{std::string(strings_[index])};
      if (!mixed_collation_ && collation_ != Collation::kNone) {
        return v.WithCollation(static_cast<uint8_t>(collation_));
      }
      return v;
    }
    case ValueType::kBytes:
      return Value::Bytes(strings_[index]);
    case ValueType::kArray:
    case ValueType::kStruct:
    case ValueType::kNumeric:
      return nested_[index];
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

void DataChunk::Initialize(const Schema& schema, size_t capacity) {
  const size_t n = schema.ColumnCount();
  bool can_reuse = columns_.size() == n;
  for (size_t i = 0; can_reuse && i < n; ++i) {
    if (columns_[i].Type() != schema.GetColumn(i).Type()) {
      can_reuse = false;
    }
  }
  if (can_reuse) {
    if (zone_maps_.size() != n) {
      zone_maps_.resize(n);
    }
    if (column_names_.size() != n) {
      column_names_.resize(n);
    }
    for (size_t i = 0; i < n; ++i) {
      const Column& col = schema.GetColumn(i);
      const ValueType col_type = col.Type();
      columns_[i].Reset();
      if (col.IsUnsigned()) {
        columns_[i].SetUnsigned(true);
      }
      columns_[i].SetAllowHeterogeneous(col_type == ValueType::kNull);
      if (capacity > 0) {
        columns_[i].Reserve(capacity);
      }
      zone_maps_[i].Reset();
      if (column_names_[i] != col.Name().name) {
        column_names_[i] = col.Name().name;
      }
    }
    positions_.clear();
    if (positions_.capacity() < capacity) {
      positions_.reserve(capacity);
    }
    selection_.clear();
    has_selection_ = false;
    size_ = 0;
    schema_fixed_ = true;
    rebind_on_first_row_ = false;
    return;
  }
  columns_.clear();
  column_names_.clear();
  columns_.reserve(n);
  column_names_.reserve(n);
  for (size_t i = 0; i < n; ++i) {
    const ValueType col_type = schema.GetColumn(i).Type();
    columns_.emplace_back(col_type, capacity);
    if (schema.GetColumn(i).IsUnsigned()) {
      columns_.back().SetUnsigned(true);
    }
    columns_.back().SetAllowHeterogeneous(col_type == ValueType::kNull);
    column_names_.push_back(schema.GetColumn(i).Name().name);
  }
  zone_maps_.clear();
  zone_maps_.resize(n);
  positions_.clear();
  positions_.reserve(capacity);
  selection_.clear();
  has_selection_ = false;
  size_ = 0;
  schema_fixed_ = true;
  rebind_on_first_row_ = false;
}

void DataChunk::Initialize(const std::vector<ValueType>& types,
                           size_t capacity) {
  const size_t n = types.size();
  bool can_reuse = columns_.size() == n;
  for (size_t i = 0; can_reuse && i < n; ++i) {
    if (columns_[i].Type() != types[i]) {
      can_reuse = false;
    }
  }
  if (can_reuse) {
    if (zone_maps_.size() != n) {
      zone_maps_.resize(n);
    }
    if (column_names_.size() != n) {
      column_names_.resize(n);
    }
    for (size_t i = 0; i < n; ++i) {
      columns_[i].Reset();
      columns_[i].SetAllowHeterogeneous(types[i] == ValueType::kNull);
      if (capacity > 0) {
        columns_[i].Reserve(capacity);
      }
      zone_maps_[i].Reset();
      if (!column_names_[i].empty()) {
        column_names_[i].clear();
      }
    }
    positions_.clear();
    if (positions_.capacity() < capacity) {
      positions_.reserve(capacity);
    }
    selection_.clear();
    has_selection_ = false;
    size_ = 0;
    schema_fixed_ = !types.empty();
    rebind_on_first_row_ = types.empty();
    return;
  }
  columns_.clear();
  column_names_.clear();
  columns_.reserve(n);
  column_names_.resize(n);
  for (ValueType type : types) {
    columns_.emplace_back(type, capacity);
    columns_.back().SetAllowHeterogeneous(type == ValueType::kNull);
  }
  zone_maps_.clear();
  zone_maps_.resize(n);
  positions_.clear();
  positions_.reserve(capacity);
  selection_.clear();
  has_selection_ = false;
  size_ = 0;
  schema_fixed_ = !types.empty();
  rebind_on_first_row_ = types.empty();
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
    if (have == ValueType::kNull) {
      continue;
    }
    if (have != schema.GetColumn(i).Type()) {
      return false;
    }
  }
  return true;
}

bool DataChunk::HasNamedLayout(const Schema& schema) const {
  if (!HasLayout(schema) || column_names_.size() != schema.ColumnCount()) {
    return false;
  }
  bool any_named = false;
  for (const std::string& name : column_names_) {
    if (!name.empty()) {
      any_named = true;
      break;
    }
  }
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

void DataChunk::ApplySelectionInPlace(
    std::span<const uint32_t> logical_indices) {
  if (!has_selection_) {
    SetSelection(logical_indices);
    return;
  }
  const size_t cur = selection_.size();
  bool strictly_increasing = true;
  for (size_t i = 0; i < logical_indices.size(); ++i) {
    CHECK_MSG(logical_indices[i] < cur,
              "DataChunk::ApplySelectionInPlace out of range");
    if (i > 0 && logical_indices[i] <= logical_indices[i - 1]) {
      strictly_increasing = false;
    }
  }
  if (strictly_increasing) {
    for (size_t i = 0; i < logical_indices.size(); ++i) {
      selection_[i] = selection_[logical_indices[i]];
    }
    selection_.resize(logical_indices.size());
  } else {
    std::vector<uint32_t> composed;
    composed.reserve(logical_indices.size());
    for (uint32_t idx : logical_indices) {
      composed.push_back(selection_[idx]);
    }
    selection_.swap(composed);
  }
}

void DataChunk::SliceInPlace(size_t offset, size_t count) {
  const size_t cur = Size();
  CHECK_MSG(offset <= cur && count <= cur - offset,
            "DataChunk::SliceInPlace out of range");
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
  if (sel_count == size_) {
    bool is_identity = true;
    for (size_t i = 0; i < sel_count; ++i) {
      if (selection_[i] != i) {
        is_identity = false;
        break;
      }
    }
    if (is_identity) {
      has_selection_ = false;
      selection_.clear();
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
    }
    size_ = sel_count;
    has_selection_ = false;
    selection_.clear();
    return;
  }
  if (sel_count == 0) {
    for (size_t c = 0; c < columns_.size(); ++c) {
      const bool was_unsigned = columns_[c].IsUnsigned();
      columns_[c].Reset();
      if (was_unsigned) {
        columns_[c].SetUnsigned(true);
      }
      zone_maps_[c].Reset();
    }
    positions_.clear();
    size_ = 0;
    has_selection_ = false;
    selection_.clear();
    return;
  }
  DataChunk local_scratch;
  DataChunk* dst =
      (scratch != nullptr && scratch != this) ? scratch : &local_scratch;
  const size_t n_cols = columns_.size();
  bool can_reuse = (dst->columns_.size() == n_cols);
  for (size_t c = 0; can_reuse && c < n_cols; ++c) {
    if (columns_[c].IsHeterogeneous() || dst->columns_[c].IsHeterogeneous() ||
        dst->columns_[c].Type() != columns_[c].Type()) {
      can_reuse = false;
    }
  }
  if (!can_reuse) {
    dst->columns_.clear();
    dst->columns_.reserve(n_cols);
    for (size_t c = 0; c < n_cols; ++c) {
      dst->columns_.emplace_back(
          columns_[c].IsHeterogeneous() ? ValueType::kNull : columns_[c].Type(),
          sel_count);
    }
    dst->zone_maps_.clear();
    dst->zone_maps_.resize(n_cols);
  } else {
    if (dst->zone_maps_.size() != n_cols) {
      dst->zone_maps_.resize(n_cols);
    }
    for (size_t c = 0; c < n_cols; ++c) {
      dst->columns_[c].Reset();
      dst->zone_maps_[c].Reset();
    }
  }
  for (size_t c = 0; c < n_cols; ++c) {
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
  dst->schema_fixed_ = schema_fixed_;
  dst->rebind_on_first_row_ = rebind_on_first_row_;
  std::swap(*this, *dst);
  if (scratch != nullptr && scratch != this) {
    dst->Reset();
  }
}

void DataChunk::CommitBatchAppend(size_t appended_rows) {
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

void DataChunk::EnsureLayout(const Row& row) {
  if (size_ == 0 && (columns_.empty() || rebind_on_first_row_)) {
    const size_t n = row.values_.size();
    bool same_types = columns_.size() == n;
    for (size_t i = 0; same_types && i < n; ++i) {
      const ValueType vt =
          row.values_[i].IsNull() ? ValueType::kNull : row.values_[i].type;
      if (columns_[i].Type() != vt) {
        same_types = false;
      }
    }
    if (!same_types) {
      std::vector<ValueType> types;
      types.reserve(n);
      for (const Value& value : row.values_) {
        types.push_back(value.IsNull() ? ValueType::kNull : value.type);
      }
      Initialize(types);
    } else {
      if (zone_maps_.size() != n) {
        zone_maps_.resize(n);
      }
      if (column_names_.size() != n) {
        column_names_.resize(n);
      }
      for (size_t i = 0; i < n; ++i) {
        columns_[i].Reset();
        zone_maps_[i].Reset();
        if (!column_names_[i].empty()) {
          column_names_[i].clear();
        }
      }
      positions_.clear();
    }
    for (size_t i = 0; i < n; ++i) {
      columns_[i].SetAllowHeterogeneous(true);
      if (row.values_[i].IsUnsigned()) {
        columns_[i].SetUnsigned(true);
      }
    }
    schema_fixed_ = false;
    rebind_on_first_row_ = false;
    return;
  }
  if (row.values_.size() != columns_.size()) {
    CHECK_MSG(false, "data chunk row width mismatch");
  }
}

void DataChunk::Append(const Row& row, RowPosition position) {
  if (has_selection_) {
    MaterializeSelection();
  }
  EnsureLayout(row);
  for (size_t i = 0; i < columns_.size(); ++i) {
    columns_[i].Append(row[i]);
    zone_maps_[i].Add(row[i]);
  }
  positions_.push_back(position);
  ++size_;
}

void DataChunk::Append(Row&& row, RowPosition position) {
  if (has_selection_) {
    MaterializeSelection();
  }
  EnsureLayout(row);
  // Match the lvalue overload: append into columns first so a type mismatch
  // cannot leave zone maps holding a value of the wrong type.
  for (size_t i = 0; i < columns_.size(); ++i) {
    Value value = std::move(row[i]);
    columns_[i].Append(value);
    zone_maps_[i].Add(value);
  }
  positions_.push_back(position);
  ++size_;
}

void DataChunk::AppendFrom(const DataChunk& source, size_t row_index) {
  if (has_selection_) {
    MaterializeSelection();
  }
  if (row_index >= source.Size()) {
    CHECK_MSG(false, "data chunk append row out of range");
  }
  const size_t src_phys = source.MapRowIndex(row_index);
  if (size_ == 0 && (columns_.empty() || rebind_on_first_row_)) {
    const size_t n = source.ColumnCount();
    bool same_types = columns_.size() == n;
    for (size_t i = 0; same_types && i < n; ++i) {
      if (columns_[i].Type() != source.ColumnAt(i).Type()) {
        same_types = false;
      }
    }
    if (!same_types) {
      std::vector<ValueType> types;
      types.reserve(n);
      for (size_t i = 0; i < n; ++i) {
        types.push_back(source.ColumnAt(i).Type());
      }
      Initialize(types);
    } else {
      if (zone_maps_.size() != n) {
        zone_maps_.resize(n);
      }
      if (column_names_.size() != n) {
        column_names_.resize(n);
      }
      for (size_t i = 0; i < n; ++i) {
        columns_[i].Reset();
        zone_maps_[i].Reset();
        if (!column_names_[i].empty()) {
          column_names_[i].clear();
        }
      }
      positions_.clear();
    }
    for (size_t i = 0; i < n; ++i) {
      columns_[i].SetAllowHeterogeneous(true);
      if (source.ColumnAt(i).IsUnsigned()) {
        columns_[i].SetUnsigned(true);
      }
    }
    schema_fixed_ = false;
    rebind_on_first_row_ = false;
  }
  if (ColumnCount() != source.ColumnCount()) {
    CHECK_MSG(false, "data chunk width mismatch");
  }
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
    if (row_index >= source->Size()) {
      CHECK_MSG(false, "data chunk append row out of range");
    }
  }
  if (size_ == 0 && (columns_.empty() || rebind_on_first_row_)) {
    const size_t n = sources.size();
    bool same_types = columns_.size() == n;
    for (size_t i = 0; same_types && i < n; ++i) {
      if (columns_[i].Type() != sources[i]->Type()) {
        same_types = false;
      }
    }
    if (!same_types) {
      std::vector<ValueType> types;
      types.reserve(n);
      for (const ColumnVector* source : sources) {
        types.push_back(source->Type());
      }
      Initialize(types);
    } else {
      if (zone_maps_.size() != n) {
        zone_maps_.resize(n);
      }
      if (column_names_.size() != n) {
        column_names_.resize(n);
      }
      for (size_t i = 0; i < n; ++i) {
        columns_[i].Reset();
        zone_maps_[i].Reset();
        if (!column_names_[i].empty()) {
          column_names_[i].clear();
        }
      }
      positions_.clear();
    }
    for (size_t i = 0; i < n; ++i) {
      columns_[i].SetAllowHeterogeneous(true);
      if (sources[i]->IsUnsigned()) {
        columns_[i].SetUnsigned(true);
      }
    }
    schema_fixed_ = false;
    rebind_on_first_row_ = false;
  }
  if (columns_.size() != sources.size()) {
    CHECK_MSG(false, "data chunk row width mismatch");
  }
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
  for (size_t i = 0; i < count; ++i) {
    if (selection[i] >= source.Size()) {
      CHECK_MSG(false, "data chunk append row out of range");
    }
  }
  if (!source.has_selection_) {
    AppendGatherPhysical(source, selection, count);
    return;
  }
  if (count <= kDefaultVectorSize) {
    std::array<uint32_t, kDefaultVectorSize> phys{};
    for (size_t i = 0; i < count; ++i) {
      phys[i] = source.selection_[selection[i]];
    }
    AppendGatherPhysical(source, phys.data(), count);
    return;
  }
  std::vector<uint32_t> phys(count);
  for (size_t i = 0; i < count; ++i) {
    phys[i] = source.selection_[selection[i]];
  }
  AppendGatherPhysical(source, phys.data(), count);
}

void DataChunk::AppendGatherPhysical(const DataChunk& source,
                                     const uint32_t* selection, size_t count) {
  for (size_t i = 0; i < count; ++i) {
    if (selection[i] >= source.PhysicalSize()) {
      CHECK_MSG(false, "data chunk append row out of range");
    }
  }
  if (size_ == 0 && (columns_.empty() || rebind_on_first_row_)) {
    const size_t n = source.ColumnCount();
    bool same_types = columns_.size() == n;
    for (size_t i = 0; same_types && i < n; ++i) {
      if (columns_[i].Type() != source.ColumnAt(i).Type()) {
        same_types = false;
      }
    }
    if (!same_types) {
      std::vector<ValueType> types;
      types.reserve(n);
      for (size_t i = 0; i < n; ++i) {
        types.push_back(source.ColumnAt(i).Type());
      }
      Initialize(types);
    } else {
      if (zone_maps_.size() != n) {
        zone_maps_.resize(n);
      }
      if (column_names_.size() != n) {
        column_names_.resize(n);
      }
      for (size_t i = 0; i < n; ++i) {
        columns_[i].Reset();
        zone_maps_[i].Reset();
        if (!column_names_[i].empty()) {
          column_names_[i].clear();
        }
      }
      positions_.clear();
    }
    for (size_t i = 0; i < n; ++i) {
      columns_[i].SetAllowHeterogeneous(true);
      if (source.ColumnAt(i).IsUnsigned()) {
        columns_[i].SetUnsigned(true);
      }
    }
    schema_fixed_ = false;
    rebind_on_first_row_ = false;
  }
  if (ColumnCount() != source.ColumnCount()) {
    CHECK_MSG(false, "data chunk width mismatch");
  }
  if (count == 0) {
    return;
  }
  bool single_contiguous =
      (selection[count - 1] >= selection[0]) &&
      (static_cast<size_t>(selection[count - 1] - selection[0]) == count - 1);
  if (single_contiguous) {
    for (size_t i = 1; i < count; ++i) {
      if (selection[i] != selection[i - 1] + 1) {
        single_contiguous = false;
        break;
      }
    }
  }
  if (single_contiguous) {
    const size_t start = selection[0];
    const bool full_chunk = (start == 0 && count == source.PhysicalSize());
    for (size_t c = 0; c < columns_.size(); ++c) {
      const ColumnVector& column = source.ColumnAt(c);
      columns_[c].AppendSlice(column, start, count);
      if (full_chunk && source.ZoneMapAt(c).Initialized()) {
        zone_maps_[c].Merge(source.ZoneMapAt(c));
      } else {
        UpdateZoneMapRange(column, start, count, &zone_maps_[c]);
      }
    }
    if (start + count <= source.positions_.size()) {
      positions_.insert(
          positions_.end(),
          source.positions_.begin() + static_cast<ptrdiff_t>(start),
          source.positions_.begin() + static_cast<ptrdiff_t>(start + count));
    } else {
      ReserveGeometric(positions_, count);
      for (size_t i = 0; i < count; ++i) {
        positions_.push_back(source.PositionAtPhysical(start + i));
      }
    }
    size_ += count;
    return;
  }
  struct Run {
    uint32_t start;
    uint32_t len;
  };
  std::vector<Run> runs;
  if (count >= 8) {
    runs.reserve(count / 4);
    size_t i = 0;
    while (i < count) {
      const uint32_t start = selection[i];
      uint32_t len = 1;
      while (i + len < count && selection[i + len] == start + len) {
        ++len;
      }
      runs.push_back(Run{.start = start, .len = len});
      i += len;
    }
  }
  if (!runs.empty() && runs.size() * 4 <= count) {
    for (size_t c = 0; c < columns_.size(); ++c) {
      const ColumnVector& column = source.ColumnAt(c);
      columns_[c].ReserveAdditional(count);
      for (const Run& r : runs) {
        columns_[c].AppendSlice(column, r.start, r.len);
        UpdateZoneMapRange(column, r.start, r.len, &zone_maps_[c]);
      }
    }
  } else {
    for (size_t c = 0; c < columns_.size(); ++c) {
      const ColumnVector& column = source.ColumnAt(c);
      columns_[c].AppendGatherFrom(column, selection, count);
      UpdateZoneMapGather(column, selection, count, &zone_maps_[c]);
    }
  }
  ReserveGeometric(positions_, count);
  for (size_t i = 0; i < count; ++i) {
    positions_.push_back(source.PositionAtPhysical(selection[i]));
  }
  size_ += count;
}

void DataChunk::AppendJoinedGather(const DataChunk& left,
                                   const uint32_t* left_sel,
                                   const DataChunk& right,
                                   const uint32_t* right_sel, size_t count,
                                   bool position_from_left) {
  if (has_selection_) {
    MaterializeSelection();
  }
  if (count == 0) {
    return;
  }
  CHECK_MSG(!left.has_selection_ && !right.has_selection_,
            "AppendJoinedGather requires materialized source chunks");
  const size_t ln = left.ColumnCount();
  const size_t rn = right.ColumnCount();
  const size_t total_cols = ln + rn;
  if (size_ == 0 && (columns_.empty() || rebind_on_first_row_)) {
    bool same_types = columns_.size() == total_cols;
    for (size_t i = 0; same_types && i < ln; ++i) {
      if (columns_[i].Type() != left.ColumnAt(i).Type()) {
        same_types = false;
      }
    }
    for (size_t i = 0; same_types && i < rn; ++i) {
      if (columns_[ln + i].Type() != right.ColumnAt(i).Type()) {
        same_types = false;
      }
    }
    if (!same_types) {
      std::vector<ValueType> types;
      types.reserve(total_cols);
      for (size_t i = 0; i < ln; ++i) {
        types.push_back(left.ColumnAt(i).Type());
      }
      for (size_t i = 0; i < rn; ++i) {
        types.push_back(right.ColumnAt(i).Type());
      }
      Initialize(types, std::max(count, kDefaultVectorSize));
    } else {
      if (zone_maps_.size() != total_cols) {
        zone_maps_.resize(total_cols);
      }
      if (column_names_.size() != total_cols) {
        column_names_.resize(total_cols);
      }
      for (size_t i = 0; i < total_cols; ++i) {
        columns_[i].Reset();
        zone_maps_[i].Reset();
        if (!column_names_[i].empty()) {
          column_names_[i].clear();
        }
      }
      positions_.clear();
    }
    for (size_t i = 0; i < ln; ++i) {
      columns_[i].SetAllowHeterogeneous(true);
      if (left.ColumnAt(i).IsUnsigned()) {
        columns_[i].SetUnsigned(true);
      }
    }
    for (size_t i = 0; i < rn; ++i) {
      columns_[ln + i].SetAllowHeterogeneous(true);
      if (right.ColumnAt(i).IsUnsigned()) {
        columns_[ln + i].SetUnsigned(true);
      }
    }
    schema_fixed_ = false;
    rebind_on_first_row_ = false;
  }
  CHECK_MSG(ColumnCount() == total_cols, "joined data chunk width mismatch");
  for (size_t i = 0; i < ln; ++i) {
    const ColumnVector& col = left.ColumnAt(i);
    columns_[i].AppendGatherFrom(col, left_sel, count);
    UpdateZoneMapGather(col, left_sel, count, &zone_maps_[i]);
  }
  for (size_t i = 0; i < rn; ++i) {
    const ColumnVector& col = right.ColumnAt(i);
    columns_[ln + i].AppendGatherFrom(col, right_sel, count);
    UpdateZoneMapGather(col, right_sel, count, &zone_maps_[ln + i]);
  }
  ReserveGeometric(positions_, count);
  if (position_from_left) {
    for (size_t i = 0; i < count; ++i) {
      positions_.push_back(left.PositionAtPhysical(left_sel[i]));
    }
  } else {
    for (size_t i = 0; i < count; ++i) {
      positions_.push_back(right.PositionAtPhysical(right_sel[i]));
    }
  }
  size_ += count;
}

void DataChunk::AppendChunk(const DataChunk& source) {
  if (has_selection_) {
    MaterializeSelection();
  }
  const size_t count = source.Size();
  if (count == 0) {
    return;
  }
  if (source.has_selection_) {
    const bool will_rebind =
        (size_ == 0 && (columns_.empty() || rebind_on_first_row_));
    AppendGatherPhysical(source, source.selection_.data(), count);
    if (will_rebind && column_names_ != source.column_names_) {
      column_names_ = source.column_names_;
    }
    return;
  }
  if (size_ == 0 && (columns_.empty() || rebind_on_first_row_)) {
    const size_t n = source.ColumnCount();
    bool same_types = columns_.size() == n;
    for (size_t i = 0; same_types && i < n; ++i) {
      if (columns_[i].Type() != source.ColumnAt(i).Type()) {
        same_types = false;
      }
    }
    if (!same_types) {
      std::vector<ValueType> types;
      types.reserve(n);
      for (size_t i = 0; i < n; ++i) {
        types.push_back(source.ColumnAt(i).Type());
      }
      Initialize(types);
    } else {
      if (zone_maps_.size() != n) {
        zone_maps_.resize(n);
      }
      for (size_t i = 0; i < n; ++i) {
        columns_[i].Reset();
        zone_maps_[i].Reset();
      }
      positions_.clear();
    }
    if (column_names_ != source.column_names_) {
      column_names_ = source.column_names_;
    }
    for (size_t i = 0; i < n; ++i) {
      columns_[i].SetAllowHeterogeneous(true);
      if (source.ColumnAt(i).IsUnsigned()) {
        columns_[i].SetUnsigned(true);
      }
    }
    schema_fixed_ = false;
    rebind_on_first_row_ = false;
  }
  if (ColumnCount() != source.ColumnCount()) {
    CHECK_MSG(false, "data chunk width mismatch");
  }
  for (size_t c = 0; c < columns_.size(); ++c) {
    const ColumnVector& column = source.ColumnAt(c);
    columns_[c].AppendSlice(column, 0, count);
    if (source.ZoneMapAt(c).Initialized()) {
      zone_maps_[c].Merge(source.ZoneMapAt(c));
    } else {
      UpdateZoneMapRange(column, 0, count, &zone_maps_[c]);
    }
  }
  if (count <= source.positions_.size()) {
    positions_.insert(
        positions_.end(), source.positions_.begin(),
        source.positions_.begin() + static_cast<ptrdiff_t>(count));
  } else {
    ReserveGeometric(positions_, count);
    for (size_t i = 0; i < count; ++i) {
      positions_.push_back(source.PositionAtPhysical(i));
    }
  }
  size_ += count;
}

void DataChunk::AppendGatherProjected(const DataChunk& source,
                                      const uint32_t* selection, size_t count,
                                      std::span<const size_t> projected_cols) {
  if (has_selection_) {
    MaterializeSelection();
  }
  for (size_t i = 0; i < count; ++i) {
    if (selection[i] >= source.Size()) {
      CHECK_MSG(false, "data chunk append row out of range");
    }
  }
  if (!source.has_selection_) {
    AppendGatherProjectedPhysical(source, selection, count, projected_cols);
    return;
  }
  if (count <= kDefaultVectorSize) {
    std::array<uint32_t, kDefaultVectorSize> phys{};
    for (size_t i = 0; i < count; ++i) {
      phys[i] = source.selection_[selection[i]];
    }
    AppendGatherProjectedPhysical(source, phys.data(), count, projected_cols);
    return;
  }
  std::vector<uint32_t> phys(count);
  for (size_t i = 0; i < count; ++i) {
    phys[i] = source.selection_[selection[i]];
  }
  AppendGatherProjectedPhysical(source, phys.data(), count, projected_cols);
}

void DataChunk::AppendGatherProjectedPhysical(
    const DataChunk& source, const uint32_t* selection, size_t count,
    std::span<const size_t> projected_cols) {
  for (size_t i = 0; i < count; ++i) {
    if (selection[i] >= source.PhysicalSize()) {
      CHECK_MSG(false, "data chunk append row out of range");
    }
  }
  for (size_t src_col : projected_cols) {
    if (src_col >= source.ColumnCount()) {
      CHECK_MSG(false, "data chunk projected column out of range");
    }
  }
  if (size_ == 0 && (columns_.empty() || rebind_on_first_row_)) {
    const size_t n = projected_cols.size();
    bool same_types = columns_.size() == n;
    for (size_t dst_c = 0; same_types && dst_c < n; ++dst_c) {
      if (columns_[dst_c].Type() !=
          source.ColumnAt(projected_cols[dst_c]).Type()) {
        same_types = false;
      }
    }
    if (!same_types) {
      std::vector<ValueType> types;
      types.reserve(n);
      for (size_t src_col : projected_cols) {
        types.push_back(source.ColumnAt(src_col).Type());
      }
      Initialize(types);
    } else {
      if (zone_maps_.size() != n) {
        zone_maps_.resize(n);
      }
      if (column_names_.size() != n) {
        column_names_.resize(n);
      }
      for (size_t dst_c = 0; dst_c < n; ++dst_c) {
        columns_[dst_c].Reset();
        zone_maps_[dst_c].Reset();
        if (!column_names_[dst_c].empty()) {
          column_names_[dst_c].clear();
        }
      }
      positions_.clear();
    }
    for (size_t dst_c = 0; dst_c < n; ++dst_c) {
      const ColumnVector& src_vec = source.ColumnAt(projected_cols[dst_c]);
      columns_[dst_c].SetAllowHeterogeneous(true);
      if (src_vec.IsUnsigned()) {
        columns_[dst_c].SetUnsigned(true);
      }
    }
    schema_fixed_ = false;
    rebind_on_first_row_ = false;
  }
  if (ColumnCount() != projected_cols.size()) {
    CHECK_MSG(false, "data chunk projected width mismatch");
  }
  if (count == 0) {
    return;
  }
  bool single_contiguous =
      (selection[count - 1] >= selection[0]) &&
      (static_cast<size_t>(selection[count - 1] - selection[0]) == count - 1);
  if (single_contiguous) {
    for (size_t i = 1; i < count; ++i) {
      if (selection[i] != selection[i - 1] + 1) {
        single_contiguous = false;
        break;
      }
    }
  }
  if (single_contiguous) {
    const size_t start = selection[0];
    const bool full_chunk = (start == 0 && count == source.PhysicalSize());
    for (size_t dst_c = 0; dst_c < projected_cols.size(); ++dst_c) {
      const size_t src_c = projected_cols[dst_c];
      const ColumnVector& column = source.ColumnAt(src_c);
      columns_[dst_c].AppendSlice(column, start, count);
      if (full_chunk && source.ZoneMapAt(src_c).Initialized()) {
        zone_maps_[dst_c].Merge(source.ZoneMapAt(src_c));
      } else {
        UpdateZoneMapRange(column, start, count, &zone_maps_[dst_c]);
      }
    }
    if (start + count <= source.positions_.size()) {
      positions_.insert(
          positions_.end(),
          source.positions_.begin() + static_cast<ptrdiff_t>(start),
          source.positions_.begin() + static_cast<ptrdiff_t>(start + count));
    } else {
      ReserveGeometric(positions_, count);
      for (size_t i = 0; i < count; ++i) {
        positions_.push_back(source.PositionAtPhysical(start + i));
      }
    }
    size_ += count;
    return;
  }
  struct Run {
    uint32_t start;
    uint32_t len;
  };
  std::vector<Run> runs;
  if (count >= 8) {
    runs.reserve(count / 4);
    size_t i = 0;
    while (i < count) {
      const uint32_t start = selection[i];
      uint32_t len = 1;
      while (i + len < count && selection[i + len] == start + len) {
        ++len;
      }
      runs.push_back(Run{.start = start, .len = len});
      i += len;
    }
  }
  if (!runs.empty() && runs.size() * 4 <= count) {
    for (size_t dst_c = 0; dst_c < projected_cols.size(); ++dst_c) {
      const ColumnVector& column = source.ColumnAt(projected_cols[dst_c]);
      columns_[dst_c].ReserveAdditional(count);
      for (const Run& r : runs) {
        columns_[dst_c].AppendSlice(column, r.start, r.len);
        UpdateZoneMapRange(column, r.start, r.len, &zone_maps_[dst_c]);
      }
    }
  } else {
    for (size_t dst_c = 0; dst_c < projected_cols.size(); ++dst_c) {
      const ColumnVector& column = source.ColumnAt(projected_cols[dst_c]);
      columns_[dst_c].AppendGatherFrom(column, selection, count);
      UpdateZoneMapGather(column, selection, count, &zone_maps_[dst_c]);
    }
  }
  ReserveGeometric(positions_, count);
  for (size_t i = 0; i < count; ++i) {
    positions_.push_back(source.PositionAtPhysical(selection[i]));
  }
  size_ += count;
}

Row DataChunk::RowAt(size_t row_index) const {
  assert(row_index < Size() && "DataChunk::RowAt out of range");
  const size_t phys = MapRowIndex(row_index);
  std::vector<Value> values;
  values.reserve(columns_.size());
  for (const ColumnVector& column : columns_) {
    values.push_back(column.ValueAt(phys));
  }
  return Row(std::move(values));
}

Value ColumnVector::AggregateLogicalAnd(const SelectionVector* sel) const {
  if (size_ == 0 || (sel != nullptr && sel->Empty())) {
    return {};
  }
  bool has_non_null = false;
  if (sel == nullptr) {
    if (type_ == ValueType::kInt64) {
      const int64_t* data = integers_.data();
      const size_t words = (size_ + 63) / 64;
      for (size_t w = 0; w < words; ++w) {
        const size_t base = w * 64;
        const size_t limit = std::min(size_ - base, size_t{64});
        const uint64_t null_word =
            w < null_bitmap_.size() ? null_bitmap_[w] : 0;
        for (size_t i = 0; i < limit; ++i) {
          if ((null_word & (1ULL << i)) == 0) {
            has_non_null = true;
            if (data[base + i] == 0) {
              return Value(int64_t{0});
            }
          }
        }
      }
    } else {
      for (size_t i = 0; i < size_; ++i) {
        if (!IsNull(i)) {
          has_non_null = true;
          if (!ValueAt(i).Truthy()) {
            return Value(int64_t{0});
          }
        }
      }
    }
  } else {
    for (size_t i = 0; i < sel->Size(); ++i) {
      const size_t idx = (*sel)[i];
      if (idx < size_ && !IsNull(idx)) {
        has_non_null = true;
        if (!ValueAt(idx).Truthy()) {
          return Value(int64_t{0});
        }
      }
    }
  }
  if (!has_non_null) {
    return {};
  }
  return Value(int64_t{1});
}

Value ColumnVector::AggregateLogicalOr(const SelectionVector* sel) const {
  if (size_ == 0 || (sel != nullptr && sel->Empty())) {
    return {};
  }
  bool has_non_null = false;
  if (sel == nullptr) {
    if (type_ == ValueType::kInt64) {
      const int64_t* data = integers_.data();
      const size_t words = (size_ + 63) / 64;
      for (size_t w = 0; w < words; ++w) {
        const size_t base = w * 64;
        const size_t limit = std::min(size_ - base, size_t{64});
        const uint64_t null_word =
            w < null_bitmap_.size() ? null_bitmap_[w] : 0;
        for (size_t i = 0; i < limit; ++i) {
          if ((null_word & (1ULL << i)) == 0) {
            has_non_null = true;
            if (data[base + i] != 0) {
              return Value(int64_t{1});
            }
          }
        }
      }
    } else {
      for (size_t i = 0; i < size_; ++i) {
        if (!IsNull(i)) {
          has_non_null = true;
          if (ValueAt(i).Truthy()) {
            return Value(int64_t{1});
          }
        }
      }
    }
  } else {
    for (size_t i = 0; i < sel->Size(); ++i) {
      const size_t idx = (*sel)[i];
      if (idx < size_ && !IsNull(idx)) {
        has_non_null = true;
        if (ValueAt(idx).Truthy()) {
          return Value(int64_t{1});
        }
      }
    }
  }
  if (!has_non_null) {
    return {};
  }
  return Value(int64_t{0});
}

Value ColumnVector::AggregateBitAnd(const SelectionVector* sel) const {
  if (size_ == 0 || (sel != nullptr && sel->Empty())) {
    return {};
  }
  if (heterogeneous_) {
    return AggregateBitHeterogeneous(*this, sel, BitAggKind::kAnd,
                                     ~uint64_t{0});
  }
  if (type_ == ValueType::kNull) {
    return {};
  }
  if (type_ != ValueType::kInt64) {
    CHECK_MSG(false, "BIT_AND requires int64 column");
  }
  const int64_t* data = integers_.data();
  uint64_t acc = ~uint64_t{0};
  bool has_non_null = false;

  if (sel == nullptr) {
    const size_t words = (size_ + 63) / 64;
    for (size_t w = 0; w < words; ++w) {
      const size_t base = w * 64;
      const size_t limit = std::min(size_ - base, size_t{64});
      const uint64_t null_word = w < null_bitmap_.size() ? null_bitmap_[w] : 0;
      if (null_word == 0) {
        for (size_t i = 0; i < limit; ++i) {
          acc &= static_cast<uint64_t>(data[base + i]);
        }
        has_non_null = true;
      } else if (null_word == ~uint64_t{0}) {
        continue;
      } else {
        for (size_t i = 0; i < limit; ++i) {
          if ((null_word & (1ULL << i)) == 0) {
            acc &= static_cast<uint64_t>(data[base + i]);
            has_non_null = true;
          }
        }
      }
    }
  } else {
    for (size_t i = 0; i < sel->Size(); ++i) {
      const size_t idx = (*sel)[i];
      if (idx < size_ && !IsNull(idx)) {
        acc &= static_cast<uint64_t>(data[idx]);
        has_non_null = true;
      }
    }
  }
  if (!has_non_null) {
    return {};
  }
  Value res_and(static_cast<int64_t>(acc));
  return unsigned_ ? res_and.WithUnsigned() : res_and;
}

Value ColumnVector::AggregateBitOr(const SelectionVector* sel) const {
  if (size_ == 0 || (sel != nullptr && sel->Empty())) {
    return {};
  }
  if (heterogeneous_) {
    return AggregateBitHeterogeneous(*this, sel, BitAggKind::kOr, 0);
  }
  if (type_ == ValueType::kNull) {
    return {};
  }
  if (type_ != ValueType::kInt64) {
    CHECK_MSG(false, "BIT_OR requires int64 column");
  }
  const int64_t* data = integers_.data();
  uint64_t acc = 0;
  bool has_non_null = false;

  if (sel == nullptr) {
    const size_t words = (size_ + 63) / 64;
    for (size_t w = 0; w < words; ++w) {
      const size_t base = w * 64;
      const size_t limit = std::min(size_ - base, size_t{64});
      const uint64_t null_word = w < null_bitmap_.size() ? null_bitmap_[w] : 0;
      if (null_word == 0) {
        for (size_t i = 0; i < limit; ++i) {
          acc |= static_cast<uint64_t>(data[base + i]);
        }
        has_non_null = true;
      } else if (null_word == ~uint64_t{0}) {
        continue;
      } else {
        for (size_t i = 0; i < limit; ++i) {
          if ((null_word & (1ULL << i)) == 0) {
            acc |= static_cast<uint64_t>(data[base + i]);
            has_non_null = true;
          }
        }
      }
    }
  } else {
    for (size_t i = 0; i < sel->Size(); ++i) {
      const size_t idx = (*sel)[i];
      if (idx < size_ && !IsNull(idx)) {
        acc |= static_cast<uint64_t>(data[idx]);
        has_non_null = true;
      }
    }
  }
  if (!has_non_null) {
    return {};
  }
  Value res_or(static_cast<int64_t>(acc));
  return unsigned_ ? res_or.WithUnsigned() : res_or;
}

Value ColumnVector::AggregateBitXor(const SelectionVector* sel) const {
  if (size_ == 0 || (sel != nullptr && sel->Empty())) {
    return {};
  }
  if (heterogeneous_) {
    return AggregateBitHeterogeneous(*this, sel, BitAggKind::kXor, 0);
  }
  if (type_ == ValueType::kNull) {
    return {};
  }
  if (type_ != ValueType::kInt64) {
    CHECK_MSG(false, "BIT_XOR requires int64 column");
  }
  const int64_t* data = integers_.data();
  uint64_t acc = 0;
  bool has_non_null = false;

  if (sel == nullptr) {
    const size_t words = (size_ + 63) / 64;
    for (size_t w = 0; w < words; ++w) {
      const size_t base = w * 64;
      const size_t limit = std::min(size_ - base, size_t{64});
      const uint64_t null_word = w < null_bitmap_.size() ? null_bitmap_[w] : 0;
      if (null_word == 0) {
        for (size_t i = 0; i < limit; ++i) {
          acc ^= static_cast<uint64_t>(data[base + i]);
        }
        has_non_null = true;
      } else if (null_word == ~uint64_t{0}) {
        continue;
      } else {
        for (size_t i = 0; i < limit; ++i) {
          if ((null_word & (1ULL << i)) == 0) {
            acc ^= static_cast<uint64_t>(data[base + i]);
            has_non_null = true;
          }
        }
      }
    }
  } else {
    for (size_t i = 0; i < sel->Size(); ++i) {
      const size_t idx = (*sel)[i];
      if (idx < size_ && !IsNull(idx)) {
        acc ^= static_cast<uint64_t>(data[idx]);
        has_non_null = true;
      }
    }
  }
  if (!has_non_null) {
    return {};
  }
  Value res_xor(static_cast<int64_t>(acc));
  return unsigned_ ? res_xor.WithUnsigned() : res_xor;
}

namespace {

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

Value DataChunk::AggregateLogicalAnd(size_t col_idx,
                                     const SelectionVector* sel) const {
  if (col_idx >= columns_.size()) {
    CHECK_MSG(false, "DataChunk::AggregateLogicalAnd col_idx out of range");
  }
  if (has_selection_) {
    const SelectionVector eff = ComposeSelectionForAgg(selection_, sel);
    return columns_[col_idx].AggregateLogicalAnd(&eff);
  }
  return columns_[col_idx].AggregateLogicalAnd(sel);
}

Value DataChunk::AggregateLogicalOr(size_t col_idx,
                                    const SelectionVector* sel) const {
  if (col_idx >= columns_.size()) {
    CHECK_MSG(false, "DataChunk::AggregateLogicalOr col_idx out of range");
  }
  if (has_selection_) {
    const SelectionVector eff = ComposeSelectionForAgg(selection_, sel);
    return columns_[col_idx].AggregateLogicalOr(&eff);
  }
  return columns_[col_idx].AggregateLogicalOr(sel);
}

Value DataChunk::AggregateBitAnd(size_t col_idx,
                                 const SelectionVector* sel) const {
  if (col_idx >= columns_.size()) {
    CHECK_MSG(false, "DataChunk::AggregateBitAnd col_idx out of range");
  }
  if (has_selection_) {
    const SelectionVector eff = ComposeSelectionForAgg(selection_, sel);
    return columns_[col_idx].AggregateBitAnd(&eff);
  }
  return columns_[col_idx].AggregateBitAnd(sel);
}

Value DataChunk::AggregateBitOr(size_t col_idx,
                                const SelectionVector* sel) const {
  if (col_idx >= columns_.size()) {
    CHECK_MSG(false, "DataChunk::AggregateBitOr col_idx out of range");
  }
  if (has_selection_) {
    const SelectionVector eff = ComposeSelectionForAgg(selection_, sel);
    return columns_[col_idx].AggregateBitOr(&eff);
  }
  return columns_[col_idx].AggregateBitOr(sel);
}

Value DataChunk::AggregateBitXor(size_t col_idx,
                                 const SelectionVector* sel) const {
  if (col_idx >= columns_.size()) {
    CHECK_MSG(false, "DataChunk::AggregateBitXor col_idx out of range");
  }
  if (has_selection_) {
    const SelectionVector eff = ComposeSelectionForAgg(selection_, sel);
    return columns_[col_idx].AggregateBitXor(&eff);
  }
  return columns_[col_idx].AggregateBitXor(sel);
}

}  // namespace tinylamb
