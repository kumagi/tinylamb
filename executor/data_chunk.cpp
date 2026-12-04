/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "executor/data_chunk.hpp"

#include <algorithm>
#include <cassert>
#include <cctype>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <cstring>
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
    case ValueType::kArray:
      // Arrays are non-NULL values with no scalar envelope; record them so
      // the zone stays eligible (matching ZoneMap::Add on the row path).
      zone_map->AddOpaque();
      break;
    case ValueType::kNull:
      break;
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
  nested_ = std::move(boxed);
  heterogeneous_ = true;
  type_ = ValueType::kNull;
}

void ColumnVector::Append(const Value& value) {
  const bool is_null = value.IsNull();
  const bool mixed_text = !is_null && value.type == ValueType::kVarChar &&
                          type_ == ValueType::kVarChar && observed_collation_ &&
                          CollationOf(value) != collation_;
  if ((value.IsInterval() || mixed_text) && !heterogeneous_) {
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
        strings_.emplace_back(value.value.varchar_value);
        break;
      case ValueType::kArray:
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
  if ((value.IsInterval() || mixed_text) && !heterogeneous_) {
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
        strings_.emplace_back(value.value.varchar_value);
        break;
      case ValueType::kArray:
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
  EnsureNullBit(size_, is_null);
  if (is_null) {
    if (type_ == ValueType::kVarChar && !mixed_collation_ &&
        !source.HasMixedCollation() &&
        source.ColumnCollation() != Collation::kNone) {
      const Collation observed = source.ColumnCollation();
      if (!observed_collation_) {
        collation_ = observed;
        observed_collation_ = true;
      } else if (observed != collation_) {
        mixed_collation_ = true;
        collation_ = Collation::kNone;
      }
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
        strings_.emplace_back(source.strings_[index]);
        break;
      case ValueType::kArray:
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
      strings_.insert(strings_.end(), source.strings_.begin(),
                      source.strings_.begin() + static_cast<ptrdiff_t>(n));
      ObserveSourceCollation(source);
      break;
    case ValueType::kArray:
      nested_.insert(nested_.end(), source.nested_.begin(),
                     source.nested_.begin() + static_cast<ptrdiff_t>(n));
      break;
    case ValueType::kNull:
      break;
  }
  size_ = old_size + n;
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
  integers_.reserve(size_);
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
        strings_.resize(size_);
        break;
      case ValueType::kArray:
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
  CHECK_MSG(type == ValueType::kInt64 || type == ValueType::kDate,
            "AppendIntBatch requires INT64 or DATE");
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
  integers_.reserve(size_);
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
  doubles_.reserve(size_);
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
  strings_.reserve(size_);
  size_t null_cnt = 0;
  size_t non_null = 0;
  std::string_view mn;
  std::string_view mx;
  if (nulls == nullptr) {
    for (size_t i = 0; i < count; ++i) {
      strings_.emplace_back(values[i]);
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
        strings_.emplace_back();
        ++null_cnt;
      } else {
        strings_.emplace_back(values[i]);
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
      strings_.reserve(capacity);
      break;
    case ValueType::kArray:
      nested_.reserve(capacity);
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
      strings_.emplace_back();
      break;
    case ValueType::kArray:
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
      strings_.resize(size_);
      break;
    case ValueType::kArray:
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
    case ValueType::kArray:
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
  columns_.clear();
  column_names_.clear();
  columns_.reserve(schema.ColumnCount());
  column_names_.reserve(schema.ColumnCount());
  for (size_t i = 0; i < schema.ColumnCount(); ++i) {
    const ValueType col_type = schema.GetColumn(i).Type();
    columns_.emplace_back(col_type, capacity);
    if (schema.GetColumn(i).IsUnsigned()) {
      columns_.back().SetUnsigned(true);
    }
    columns_.back().SetAllowHeterogeneous(col_type == ValueType::kNull);
    column_names_.push_back(schema.GetColumn(i).Name().name);
  }
  zone_maps_.clear();
  zone_maps_.resize(schema.ColumnCount());
  positions_.clear();
  positions_.reserve(capacity);
  size_ = 0;
  schema_fixed_ = true;
  rebind_on_first_row_ = false;
}

void DataChunk::Initialize(const std::vector<ValueType>& types,
                           size_t capacity) {
  columns_.clear();
  column_names_.clear();
  columns_.reserve(types.size());
  column_names_.resize(types.size());
  for (ValueType type : types) {
    columns_.emplace_back(type, capacity);
    columns_.back().SetAllowHeterogeneous(type == ValueType::kNull);
  }
  zone_maps_.clear();
  zone_maps_.resize(types.size());
  positions_.clear();
  positions_.reserve(capacity);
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

void DataChunk::CommitBatchAppend(size_t appended_rows) {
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
    std::vector<ValueType> types;
    types.reserve(row.values_.size());
    for (const Value& value : row.values_) {
      types.push_back(value.IsNull() ? ValueType::kNull : value.type);
    }
    Initialize(types);
    for (size_t i = 0; i < row.values_.size(); ++i) {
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
  EnsureLayout(row);
  for (size_t i = 0; i < columns_.size(); ++i) {
    columns_[i].Append(row[i]);
    zone_maps_[i].Add(row[i]);
  }
  positions_.push_back(position);
  ++size_;
}

void DataChunk::Append(Row&& row, RowPosition position) {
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
  if (row_index >= source.Size()) {
    CHECK_MSG(false, "data chunk append row out of range");
  }
  if (size_ == 0 && (columns_.empty() || rebind_on_first_row_)) {
    std::vector<ValueType> types;
    types.reserve(source.ColumnCount());
    for (size_t i = 0; i < source.ColumnCount(); ++i) {
      types.push_back(source.ColumnAt(i).Type());
    }
    Initialize(types);
    for (size_t i = 0; i < source.ColumnCount(); ++i) {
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
    columns_[i].AppendFrom(column, row_index);
    UpdateZoneMapFrom(column, row_index, &zone_maps_[i]);
  }
  positions_.push_back(source.PositionAt(row_index));
  ++size_;
}

void DataChunk::AppendRowFromColumns(
    const std::vector<const ColumnVector*>& sources, size_t row_index,
    RowPosition position) {
  for (const ColumnVector* source : sources) {
    if (row_index >= source->Size()) {
      CHECK_MSG(false, "data chunk append row out of range");
    }
  }
  if (size_ == 0 && (columns_.empty() || rebind_on_first_row_)) {
    std::vector<ValueType> types;
    types.reserve(sources.size());
    for (const ColumnVector* source : sources) {
      types.push_back(source->Type());
    }
    Initialize(types);
    for (size_t i = 0; i < sources.size(); ++i) {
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
  for (size_t i = 0; i < count; ++i) {
    if (selection[i] >= source.Size()) {
      CHECK_MSG(false, "data chunk append row out of range");
    }
  }
  if (size_ == 0 && (columns_.empty() || rebind_on_first_row_)) {
    std::vector<ValueType> types;
    types.reserve(source.ColumnCount());
    for (size_t i = 0; i < source.ColumnCount(); ++i) {
      types.push_back(source.ColumnAt(i).Type());
    }
    Initialize(types);
    for (size_t i = 0; i < source.ColumnCount(); ++i) {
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
  for (size_t i = 0; i < count; ++i) {
    const size_t row_index = selection[i];
    for (size_t c = 0; c < columns_.size(); ++c) {
      const ColumnVector& column = source.ColumnAt(c);
      columns_[c].AppendFrom(column, row_index);
      UpdateZoneMapFrom(column, row_index, &zone_maps_[c]);
    }
    positions_.push_back(source.PositionAt(row_index));
    ++size_;
  }
}

void DataChunk::AppendGatherProjected(const DataChunk& source,
                                      const uint32_t* selection, size_t count,
                                      std::span<const size_t> projected_cols) {
  for (size_t i = 0; i < count; ++i) {
    if (selection[i] >= source.Size()) {
      CHECK_MSG(false, "data chunk append row out of range");
    }
  }
  for (size_t src_col : projected_cols) {
    if (src_col >= source.ColumnCount()) {
      CHECK_MSG(false, "data chunk projected column out of range");
    }
  }
  if (size_ == 0 && (columns_.empty() || rebind_on_first_row_)) {
    std::vector<ValueType> types;
    types.reserve(projected_cols.size());
    for (size_t src_col : projected_cols) {
      types.push_back(source.ColumnAt(src_col).Type());
    }
    Initialize(types);
    for (size_t dst_c = 0; dst_c < projected_cols.size(); ++dst_c) {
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
  for (size_t i = 0; i < count; ++i) {
    const size_t row_index = selection[i];
    for (size_t dst_c = 0; dst_c < projected_cols.size(); ++dst_c) {
      const ColumnVector& column = source.ColumnAt(projected_cols[dst_c]);
      columns_[dst_c].AppendFrom(column, row_index);
      UpdateZoneMapFrom(column, row_index, &zone_maps_[dst_c]);
    }
    positions_.push_back(source.PositionAt(row_index));
    ++size_;
  }
}

Row DataChunk::RowAt(size_t row_index) const {
  assert(row_index < size_ && "DataChunk::RowAt out of range");
  std::vector<Value> values;
  values.reserve(columns_.size());
  for (const ColumnVector& column : columns_) {
    values.push_back(column.ValueAt(row_index));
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

Value DataChunk::AggregateLogicalAnd(size_t col_idx,
                                     const SelectionVector* sel) const {
  if (col_idx >= columns_.size()) {
    CHECK_MSG(false, "DataChunk::AggregateLogicalAnd col_idx out of range");
  }
  return columns_[col_idx].AggregateLogicalAnd(sel);
}

Value DataChunk::AggregateLogicalOr(size_t col_idx,
                                    const SelectionVector* sel) const {
  if (col_idx >= columns_.size()) {
    CHECK_MSG(false, "DataChunk::AggregateLogicalOr col_idx out of range");
  }
  return columns_[col_idx].AggregateLogicalOr(sel);
}

Value DataChunk::AggregateBitAnd(size_t col_idx,
                                 const SelectionVector* sel) const {
  if (col_idx >= columns_.size()) {
    CHECK_MSG(false, "DataChunk::AggregateBitAnd col_idx out of range");
  }
  return columns_[col_idx].AggregateBitAnd(sel);
}

Value DataChunk::AggregateBitOr(size_t col_idx,
                                const SelectionVector* sel) const {
  if (col_idx >= columns_.size()) {
    CHECK_MSG(false, "DataChunk::AggregateBitOr col_idx out of range");
  }
  return columns_[col_idx].AggregateBitOr(sel);
}

Value DataChunk::AggregateBitXor(size_t col_idx,
                                 const SelectionVector* sel) const {
  if (col_idx >= columns_.size()) {
    CHECK_MSG(false, "DataChunk::AggregateBitXor col_idx out of range");
  }
  return columns_[col_idx].AggregateBitXor(sel);
}

}  // namespace tinylamb
