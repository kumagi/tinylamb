/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "expression/zone_map.hpp"

#include <cmath>
#include <cstddef>
#include <cstdint>
#include <string>
#include <string_view>

#include "common/constants.hpp"
#include "common/value_type.hpp"
#include "expression/binary_expression.hpp"
#include "type/collation.hpp"
#include "type/value.hpp"

namespace tinylamb {

void ZoneMap::InvalidateEnvelope() {
  has_nan_ = true;
  envelope_untrusted_ = true;
  minimum_.reset();
  maximum_.reset();
}

template <typename T, typename LessFn, typename UpdateFn>
void ZoneMap::AddTypedRange(ValueType vt, size_t count, const T& mn,
                            const T& mx, LessFn&& less,
                            UpdateFn&& update_extremum) {
  if (count == 0) {
    return;
  }
  initialized_ = true;
  value_count_ += count;
  if (envelope_untrusted_) {
    return;
  }
  if ((minimum_ && minimum_->type != vt) || mx < mn) {
    InvalidateEnvelope();
    return;
  }
  if (!minimum_ || mn < less(*minimum_)) {
    update_extremum(minimum_, mn);
  }
  if (!maximum_ || less(*maximum_) < mx) {
    update_extremum(maximum_, mx);
  }
}

void ZoneMap::Add(const Value& value) {
  initialized_ = true;
  if (value.IsNull()) {
    ++null_count_;
    return;
  }
  ++value_count_;
  has_collated_values_ =
      has_collated_values_ || CollationOf(value) == Collation::kCaseInsensitive;
  // Nested fields can have incompatible types across rows. As in the
  // column append path, count containers without ordering their payloads.
  if (value.IsArray() || value.IsStruct()) {
    return;
  }
  // Exclude NaN from the min/max envelope so a leading NaN does not poison it.
  if (value.type == ValueType::kDouble &&
      std::isnan(value.value.double_value)) {
    has_nan_ = true;
    return;
  }
  if (envelope_untrusted_) {
    return;
  }
  if (minimum_ && minimum_->type != value.type) {
    InvalidateEnvelope();
    return;
  }
  if (!minimum_ || value < *minimum_) {
    minimum_ = value;
  }
  if (!maximum_ || *maximum_ < value) {
    maximum_ = value;
  }
}

void ZoneMap::AddInt(int64_t value) { AddIntRange(value, value, 1); }

void ZoneMap::AddDate(int64_t days) { AddDateRange(days, days, 1); }

void ZoneMap::AddDouble(double value) {
  if (std::isnan(value)) {
    AddDoubleRange(0.0, 0.0, false, true, 1);
    return;
  }
  AddDoubleRange(value, value, true, false, 1);
}

void ZoneMap::AddString(std::string_view value) {
  AddStringRange(value, value, 1);
}

void ZoneMap::AddNull() {
  initialized_ = true;
  ++null_count_;
}

void ZoneMap::AddNulls(size_t count) {
  if (count == 0) {
    return;
  }
  initialized_ = true;
  null_count_ += count;
}

void ZoneMap::AddIntRange(int64_t mn, int64_t mx, size_t count) {
  AddTypedRange(
      ValueType::kInt64, count, mn, mx,
      [](const Value& v) { return v.value.int_value; },
      [](std::optional<Value>& s, int64_t v) { s = Value(v); });
}

void ZoneMap::AddDateRange(int64_t mn, int64_t mx, size_t count) {
  AddTypedRange(
      ValueType::kDate, count, mn, mx,
      [](const Value& v) { return v.value.int_value; },
      [](std::optional<Value>& s, int64_t v) { s = Value::DateFromDays(v); });
}

void ZoneMap::AddDoubleRange(double mn, double mx, bool has_bounds,
                             bool saw_nan, size_t count) {
  if (count == 0) {
    return;
  }
  if (saw_nan) {
    has_nan_ = true;
  }
  if (!has_bounds || std::isnan(mn) || std::isnan(mx)) {
    if (std::isnan(mn) || std::isnan(mx)) {
      has_nan_ = true;
    }
    initialized_ = true;
    value_count_ += count;
    return;
  }
  AddTypedRange(
      ValueType::kDouble, count, mn, mx,
      [](const Value& v) { return v.value.double_value; },
      [](std::optional<Value>& s, double v) { s = Value(v); });
}

void ZoneMap::AddStringRange(std::string_view mn, std::string_view mx,
                             size_t count) {
  AddTypedRange(
      ValueType::kVarChar, count, mn, mx,
      [](const Value& v) { return std::string_view(v.value.varchar_value); },
      [](std::optional<Value>& s, std::string_view v) {
        if (s) {
          s->CopyFromStringView(v);
        } else {
          s = Value(std::string(v));
        }
      });
}

void ZoneMap::AddOpaque() {
  initialized_ = true;
  ++value_count_;
}

void ZoneMap::Merge(const ZoneMap& other) {
  if (&other == this || !other.initialized_) {
    return;
  }
  initialized_ = true;
  null_count_ += other.null_count_;
  value_count_ += other.value_count_;
  has_nan_ = has_nan_ || other.has_nan_;
  has_collated_values_ = has_collated_values_ || other.has_collated_values_;
  if (envelope_untrusted_ || other.envelope_untrusted_) {
    envelope_untrusted_ = true;
    minimum_.reset();
    maximum_.reset();
    return;
  }
  if (minimum_ && other.minimum_ && minimum_->type != other.minimum_->type) {
    InvalidateEnvelope();
    return;
  }
  if (other.minimum_ &&
      (!minimum_ || CompareForOrderBy(*other.minimum_, *minimum_) < 0)) {
    minimum_ = other.minimum_;
  }
  if (other.maximum_ &&
      (!maximum_ || CompareForOrderBy(*maximum_, *other.maximum_) < 0)) {
    maximum_ = other.maximum_;
  }
}

void ZoneMap::Reset() {
  minimum_.reset();
  maximum_.reset();
  null_count_ = 0;
  value_count_ = 0;
  initialized_ = false;
  has_nan_ = false;
  envelope_untrusted_ = false;
  has_collated_values_ = false;
}

namespace {

bool HasTrailingUnescapedBackslash(std::string_view pattern) noexcept {
  size_t trailing = 0;
  for (size_t i = pattern.size(); i > 0 && pattern[i - 1] == '\\'; --i) {
    ++trailing;
  }
  return (trailing & 1U) != 0U;
}

bool ExtractLikeLiteralPrefix(std::string_view pattern, std::string* prefix_out,
                              bool* has_wildcard_out) {
  prefix_out->clear();
  *has_wildcard_out = false;
  if (HasTrailingUnescapedBackslash(pattern)) {
    return false;
  }
  for (size_t i = 0; i < pattern.size(); ++i) {
    const char ch = pattern[i];
    if (ch == '\\') {
      if (i + 1 < pattern.size()) {
        prefix_out->push_back(pattern[++i]);
      } else {
        return false;
      }
    } else if (ch == '%' || ch == '_') {
      *has_wildcard_out = true;
      break;
    } else {
      prefix_out->push_back(ch);
    }
  }
  return true;
}

bool ComputePrefixUpperBound(std::string_view prefix, std::string* upper_out) {
  for (size_t i = prefix.size(); i > 0; --i) {
    const auto byte = static_cast<uint8_t>(prefix[i - 1]);
    if (byte < 0xFFU) {
      upper_out->assign(prefix.substr(0, i));
      (*upper_out)[i - 1] = static_cast<char>(byte + 1U);
      return true;
    }
  }
  return false;
}

bool MayMatchStringLike(std::string_view mn, std::string_view mx,
                        std::string_view pattern) {
  std::string prefix;
  bool has_wildcard = false;
  if (!ExtractLikeLiteralPrefix(pattern, &prefix, &has_wildcard)) {
    return true;
  }
  if (!has_wildcard) {
    return mn <= prefix && prefix <= mx;
  }
  if (prefix.empty()) {
    return true;
  }
  std::string upper;
  const bool has_upper = ComputePrefixUpperBound(prefix, &upper);
  return !(mx < prefix || (has_upper && mn >= upper));
}

}  // namespace

bool ZoneMap::MayMatch(BinaryOperation operation, const Value& constant) const {
  if (!initialized_) {
    return true;
  }
  if (constant.IsNull()) {
    if (operation == BinaryOperation::kIsNotDistinctFrom) {
      return null_count_ > 0;
    }
    if (operation == BinaryOperation::kIsDistinctFrom) {
      return value_count_ > 0;
    }
    return false;
  }
  if (envelope_untrusted_ || !minimum_ || !maximum_) {
    return value_count_ > 0;
  }
  const bool legacy_interval =
      (constant.type == ValueType::kVarChar && constant.IsInterval()) ||
      (minimum_->type == ValueType::kVarChar && minimum_->IsInterval());
  if (minimum_->type != constant.type || legacy_interval ||
      has_collated_values_ ||
      CollationOf(constant) == Collation::kCaseInsensitive) {
    return true;
  }
  if (operation == BinaryOperation::kLike) {
    return minimum_->type != ValueType::kVarChar ||
           MayMatchStringLike(minimum_->value.varchar_value,
                              maximum_->value.varchar_value,
                              constant.value.varchar_value);
  }
  if (minimum_->type == ValueType::kVarChar &&
      LooksLikeTimestampText(constant.value.varchar_value)) {
    return true;
  }
  const auto& mn = *minimum_;
  const auto& mx = *maximum_;
  switch (operation) {
    case BinaryOperation::kEquals:
      return mn <= constant && constant <= mx;
    case BinaryOperation::kNotEquals:
      return has_nan_ || !(mn == constant && mx == constant);
    case BinaryOperation::kLessThan:
      return mn < constant;
    case BinaryOperation::kLessThanEquals:
      return mn <= constant;
    case BinaryOperation::kGreaterThan:
      return constant < mx;
    case BinaryOperation::kGreaterThanEquals:
      return constant <= mx;
    default:
      return true;
  }
}

}  // namespace tinylamb
